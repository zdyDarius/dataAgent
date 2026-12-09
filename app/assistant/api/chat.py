"""会话管理与 Agent SSE 流式交互路由。"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator
from uuid import UUID

from fastapi import APIRouter, Response, status
from fastapi.responses import StreamingResponse
from loguru import logger

from app.assistant import errors as chat_error
from app.assistant.api.dependencies import (
    AgentManagerDep,
    ConversationLifecycleServiceDep,
    ConversationPGRepoDep,
    ConversationRunServiceDep,
    ConversationTasksDep,
    ConversationTurnServiceDep,
    SandboxManagerDep,
)
from app.assistant.models import chat as chat_schema
from app.assistant.services import conversation as conversation_service
from app.identity.api.dependencies import CurrentUserDep
from app.shared.observability import context

router = APIRouter(tags=["chat"])
# 15 秒没事件就发一行注释帧：中间的 Nginx / 网关普遍 30~60 秒断空闲连接，
# 心跳比它短一半，才不会在长工具调用期间被悄悄掐断
_SSE_HEARTBEAT_SECONDS = 15

# 三个 SSE 端点共用的 200 声明：openapi.json 里才标成 text/event-stream
_SSE_RESPONSES = {200: {"content": {"text/event-stream": {}}}}


@router.post("/create", status_code=status.HTTP_201_CREATED)
async def api_create_conversation(
    body: chat_schema.CreateConversationRequest,
    conversation_repo: ConversationPGRepoDep,
    current_user: CurrentUserDep,
    tasks: ConversationTasksDep,
) -> chat_schema.ConversationResponse:
    """建会话：先拿首条消息前 64 字占标题，后台再换成正式标题。

    接口：创建会话
    路径：POST /api/v1/chat/create（成功 201）
    请求参数：body.initial_message 首条消息（可空）、body.is_draft 草稿标记
              请求头 X-User-ID → CurrentUserDep 换成 User
    响应数据：ConversationResponse{conversation_id, title, update_at, running=false}
    步骤：
      1. 消息去首尾空白
      2. 事务内 create：标题取前 64 字，空消息落「新对话」
      3. 有消息且非草稿 → 事务外投后台标题任务
      4. 记日志、返回 201
    """
    user_id = current_user.id
    initial_message = (body.initial_message or "").strip()
    async with conversation_repo.session.begin():
        conversation = await conversation_repo.create(
            user_id,
            # 标题直接用首条消息前 64 字顶上（conversations.title 是 String(64)）；
            # 空消息就落一个默认名，列表页永远有字可显示
            initial_message[:64] or "新对话",
            is_draft=body.is_draft,
        )
    if initial_message and not body.is_draft:
        tasks.generate_title(
            user_id,
            conversation.id,
            initial_message,
        )

    logger.info(
        f"创建对话: conversation_id={conversation.id}, is_draft={conversation.is_draft}"
    )
    return chat_schema.ConversationResponse(
        conversation_id=conversation.id,
        title=conversation.title,
        update_at=conversation.update_at,
        running=False,
    )


@router.post("/delete")
async def api_delete_conversations(
    body: chat_schema.DeleteConversationRequest,
    current_user: CurrentUserDep,
    lifecycle: ConversationLifecycleServiceDep,
    tasks: ConversationTasksDep,
) -> None:
    """批量删会话：只落删除标记并投后台清理，物理删除不在本请求里做。

    接口：批量删除会话
    路径：POST /api/v1/chat/delete（成功 200，空体）
    请求参数：body.conversation_ids 会话 id 列表、请求头 X-User-ID
    响应数据：无（-> None）；任一 id 不存在或不属于本人 → 404
    步骤：
      1. 逐个 request_conversation_deletion，返回 False 立刻 404
      2. 落标记成功 → tasks.delete_conversation 投后台清理
      3. 投任务失败只记日志：标记已入库，周期任务会补
    """
    user_id = current_user.id

    # 受理失败（会话不存在）直接 404：这一条链上任何一步失败都不能只报“部分成功”，
    # 否则前端不知道该刷新哪几个
    for conversation_id in body.conversation_ids:
        if not await lifecycle.request_conversation_deletion(
            user_id,
            conversation_id,
        ):
            raise chat_error.ConversationNotFoundError
        try:
            # 提交后台任务失败不算接口失败：删除标记已经落库，周期任务会补上。
            # 只记日志，不让用户看到“删除失败”然后发现会话已经不见了
            tasks.delete_conversation(user_id, conversation_id)
        except Exception:  # noqa: BLE001
            logger.exception(
                f"提交会话删除任务失败，等待定时补偿: conversation_id={conversation_id}"
            )

    logger.info(f"删除对话: conversation_ids={body.conversation_ids}")


@router.get("/ls")
async def api_get_conversations(
    conversation_repo: ConversationPGRepoDep,
    current_user: CurrentUserDep,
    runs: ConversationRunServiceDep,
) -> chat_schema.ConversationListResponse:
    """列当前用户的会话，并标出哪些正在执行。

    接口：会话列表
    路径：GET /api/v1/chat/ls（成功 200）
    请求参数：无（只有请求头 X-User-ID）
    响应数据：ConversationListResponse{conversations[...]}，每项带 running
    步骤：
      1. repo.list_by_user 取库里的会话
      2. runs.running_conversation_ids 取内存里在跑的 id 集合
      3. 逐项装配，running = id 在集合里（内存态，不是库字段）
    """
    user_id = current_user.id
    conversations = await conversation_repo.list_by_user(user_id)
    running_conversation_ids = runs.running_conversation_ids(user_id)
    logger.info(f"获取对话列表: conversation_ids={[item.id for item in conversations]}")
    return chat_schema.ConversationListResponse(
        conversations=[
            chat_schema.ConversationResponse(
                conversation_id=item.id,
                title=item.title,
                update_at=item.update_at,
                # running 来自进程内 Run 注册表，不是库里的字段：列表页据此显示“执行中”
                running=item.id in running_conversation_ids,
            )
            for item in conversations
        ]
    )


@router.get("/ls/{conversation_id}")
async def api_get_messages(
    conversation_id: UUID,
    conversation_repo: ConversationPGRepoDep,
    current_user: CurrentUserDep,
    agents: AgentManagerDep,
    sandbox: SandboxManagerDep,
) -> chat_schema.MessageListResponse:
    """读某个会话的历史消息：校验归属后从 LangGraph checkpoint 投影。

    接口：会话消息
    路径：GET /api/v1/chat/ls/{conversation_id}（成功 200）
    请求参数：conversation_id 路径参数、请求头 X-User-ID
    响应数据：MessageListResponse{messages[...]}，投影成前端消息结构
    步骤：
      1. repo.get 校验归属，查不到 → 404
      2. conversation_service.list_messages 读 checkpoint 并投影
    """
    user_id = current_user.id
    conversation = await conversation_repo.get(user_id, conversation_id)
    if conversation is None:
        raise chat_error.ConversationNotFoundError
    messages = await conversation_service.list_messages(
        agents,
        sandbox,
        user_id,
        conversation_id,
    )
    logger.info(
        f"获取消息列表: conversation_id={conversation_id}, count={len(messages)}"
    )
    return chat_schema.MessageListResponse(messages=messages)


@router.post(
    "/stream",
    response_class=StreamingResponse,
    responses=_SSE_RESPONSES,
)
async def api_stream_chat(
    body: chat_schema.ChatStreamRequest,
    turns: ConversationTurnServiceDep,
    current_user: CurrentUserDep,
) -> StreamingResponse:
    """发一条消息：起后台回合，把事件推成 SSE。

    接口：发消息（新回合）
    路径：POST /api/v1/chat/stream（200 + text/event-stream）
    请求参数：body.conversation_id、body.message{parts[{type, text}]}
              请求头 X-User-ID
    响应数据：SSE 流，每个 data 帧是一个 ChatStreamEvent
    步骤：
      1. await turns.start：建 Run 并拿回事件生成器
      2. _sse_response 统一出口：设日志用户、心跳、断连清理、响应头
    """
    user_id = current_user.id
    events = await turns.start(user_id, body.conversation_id, body.message)
    return _sse_response(user_id, body.conversation_id, events)


@router.post(
    "/{conversation_id}/resume",
    response_class=StreamingResponse,
    responses=_SSE_RESPONSES,
)
async def api_resume_chat(
    conversation_id: UUID,
    turns: ConversationTurnServiceDep,
    current_user: CurrentUserDep,
) -> StreamingResponse:
    """继续执行：从 Planner 的断点接着往下跑。

    接口：继续执行（Run 已死、从上次断点救活）
    路径：POST /api/v1/chat/{conversation_id}/resume（200 + SSE）
    请求参数：conversation_id 路径参数（body 无 message）、请求头 X-User-ID
    响应数据：SSE 流，格式与 /stream 相同
    步骤：
      1. await turns.resume：从 checkpoint 的 next 节点续跑
      2. _sse_response 统一出口
    """
    user_id = current_user.id
    events = await turns.resume(user_id, conversation_id)
    return _sse_response(user_id, conversation_id, events)


@router.get("/{conversation_id}/run")
async def api_get_conversation_run_status(
    conversation_id: UUID,
    conversation_repo: ConversationPGRepoDep,
    current_user: CurrentUserDep,
    runs: ConversationRunServiceDep,
) -> chat_schema.ConversationRunStatusResponse:
    """查这个会话现在有没有 Run 在跑。

    接口：查询是否执行中
    路径：GET /api/v1/chat/{conversation_id}/run（成功 200）
    请求参数：conversation_id 路径参数、请求头 X-User-ID
    响应数据：ConversationRunStatusResponse{running: bool}
    步骤：
      1. repo.get 校验归属，查不到 → 404
      2. runs.is_running 查进程内注册表
    """
    user_id = current_user.id
    if await conversation_repo.get(user_id, conversation_id) is None:
        raise chat_error.ConversationNotFoundError
    return chat_schema.ConversationRunStatusResponse(
        running=runs.is_running(user_id, conversation_id)
    )


@router.get(
    "/{conversation_id}/events",
    response_class=StreamingResponse,
    responses=_SSE_RESPONSES,
)
async def api_subscribe_conversation_run(
    conversation_id: UUID,
    conversation_repo: ConversationPGRepoDep,
    current_user: CurrentUserDep,
    runs: ConversationRunServiceDep,
) -> StreamingResponse:
    """重连订阅：接上一个已经在跑的 Run，从缓存把事件重放一遍。

    接口：重连订阅
    路径：GET /api/v1/chat/{conversation_id}/events（200 + SSE）
    请求参数：conversation_id 路径参数、请求头 X-User-ID
    响应数据：SSE 流，格式与 /stream 相同
    步骤：
      1. repo.get 校验归属，查不到 → 404
      2. runs.subscribe 订已有 Run
      3. _sse_response 统一出口
    """
    user_id = current_user.id
    if await conversation_repo.get(user_id, conversation_id) is None:
        raise chat_error.ConversationNotFoundError
    events = runs.subscribe(user_id, conversation_id)
    return _sse_response(user_id, conversation_id, events)


@router.post("/{conversation_id}/stop", status_code=status.HTTP_204_NO_CONTENT)
async def api_stop_conversation_run(
    conversation_id: UUID,
    conversation_repo: ConversationPGRepoDep,
    current_user: CurrentUserDep,
    runs: ConversationRunServiceDep,
) -> Response:
    """停止执行：取消该 Run 的后台任务，等它真退出。

    接口：停止执行
    路径：POST /api/v1/chat/{conversation_id}/stop（成功 204，空体）
    请求参数：conversation_id 路径参数、请求头 X-User-ID
    响应数据：无内容（204）
    步骤：
      1. repo.get 校验归属，查不到 → 404
      2. await runs.stop：cancel + 等任务退出，checkpoint 留下可 resume
    """
    user_id = current_user.id
    if await conversation_repo.get(user_id, conversation_id) is None:
        raise chat_error.ConversationNotFoundError
    await runs.stop(user_id, conversation_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


async def _stream_run_events(
    conversation_id: UUID,
    events: AsyncGenerator[chat_schema.ChatStreamEventPayload],
) -> AsyncIterator[str]:
    """把 Run 事件投影成 SSE 帧，15 秒没事件补一行心跳。

    参数：conversation_id 只用于断连日志；events 是 Run 广播队列的读端
    返回：AsyncIterator[str]，每项是一帧 "data: {...}" 或心跳 ": keep-alive"
    步骤：
      1. 把 anext 包成 Task：create_task 才能和超时一起 wait
      2. wait 15 秒没等到 → 发心跳，继续等同一个 Task（它没被取消）
      3. 等到了 → result() 取事件、发帧，再为下一个事件建新 Task
      4. anext 迭代结束抛 StopAsyncIteration → break；断开走 finally
    """
    next_message_task: asyncio.Task[chat_schema.ChatStreamEventPayload] | None = None
    try:
        # 直接 await anext(events) 没法加超时，心跳就永远挤不进来；
        # 包成 Task 后它自己往后跑，主协程只负责每 15 秒看一眼
        next_message_task = asyncio.create_task(
            anext(events), name=f"sse-anext-{conversation_id}"
        )
        while True:
            # wait 返回两个集合：(已完成, 还在跑)。超时也会返回，
            # 只是 done 是空集 —— 所以用 if not done 判断「没等到」
            done, _ = await asyncio.wait(
                {next_message_task},
                timeout=_SSE_HEARTBEAT_SECONDS,
            )
            if not done:
                # 15 秒没新事件：发一行注释帧占住 TCP，代理不掐连接；
                # anext 还在后台等（同一个 Task），事件不丢，也不重开
                yield ": keep-alive\n\n"
                continue

            try:
                # wait 只报「完成了」，不给结果，结果要自己从 Task 里取。
                # 取到的是：ChatStreamEventPayload(type="message_delta", …)。
                # 若 Task 里抛过异常，result() 会原样再抛一次 —— anext 迭代
                # 结束抛的 StopAsyncIteration，就是这样被下面接住的
                event = next_message_task.result()
            except StopAsyncIteration:
                break

            # 一帧一条 JSON，data: 后面必须空一行 —— SSE 靠空行分帧
            yield f"data: {event.model_dump_json()}\n\n"
            # 这条发完，马上为下一条建 Task，循环回到 wait 继续等
            next_message_task = asyncio.create_task(
                anext(events), name=f"sse-anext-{conversation_id}"
            )
    except asyncio.CancelledError:
        logger.info(f"SSE 订阅断开: conversation_id={conversation_id}")
        raise
    finally:
        if next_message_task is not None and not next_message_task.done():
            next_message_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await next_message_task
        await events.aclose()


def _sse_response(
    user_id: UUID,
    conversation_id: UUID,
    events: AsyncGenerator[chat_schema.ChatStreamEventPayload],
) -> StreamingResponse:
    """三个 SSE 入口共用的出口：设日志用户、定响应头，包住 _stream_run_events。

    参数：user_id 写进 ContextVar 供 SSE 期间日志；conversation_id 透传记日志
    返回：StreamingResponse（text/event-stream + no-cache + X-Accel-Buffering: no）
    步骤：
      1. user_id 写进 ContextVar——帧在接口返回之后才产出，日志靠它认人
      2. 包一层 StreamingResponse，三个响应头固定
    """
    # 帧在接口返回之后才产出，那时请求上下文已结束，日志只能靠 ContextVar 认用户；
    # 放在出口统一设，三个入口就不会漏
    context.user_id_ctx.set(str(user_id))
    return StreamingResponse(
        _stream_run_events(conversation_id, events),
        # X-Accel-Buffering: no 关掉 Nginx 的响应缓冲——开着的话事件会被攒成一批，
        # 前端看到的就是“卡住很久然后一次刷完”
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )