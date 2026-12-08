# 文件：app/assistant/services/run.py
"""会话后台运行、Planner 回合执行与聊天事件订阅。"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

from langchain_core.messages import BaseMessage
from langgraph.types import StreamPart
from loguru import logger

from app.assistant.agents.context import (
    PlannerTurnContext,
    SubagentStatusActivity,
    build_planner_config,
)
from app.assistant.errors import (
    ConversationBusyError,
    ConversationRunConflictError,
)
from app.assistant.messages import (
    MessageDeltaParser,
    project_messages,
    schema_to_human_message,
    update_messages,
)
from app.assistant.models import chat as chat_schema

if TYPE_CHECKING:
    from app.assistant.agents.manager import AgentManager
    from app.sandbox.manager import DockerSandboxManager

type ConversationRunKey = tuple[int, UUID]
type RunEvent = chat_schema.ChatStreamEventPayload

# 断线重连的可重放窗口：条数上限挡“事件太多”，字节上限挡“一条事件太大”
# （一条 message 事件可能带几 MB 的 parts）。两个都要有，单一维度都能被撑爆
_REPLAY_EVENT_LIMIT = 512
_REPLAY_BYTE_LIMIT = 2 * 1024 * 1024


@dataclass(slots=True)
class _ConversationRun:
    """Run 是一次启动或恢复产生的进程内执行实例。

    独立于 SSE 连接存活，持有后台任务、共享事件缓存和更新通知；
    用户 Turn 的可恢复状态由 LangGraph 检查点保存。"""

    # ready：受理结果。后台受理完把结论塞进来，HTTP 侧 await 取结论：
    #   未完成 = 还在 prepare；None = 受理通过；异常对象 = 受理失败（404/409）。
    #   例：Future(done, result=None)、Future(done, result=ConversationBusyError())
    #   异常不直接 raise：受理在后台任务里跑，爬不回响应头，只能装进 Future。
    ready: asyncio.Future[Exception | None]

    # events：本 Run 产生、还没被淘汰的事件；_publish 加尾，_consume 按 cursor 取
    #   例：deque([thinking, subagent_status, message_delta])
    events: deque[RunEvent] = field(default_factory=deque)

    # replay_bytes：缓存里所有事件的序列化字节数，和条数一起卡 2MB 上限
    #   例：18234；每加一条就加长度，淘汰时同步减
    replay_bytes: int = 0

    # offset：已经淘汰掉几条，也就是缓存头的绝对序号，只增不减
    #   例：offset=3 表示 0~2 号已扔，events[0] 是 3 号
    offset: int = 0

    # changed：唤醒铃。1 个 Event 广播给所有连接：_publish/_finish 置位，
    #   _consume 没新事件时先 clear 再 await；置位 = 有新东西可读
    #   例：未置位 = 所有连接都睡着；置位后各自醒来按 cursor 再查一遍
    #   不用每连接一个 Queue：缓存只有一份，读到哪由各连接自己的 cursor 决定
    changed: asyncio.Event = field(default_factory=asyncio.Event)

    # finished：执行是否结束，_finish 置 True；_consume 读到它补一条 done 就退出
    finished: bool = False

    # task：后台任务句柄。判状态、停止都看它；读事件不看它，所以断连不影响执行
    task: asyncio.Task[None] | None = None


class ConversationRunService:
    """在单 Web 事件循环中管理后台 Run 和 SSE 订阅。

    注册、缓存和订阅修改均同步完成；仅准备、执行和取消等待让出执行权。
    """

    # 【直接解读】存两个依赖，注册表从空字典开始
    def __init__(
        self,
        agents: AgentManager,
        files: DockerSandboxManager,
    ) -> None:
        """绑定 Agent 执行依赖并初始化进程内 Run 注册表。"""
        # 被谁调：runtime._create_resources（进程启动时一次），实例放进 WebResources.runs，
        #   再由依赖注入分发给路由与生命周期服务
        # 参数：
        #   agents: AgentManager —— 建 Planner、读 checkpoint、判可恢复
        #   files: DockerSandboxManager —— 投影 message 时解析附件
        # 返回：
        #   None
        # 怎么做（三个赋值）：
        #   1. self._agents、self._files 存依赖
        #   2. self._runs = {}：key 是 (user_id, conversation_id)，value 是 _ConversationRun
        # 例：启动后 _runs 为空，第一个 /chat/stream 请求才往里加 Run
        self._agents = agents
        self._files = files
        self._runs: dict[ConversationRunKey, _ConversationRun] = {}

    async def start(
        self,
        user_id: int,
        conversation_id: UUID,
        user_message: chat_schema.UserMessageRequest | None,
        *,
        prepare: Callable[[], Awaitable[None]],
    ) -> AsyncGenerator[RunEvent]:
        """【主动实现】原子注册后台 Run；消息为 None 时恢复回合，返回首订阅者事件流。"""
        # 业务场景：HTTP 提交一条消息时同步注册后台 Run，把首订阅者的事件流交回去；
        #   受理失败要能变成 HTTP 错误。
        # 被谁调：ConversationTurnService.start / resume → self._runs.start(...)；
        #   两个 HTTP 入口 POST /chat/stream、POST /chat/{id}/resume，每回合一次
        # 参数：
        #   user_id: int / conversation_id: UUID —— 组成 key，同时写进任务名与 PlannerTurnContext
        #   user_message: UserMessageRequest | None —— None 表示恢复回合（run_agent_turn 用
        #   input=None 续 checkpoint）
        #   prepare: Callable[[], Awaitable[None]] —— 受理回调，
        #   在后台任务里最先执行（开事务改会话状态、校验可恢复性）；它抛异常即受理失败
        # 返回：
        #   AsyncGenerator[RunEvent] —— 首订阅者的事件流，cursor 从 0 开始：
        #   注册后到返回前发布的事件也在缓存里，不会漏
        # 怎么做（注册与等受理，6 步两个并发陷阱各挡一个）：
        #   1. key = (user_id, conversation_id)；先查已有 Run：
        #      task 存在且未 done → raise ConversationRunConflictError（同一会话同时只允许一个 Run）
        #   2. 建 _ConversationRun(ready=loop.create_future()) 并写进 self._runs
        #   3. create_task(self._execute(...)) 起后台任务，add_done_callback 挂 self._finish（任务在
        #      首次执行前被取消也会走到 _finish）——注册与建任务之间不能有 await：
        #      并发两个请求会各建一个 Run，第二个覆盖第一个，前一个就成了没人能订阅的孤儿任务
        #   4. failure = await run.ready：等受理结果；Future 里装的是值（None 或异常对象），不会抛
        #   5. failure 不为 None（受理失败）：直接 raise，HTTP 层据此返回 404/409——
        #      此刻 task 已退出（set_result 是 except 块最后一句），不用等也不用 cancel
        #   6. return self._consume(run, 0)
        # 例：同一会话连点两次发送 → 第二次在步骤 1 抛冲突；用户提交后立刻关页面 → Run 照旧跑完，
        #   重连用 subscribe 从 offset 起接着读
        # 1. key = (user_id, conversation_id)；先查已有 Run：
        key = (user_id, conversation_id)
        # 2. 拼接成run对象 , 需要给
        run = _ConversationRun(ready=asyncio.get_running_loop().create_future())
        # 判断key是否存在
        existing = self._runs.get(key)
        # 如果在虚拟,并且有任务,并且任务还没有完成! 那么就抛出对应的异常!
        if (
            existing is not None
            and existing.task is not None
            and not existing.task.done()
        ):
            raise ConversationRunConflictError
        # 不存在就存储key
        self._runs[key] = run
        # 3. create_task(self._execute(...)) 起后台任务，add_done_callback 挂 self._finish
        run.task = asyncio.create_task(
            self._execute(key,run,user_message,prepare) ,
            name=f"conversation-run:{user_id}:{conversation_id}",
        )
        # Task 完成回调也覆盖协程首次执行前被取消的情况。
        # 指定task的完成回调的函数必须只能有一个参数! 就是完成task对象本身! 我们需要两个参数 所以..需要套一层
        run.task.add_done_callback(lambda _: self._finish(key, run))
        # 监控ready信号! 看看是否正常ready准备完毕
        failure = await run.ready

        if failure is not None:
            # 证明对方在准备的时候抛出异常!
            # 我们也应该关闭task
            raise failure
        return self._consume(run,0)






    # 【直接解读】查不到 Run 就给一个只发 done 的空流
    def subscribe(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> AsyncGenerator[RunEvent]:
        """订阅当前 Run；Run 已结束时立即返回 done。"""
        # 被谁调：GET /chat/{id}/events → api_subscribe_conversation_run（断线重连或刷新页面后重订阅，
        #   每连接一次）
        # 参数：
        #   user_id: int / conversation_id: UUID —— 查 Run 的 key
        # 返回：
        #   AsyncGenerator[RunEvent] —— 有 Run 时从 run.offset（缓存里最旧的绝对序号）开始读；
        #   没有 Run 时是一条只发 done 的空流
        # 怎么做（查表分两支）：
        #   1. run = self._runs.get(key)；None → return self._completed_subscription()
        #   2. 否则 return self._consume(run, run.offset)：只补缓存里还留着的部分，然后接实时增量
        # 例：Run 已跑完并被 _finish 摘除 → 收到一条 done，前端停止重连
        key = (user_id, conversation_id)
        run = self._runs.get(key)
        if run is None:
            return self._completed_subscription()
        return self._consume(run, run.offset)

    # 【直接解读】查表判断 task 是否还在跑
    def is_running(self, user_id: int, conversation_id: UUID) -> bool:
        """返回指定 Conversation 是否存在后台 Planner Run。"""
        # 被谁调：GET /chat/{id}/run → api_get_conversation_run_status；
        #   ConversationLifecycleService.delete_conversation_resources（草稿清理前挡一下）
        # 参数：
        #   user_id: int / conversation_id: UUID —— 查 Run 的 key
        # 返回：
        #   bool —— 注册表里有 Run、task 非空、且未结束
        # 怎么做（一次字典查加三个判断）：
        #   1. run = self._runs.get(...)；run is not None and run.task is not None and not
        #      run.task.done()
        # 例：Run 刚结束但 _finish 还没执行 → task.done() 已为 True，返回 False
        run = self._runs.get((user_id, conversation_id))
        return run is not None and run.task is not None and not run.task.done()

    # 【直接解读】集合推导，按用户过滤出仍在跑的会话
    def running_conversation_ids(self, user_id: int) -> set[UUID]:
        """返回指定用户当前仍在后台执行的 Conversation ID。"""
        # 被谁调：GET /chat/ls → api_get_conversations（列表页每次刷新一次，用来给每行标 running）
        # 参数：
        #   user_id: int —— 只关心这个人的会话
        # 返回：
        #   set[UUID] —— 该用户名下仍在后台执行的会话 id；空集合表示一个都没在跑
        # 怎么做（集合推导）：
        #   1. 遍历 self._runs.items()，按 run_user_id == user_id 与 task 未结束过滤，
        #      收集 conversation_id
        # 例：用户有 10 个会话、其中 1 个在跑 → 返回长度为 1 的集合，列表里对应行显示“生成中”
        return {
            conversation_id
            for (run_user_id, conversation_id), run in self._runs.items()
            if run_user_id == user_id and run.task is not None and not run.task.done()
        }

    # 【直接解读】cancel 后 gather，等任务真的退出
    async def stop(self, user_id: int, conversation_id: UUID) -> bool:
        """显式停止指定 Conversation 的 Planner Run。"""
        # 被谁调：POST /chat/{id}/stop → api_stop_conversation_run；
        #   ConversationLifecycleService.request_conversation_deletion /
        #   delete_conversation_resources（删除前先停）
        # 参数：
        #   user_id: int / conversation_id: UUID —— 查 Run 的 key
        # 返回：
        #   bool —— True 表示确实取消了一个在跑的 Run；False 表示本来就没有在跑
        # 怎么做（取消并等待退出）：
        #   1. 查 Run；None、task 为空、或已 done → return False
        #   2. 没在取消中（task.cancelling() 为假）才 task.cancel()：
        #      重复 cancel 会打断正在退出的清理
        #   3. await asyncio.gather(task, return_exceptions=True) 等任务真的结束；return True
        # 例：stop 返回时 Run 的生成器已经 aclose 过，接着删沙箱目录不会撞上正在写的文件
        run = self._runs.get((user_id, conversation_id))
        if run is None or run.task is None or run.task.done():
            return False
        task = run.task
        # task.cancelling() 被标记取消了几次! 只有等于零时，才去调用 cancel ()
        if not task.cancelling():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return True

    # 【直接解读】逐个 cancel 全部 Run，再统一 gather
    async def close(self) -> None:
        """应用停止时取消进程内全部后台 Run。"""
        # 被谁调：runtime lifespan 退出阶段（stack.push_async_callback(runs.close)，
        #   在数据库与沙箱关闭之前）
        # 参数：
        #   无
        # 返回：
        #   None
        # 怎么做（先快照、再取消、后等待）：
        #   1. runs = tuple(self._runs.values())：先快照，避免边遍历边被 _finish 改字典
        #   2. 筛出未完成的 task，逐个 cancel（已在取消中的跳过）
        #   3. if tasks: await asyncio.gather(*tasks, return_exceptions=True)，取消异常不上抛
        # 例：应用收到 SIGTERM → 在跑的 3 个 Run 全部取消，gather 结束后才开始关连接池
        runs = tuple(self._runs.values())
        tasks = tuple(
            run.task for run in runs if run.task is not None and not run.task.done()
        )
        for task in tasks:
            if not task.cancelling():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _execute(
        self,
        key: ConversationRunKey,
        run: _ConversationRun,
        user_message: chat_schema.UserMessageRequest | None,
        prepare: Callable[[], Awaitable[None]],
    ) -> None:
        """【主动实现】执行新回合或恢复回合，并把结果发布给全部订阅者。"""
        # 业务场景：后台任务本体：先跑受理回调，再把 Planner 回合产生的事件逐条发布给订阅者。
        # 被谁调：start 里 create_task 起的后台任务（每回合一个），
        #   任务名 conversation-run:{user_id}:{conversation_id}
        # 参数：
        #   key: ConversationRunKey —— (user_id, conversation_id)，只用来拆出两个 id
        #   run: _ConversationRun —— 本次执行实例：写它的 ready（受理结果）、events（事件缓存）、
        #   finished
        #   user_message: UserMessageRequest | None —— None 表示恢复回合
        #   prepare: Callable[[], Awaitable[None]] —— 受理回调，来自 ConversationTurnService
        # 返回：
        #   None —— 结果全部通过 run 的字段表达：ready 交给 HTTP、events 交给订阅者、
        #   finished 交给 _consume
        # 怎么做（三段：受理、执行、收尾，失败分两条路）：
        #   1. await prepare()；成功立刻 run.ready.set_result(None)——
        #      HTTP 侧靠这个 Future 知道“受理完成、可以返回 200 并开始推流”
        #   2. responses = run_agent_turn(...)：把 PlannerTurnContext(user_id, conversation_id) 与
        #      user_message 交出去
        #   3. async for event in responses: self._publish(run, event)——事件只进共享缓存，
        #      谁来读由各订阅者的 _consume 决定
        #   4. finally: await responses.aclose()——异常和取消都要把生成器清理跑完
        #   5. except CancelledError：只记一条 info 日志，不发布 error（用户主动停的不该报错）
        #   6. except Exception：ready 未完成 → set_result(exc)，由 start 原样抛给 HTTP 层；
        #      ready 已完成（请求早已返回）→ 记异常日志并 publish 一条 error 事件，让前端知道这轮废了
        # 例：prepare 里会话不存在 → ready 拿到 ConversationNotFoundError，路由返回 404；
        #   模型调用中途失败 → 前端收到 {"type":"error","content":"模型调用失败，请稍后重试。"}
        # 准备工作和执行agent!
        # 1. 先做准备工作
        user_id, conversation_id = key
        # 2. 异常步骤和前置准备工作
        try:
            await prepare()
            # 发送信号
            run.ready.set_result(None)
            # 发送以后,正常调用agent
            responses = run_agent_turn(
                self._agents,
                self._files,
                PlannerTurnContext
                (
                    user_id,
                    conversation_id
                ),
                user_message
            )

            # 结果处理,发布事件!
            try:
                async  for event in responses:
                    self._publish(run,event)
            finally:
                await responses.aclose()

        except asyncio.CancelledError:
            # 外部关闭了run.task
            logger.info(f"智能体执行已停止: conversation_id={conversation_id}")
        except Exception as exc:
            if not run.ready.done():
                # 发生异常了 但是没有准备好! 证明是准备阶段出现的问题! 需要给start方法发送信息! 提供错误对象!
                run.ready.set_result(exc)
            else:
                # 证明是执行AGENTS期间出现的问题
                logger.exception(f"智能体执行异常: conversation_id={conversation_id}")
                self._publish(
                    run,
                    chat_schema.ChatStreamErrorEvent(
                        type="error",
                        content="模型调用失败，请稍后重试。",
                    ),
                )


    def _publish(self, run: _ConversationRun, event: RunEvent) -> None:
        """【主动实现】缓存事件并唤醒读取者；淘汰窗口之外的旧事件。"""
        # 业务场景：每条事件既要给当前订阅者，也要留给断线重连的人，而缓存不能无限涨。
        # 被谁调：_execute 的事件循环里逐条调用（run_agent_turn 每产出一个事件一次）
        # 参数：
        #   run: _ConversationRun —— 本次执行实例，本方法维护它的 events / replay_bytes / offset 三个字段
        #   event: RunEvent —— 一条 ChatStreamEventPayload（done 由 _consume 补，不经过这里）
        # 返回：
        #   None
        # 怎么做（写缓存 + 淘汰 + 唤醒，与 _consume 共享同一个 offset 窗口）：
        #   1. events.append(event)；replay_bytes 累加 len(event.model_dump_json().encode("utf-8"))
        #   2. while 队列非空且（条数 > 512 或 字节 > 2MB）：popleft 一条，
        #      replay_bytes 减掉它的字节数，run.offset += 1——offset 是“缓存里最旧一条的绝对序号”，
        #      被淘汰的旧事件靠它记账
        #   3. changed.set() 唤醒所有在 _consume 里等新事件的连接
        #   两个上限都要有：条数挡“事件太多”，字节挡“一条事件太大”
        #   （一条 message 可能带几 MB 的 parts）
        # 例：窗口满 512 后每来一条就丢队头一条，offset 从 0 涨到 1；
        #   此时 cursor 仍是 0 的订阅者在下一轮发现自己 < offset，被要求重连
        run.events.append(event)
        run.replay_bytes += len(event.model_dump_json().encode("utf-8"))

        # 判断长度
        while run.events and (
            len(run.events) > _REPLAY_EVENT_LIMIT
            or run.replay_bytes > _REPLAY_BYTE_LIMIT
        ):
            # 超长了 挪一个测一下!
            run.replay_bytes -= len(
                run.events.popleft().model_dump_json().encode("utf-8")
            )
            run.offset +=1
        # 发送信号
        run.changed.set()


    # 【直接解读】摘记录、补 ready、置 finished、唤醒订阅者
    def _finish(self, key: ConversationRunKey, run: _ConversationRun) -> None:
        """任务退出后移除运行记录并通知订阅者。"""
        # 被谁调：start 里 add_done_callback 挂的回调（task 结束或被取消时同步执行一次）
        # 参数：
        #   key: ConversationRunKey —— 注册表键
        #   run: _ConversationRun —— 刚结束的那次执行
        # 返回：
        #   None
        # 怎么做（四步收尾）：
        #   1. self._runs.get(key) is run 才 pop：防止覆盖后的新 Run 被误删
        #   2. ready 还没完成就补一个 ConversationBusyError（“对话在受理完成前已停止”），
        #      避免 start 永远等下去
        #   3. run.finished = True
        #   4. changed.set()：让 _consume 从等待里醒来，读到 finished 后补 done 并退出
        # 例：任务在执行前就被取消 → ready 补 Busy 错误，start 抛给 HTTP，而不是挂死
        if self._runs.get(key) is run:
            self._runs.pop(key, None)
        if not run.ready.done():
            run.ready.set_result(ConversationBusyError(detail="对话在受理完成前已停止"))
        run.finished = True
        run.changed.set()

    async def _consume(
        self,
        run: _ConversationRun,
        cursor: int,
    ) -> AsyncGenerator[RunEvent]:
        """【主动实现】按连接自己的位置读取共享缓存，断开连接不影响后台执行。"""
        # 业务场景：一条 SSE 连接按自己的 cursor 读共享缓存，连接断开不影响后台 Run。
        # 被谁调：start（cursor=0，首订阅者）与 subscribe（cursor=run.offset，重连者）；
        #   每个 SSE 连接一条生成器
        # 参数：
        #   run: _ConversationRun —— 共享缓存（events 队列 + offset 起点 + finished 标志）
        #   cursor: int —— 这条连接下一条要读的绝对序号；0 = 从缓存里最旧的一条开始，
        #   run.offset = 只要从现在起的新事件
        # 返回：
        #   AsyncGenerator[RunEvent] —— 按序 yield 缓存事件，正常结束时最后 yield 一条 done；
        #   落后太多则 yield 一条 error 后结束
        # 怎么做（四步循环，读的是 _publish 写的那套 offset/events）：
        #   1. cursor < run.offset：要读的事件已被淘汰 → yield error（“事件流消费速度过慢，
        #      请重新连接以恢复最新状态。”）后 return——硬凑一份残缺重放会让前端状态和真实状态永久错位
        #   2. cursor < run.offset + len(run.events)：event = run.events[cursor - run.offset]，
        #      cursor += 1，yield event（绝对序号换算成队列下标）
        #   3. 缓存读完且 run.finished：yield 一条 done 后 return
        #   4. 否则 run.changed.clear() 再 await run.changed.wait()：先清再等，两步之间不让出执行权，
        #      避免漏掉 _publish 的唤醒
        # 例：offset=3、缓存 5 条（绝对序号 3~7）→ cursor=3 连上来按序发这 5 条，再等实时增量；
        #   cursor=1 连上来 → 直接收到“消费速度过慢”错误
        while True:
            # cursor 落后于淘汰位置: 中间的事件
            if cursor < run.offset:
                # cursor 落后于淘汰位置: 中间的事件
                yield chat_schema.ChatStreamErrorEvent(
                    type="error",
                    content="事件流消费速度过慢，请重新连接以恢复最新状态。",
                )
                return
            if cursor < run.offset + len(run.events):
                event = run.events[cursor - run.offset]
                cursor += 1
                yield event
            elif run.finished:
                yield chat_schema.ChatStreamDoneEvent(type="done")
                return
            else:
                # clear 到 wait 之间不让出，避免漏掉 _publish 的唤醒
                run.changed.clear()
                await run.changed.wait()

    # 【直接解读】只 yield 一条 done
    async def _completed_subscription(self) -> AsyncGenerator[RunEvent]:
        """构造已结束 Run 的空订阅。"""
        # 被谁调：subscribe 在注册表里查不到 Run 时返回它
        # 参数：
        #   无
        # 返回：
        #   AsyncGenerator[RunEvent] —— 只有一条 ChatStreamDoneEvent(type="done")
        # 怎么做（直接产出一条 done）：
        #   1. yield chat_schema.ChatStreamDoneEvent(type="done")；SSE 端拿到 done 就正常结束响应
        # 例：刷新页面后重订阅一个已经跑完的会话 → 立刻收到 done，不再挂着连接
        yield chat_schema.ChatStreamDoneEvent(type="done")

async def run_agent_turn(
    agents: AgentManager,
    files: DockerSandboxManager,
    turn_context: PlannerTurnContext,
    user_message: chat_schema.UserMessageRequest | None,
) -> AsyncGenerator[chat_schema.ChatStreamEventPayload]:
    """执行新回合或从待执行检查点恢复，把 LangGraph 流翻译成聊天事件。"""
    # 作用：四种聊天事件（subagent_status / thinking / message_delta / message）唯一的
    #   产出地；done 不在这发，由 _consume 在 finished 后补
    # 参数：
    #   agents —— create_planner 建卷、建容器（03_08 的 get_backend）
    #   files —— 投影 message 时解析附件
    #   turn_context —— 只含 user_id / conversation_id，用来建 config、定位沙箱目录
    #   user_message —— None 表示恢复回合：input 传 None，LangGraph 从待执行检查点继续
    # 返回：AsyncGenerator[ChatStreamEventPayload]，按时间顺序逐条产出
    # 步骤：
    #   1. 备输入：新回合包成一条 HumanMessage；恢复回合给 None，打开始日志
    #   2. create_planner 建容器：失败要趁响应头没发时暴露，所以放在流式循环之前
    #   3. 一个回合一个 MessageDeltaParser：_seen 保证同一条消息只 reset 一次
    #   4. astream 开三种 stream_mode，循环里按 chunk["type"] 分三支翻译（见行内示例）
    user_id, conversation_id = turn_context.user_id, turn_context.conversation_id
    input_messages: list[BaseMessage] | None = (
        [schema_to_human_message(user_message)] if user_message is not None else None
    )
    logger.info(
        f"智能体回合开始: conversation_id={conversation_id}, "
        f"resume={user_message is None}, "
        f"parts={len(user_message.parts) if user_message is not None else 0}"
    )
    planner = await agents.create_planner(user_id, conversation_id)
    deltas = MessageDeltaParser()
    # aclosing：正常/异常/取消都会 aclose()，把 LangGraph 内部清理跑完
    # cast：astream 声明无 aclose，运行时是异步生成器，只为过类型检查
    async with aclosing(
        cast(
            AsyncGenerator[StreamPart[Any, Any]],
            planner.astream(
                # input 例：{"messages": [HumanMessage("华北区上月销售额")]}
                # input=None = 不注入新消息，从待执行检查点继续——LangGraph 靠它区分
                # 新回合与恢复回合，因此这里必须靠 user_message 是否为 None 分两支
                input={"messages": input_messages}
                if input_messages is not None
                else None,
                # config 例：{"configurable": {"thread_id":
                #   "user_12:conversation_<uuid>", ...}}——决定读哪个检查点
                config=build_planner_config(
                    turn_context.user_id, turn_context.conversation_id
                ),
                stream_mode=["updates", "custom", "messages"],
                # {
                #     "type": "updates" | "custom" | "messages", # 正好对应上面stream_mode
                #     "ns": (), # 子图命名空间，区分是主planner还是哪个子Agent（explorer/analyst）发的
                #     "data": {} # 真正业务载荷
                # }
                version="v2",
            ),
        )
    ) as stream:
        async for chunk in stream:
            # chunk 的三种形状（type 决定走哪一支）：
            #   {"type": "custom",   "data": SubagentStatusActivity(...)}
            #   {"type": "messages", "data": (AIMessageChunk("SELECT"),
            #       {"lc_agent_name": "planner", ...})}
            #   {"type": "updates",  "data": {"model": {"messages": [AIMessage(…)]}}}
            # ── ① custom → subagent_status：deepagents 中间件发来的现成活动对象
            if chunk.get("type") == "custom":
                activity = chunk.get("data")
                # activity 例：SubagentStatusActivity(delegation_id="d-1",
                #   agent_type="explorer", status="running")；其余活动类型直接丢弃
                if isinstance(activity, SubagentStatusActivity):
                    yield chat_schema.ChatStreamSubagentStatusEvent(
                        type="subagent_status",
                        delegation_id=activity.delegation_id,
                        agent_type=activity.agent_type,
                        status=activity.status,
                    )
                continue
            # ── ② messages → thinking / message_delta：模型流式增量，前端打字机用
            if chunk.get("type") == "messages":
                # != "planner" 的（子 agent 的 token）→ 丢弃。explorer 的思考和 SQL 是后台中间过程，不该出现在用户的对话气泡里；
                # data = (增量, 元数据)：data[0]=token，data[1]=元数据 dict
                # 角色名由 deepagents 写进 lc_agent_name，planner 自己的就是 "planner"
                data = chunk.get("data")
                # 子 Agent（explorer 等）的思考和 SQL 解释不属于本次回复 → 整条丢弃；
                # 元数据缺该字段时按 planner 放行
                if (
                    isinstance(data, tuple)
                    and data[1].get("lc_agent_name", "planner") != "planner"
                ):
                    continue
                # parse 返回 (类别, MessageDelta)，例：
                #   ("thinking", {"message_id": "run-1",
                #                 "delta": "先看表结构", "reset": True})
                #   ("text",     {"message_id": "run-2",
                #                 "delta": "SELECT", "reset": False})
                # reset=True = 消息首次出现（前端开新气泡）；"text" 归为 message_delta
                for kind, delta in deltas.parse(chunk.get("data")):
                    if kind == "thinking":
                        yield chat_schema.ChatStreamThinkingEvent(
                            type="thinking", **delta
                        )
                    else:
                        yield chat_schema.ChatStreamMessageDeltaEvent(
                            type="message_delta", **delta
                        )
                continue
            # ── ③ updates → 完整 message：节点跑完才投影，其余 chunk 类型跳过
            if chunk.get("type") != "updates":
                continue
            # chunk["data"] 例：{"model": {"messages": [AIMessage("查询结果…")]}}
            #   {"tools": {"messages": [ToolMessage(...)]}}——只认这两个节点
            responses = await project_messages(
                update_messages(chunk.get("data")),
                files,
                user_id,
                conversation_id,
            )
            for response in responses:
                yield chat_schema.ChatStreamMessageEvent(
                    type="message",
                    message=response,
                )

    logger.info(f"智能体回合结束: conversation_id={conversation_id}")