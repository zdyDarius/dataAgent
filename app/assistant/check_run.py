# 文件：app/assistant/check_run.py
"""运行生命周期自检：Run 注册表、事件流、会话生命周期、后台任务。

Run 注册表与事件投影全部用假实现（假 Agent、假沙箱、假流），不连模型也不建容器；
会话生命周期连真 PG，但建在临时 schema 里，跑完 DROP SCHEMA CASCADE。
在项目根目录执行：uv run python -m app.assistant.check_run
"""

import asyncio
from collections.abc import AsyncGenerator
from types import SimpleNamespace
from typing import Any
from uuid import UUID

from langchain_core.messages import AIMessage, AIMessageChunk, HumanMessage
from loguru import logger
from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.assistant import errors
from app.assistant.agents.context import PlannerTurnContext, SubagentStatusActivity
from app.assistant.models import chat as chat_schema
from app.assistant.models.conversation import Conversation  # noqa: F401  建表要用
from app.assistant.repositories.conversation import conversation_repository
from app.assistant.services import run as run_module
from app.assistant.services import tasks as tasks_module
from app.assistant.services.conversation import (
    AttachmentService,
    ConversationLifecycleService,
    list_messages,
)
from app.assistant.services.run import ConversationRunService
from app.assistant.services.tasks import ConversationTasks
from app.shared.config.app_config import cfg
from app.shared.database.base import AssistantBase

USER_ID = 7
CONVERSATION_ID = UUID("dddddddd-dddd-4ddd-8ddd-dddddddddddd")
SCHEMA = "chk_03_12"


def _delta(value: str) -> chat_schema.ChatStreamMessageDeltaEvent:
    """构造一条正文增量事件，用来观察缓存与重放。"""
    return chat_schema.ChatStreamMessageDeltaEvent(
        type="message_delta", message_id="m1", delta=value, reset=False
    )


async def _noop() -> None:
    """空的受理动作。"""


class FakeFiles:
    """假沙箱门面：投影层只用到 resolve_artifact。"""

    async def resolve_artifact(
        self, user_id: int, conversation_id: UUID, path: str
    ) -> str | None:
        return None


class FakeAgents:
    """假 Agent 管理器：只提供建图与读状态。"""

    def __init__(self, planner: Any = None) -> None:
        self.calls: list[tuple[int, UUID]] = []
        self._planner = planner

    async def create_planner(self, user_id: int, conversation_id: UUID) -> Any:
        self.calls.append((user_id, conversation_id))
        return self._planner

    async def read_planner_state(self, user_id: int, conversation_id: UUID) -> Any:
        return SimpleNamespace(values={"messages": [AIMessage(id="a1", content="结论")]})


async def show_registry() -> None:
    """注册冲突、事件订阅、重放窗口、停止与关闭。"""
    print("Run 注册表：")
    service = ConversationRunService(FakeAgents(), FakeFiles())  # type: ignore[arg-type]
    gate = asyncio.Event()

    async def slow_turn(*args: Any, **kwargs: Any) -> AsyncGenerator[Any]:
        yield _delta("一")
        await gate.wait()
        yield _delta("二")

    original = run_module.run_agent_turn
    run_module.run_agent_turn = slow_turn  # type: ignore[assignment]
    try:
        first_stream = await service.start(USER_ID, CONVERSATION_ID, None, prepare=_noop)
        first = await first_stream.__anext__()
        await first_stream.aclose()
        print(f"  首个事件 = {first.type} / {first.delta}")
        print(f"  运行中 = {service.is_running(USER_ID, CONVERSATION_ID)}")
        print(f"  运行中的会话 = {service.running_conversation_ids(USER_ID)}")
        try:
            await service.start(USER_ID, CONVERSATION_ID, None, prepare=_noop)
            print("  重复启动被拒 = False")
        except errors.ConversationRunConflictError:
            print("  重复启动被拒 = ConversationRunConflictError")

        late = service.subscribe(USER_ID, CONVERSATION_ID)
        gate.set()
        replayed = [event.type async for event in late]
        print(f"  后来订阅者收到 = {replayed}")
        await asyncio.sleep(0)
        print(f"  结束后仍在跑 = {service.is_running(USER_ID, CONVERSATION_ID)}")
        finished = [event.type async for event in service.subscribe(USER_ID, CONVERSATION_ID)]
        print(f"  已结束的订阅 = {finished}")
    finally:
        run_module.run_agent_turn = original  # type: ignore[assignment]
        gate.set()

    limit = run_module._REPLAY_EVENT_LIMIT
    run_module._REPLAY_EVENT_LIMIT = 2
    try:
        run = run_module._ConversationRun(
            ready=asyncio.get_running_loop().create_future()
        )
        for index in range(5):
            service._publish(run, _delta(str(index)))
        print(f"  淘汰后缓存 = {[event.delta for event in run.events]}，offset = {run.offset}")
        stale = service._consume(run, 0)
        print(f"  落后订阅者 = {(await stale.__anext__()).type}")
        await stale.aclose()
    finally:
        run_module._REPLAY_EVENT_LIMIT = limit

    gate2 = asyncio.Event()

    async def never_turn(*args: Any, **kwargs: Any) -> AsyncGenerator[Any]:
        yield _delta("x")
        await gate2.wait()

    run_module.run_agent_turn = never_turn  # type: ignore[assignment]
    try:
        running_stream = await service.start(
            USER_ID, CONVERSATION_ID, None, prepare=_noop
        )
        await running_stream.__anext__()
        await running_stream.aclose()
        print(f"  停止正在跑的 Run = {await service.stop(USER_ID, CONVERSATION_ID)}")
    finally:
        run_module.run_agent_turn = original  # type: ignore[assignment]
        gate2.set()
    await service.close()


async def show_turn_events() -> None:
    """三类 chunk 各自投影成什么事件。"""
    print("\n回合事件投影：")
    seen_inputs: list[Any] = []

    class FakePlanner:
        async def astream(self, **kwargs: Any) -> AsyncGenerator[dict[str, Any]]:
            seen_inputs.append(kwargs.get("input"))
            yield {
                "type": "custom",
                "data": SubagentStatusActivity("call_1", "explorer", "running"),
            }
            yield {"type": "custom", "data": "不是活动对象"}
            yield {
                "type": "messages",
                "data": (
                    AIMessageChunk(id="m1", content="华东"),
                    {"lc_agent_name": "planner"},
                ),
            }
            yield {
                "type": "messages",
                "data": (
                    AIMessageChunk(id="m2", content="子图输出"),
                    {"lc_agent_name": "explorer"},
                ),
            }
            yield {
                "type": "updates",
                "data": {"model": {"messages": [AIMessage(id="a1", content="结论")]}},
            }
            yield {"type": "other", "data": None}

    agents = FakeAgents(FakePlanner())
    events = [
        event
        async for event in run_module.run_agent_turn(
            agents,  # type: ignore[arg-type]
            FakeFiles(),  # type: ignore[arg-type]
            PlannerTurnContext(USER_ID, CONVERSATION_ID),
            chat_schema.UserMessageRequest(
                parts=[chat_schema.TextContent(type="text", text="昨天华东的 GMV")]
            ),
        )
    ]
    print(f"  事件序列 = {[event.type for event in events]}")
    print(f"  子 Agent 状态 = {events[0].delegation_id} / {events[0].status}")
    print(f"  正文增量 = {events[1].delta!r}")
    print(f"  子图增量被过滤 = {[e.type for e in events].count('message_delta') == 1}")
    print(f"  末条是整条消息 = {events[-1].type}")
    print(f"  首轮 input 带消息 = {isinstance(seen_inputs[0]['messages'][0], HumanMessage)}")

    seen_inputs.clear()
    await _drain(
        run_module.run_agent_turn(
            agents,  # type: ignore[arg-type]
            FakeFiles(),  # type: ignore[arg-type]
            PlannerTurnContext(USER_ID, CONVERSATION_ID),
            None,
        )
    )
    print(f"  恢复回合 input = {seen_inputs[0]}")

    messages = await list_messages(
        agents,  # type: ignore[arg-type]
        FakeFiles(),  # type: ignore[arg-type]
        USER_ID,
        CONVERSATION_ID,
    )
    print(f"  list_messages 条数 = {len(messages)}")
    print(f"  role = {messages[0].role}")


async def _drain(stream: AsyncGenerator[Any]) -> list[Any]:
    """把异步生成器读空。"""
    return [event async for event in stream]


class FakeRuns:
    """假 Run 服务：记录 stop 调用，并可声明“正在跑”。"""

    def __init__(self) -> None:
        self.running = False
        self.stopped: list[UUID] = []

    def is_running(self, user_id: int, conversation_id: UUID) -> bool:
        return self.running

    async def stop(self, user_id: int, conversation_id: UUID) -> bool:
        self.stopped.append(conversation_id)
        return True


class FakeStateAgents:
    """假 Agent 管理器：只提供 checkpoint 清理。"""

    def __init__(self) -> None:
        self.deleted: list[UUID] = []

    async def delete_conversation_state(
        self, user_id: int, conversation_id: UUID
    ) -> None:
        self.deleted.append(conversation_id)


class FakeSandbox:
    """假沙箱门面：只提供目录删除与文件下载。"""

    def __init__(self) -> None:
        self.deleted: list[UUID] = []

    async def delete_conversation(self, user_id: int, conversation_id: UUID) -> None:
        self.deleted.append(conversation_id)

    async def download_file(
        self, user_id: int, conversation_id: UUID, path: str
    ) -> bytes:
        if path == "missing.csv":
            raise FileNotFoundError(path)
        return b"csv"


def _build_pg() -> tuple[Any, Any]:
    """在临时 schema 上建会话表，返回 (engine, 假 PG 管理器)。"""
    endpoint = cfg.auth_postgresql
    engine = create_async_engine(
        URL.create(
            drivername="postgresql+psycopg",
            username=endpoint.user,
            password=endpoint.password.get_secret_value(),
            host=endpoint.host,
            port=endpoint.port,
            database=endpoint.database,
        ),
        connect_args={"options": f"-csearch_path={SCHEMA}"},
    )
    session_factory = async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )

    class _PG:
        """只提供 session() 的假管理器。"""

        session = session_factory

    return engine, _PG()


async def show_lifecycle() -> None:
    """删除标记、资源清理、草稿与待删除两批回收、附件下载。"""
    print("\n会话生命周期（临时 schema）：")
    engine, fake_pg = _build_pg()
    agents = FakeStateAgents()
    sandbox = FakeSandbox()
    runs = FakeRuns()
    service = ConversationLifecycleService(
        lambda: conversation_repository(fake_pg),  # type: ignore[arg-type]
        agents,  # type: ignore[arg-type]
        sandbox,  # type: ignore[arg-type]
        runs,  # type: ignore[arg-type]
    )
    try:
        async with engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))
            await connection.run_sync(AssistantBase.metadata.create_all)

        async with conversation_repository(fake_pg) as repo:  # type: ignore[arg-type]
            target = await repo.create(USER_ID, "待删除会话")
            draft = await repo.create(USER_ID, "草稿会话", is_draft=True)
            pending = await repo.create(USER_ID, "已标删会话")
            await repo.update(
                USER_ID, pending.id, deletion_requested_at=target.create_at
            )

        marked = await service.request_conversation_deletion(USER_ID, target.id)
        async with conversation_repository(fake_pg) as repo:  # type: ignore[arg-type]
            after = await repo.get(USER_ID, target.id, include_deleting=True)
        print(f"  标记删除 = {marked}，带时间戳 = {after.deletion_requested_at is not None}")
        print(f"  标记时停了 Run = {runs.stopped == [target.id]}")
        again = await service.request_conversation_deletion(USER_ID, target.id)
        print(f"  重复标记 = {again}")

        async with conversation_repository(fake_pg) as repo:  # type: ignore[arg-type]
            attachments = AttachmentService(repo, sandbox)  # type: ignore[arg-type]
            print(f"  下载附件 = {await attachments.download(USER_ID, draft.id, 'a.csv')!r}")
            try:
                await attachments.download(USER_ID, draft.id, "missing.csv")
            except errors.AttachmentNotFoundError as exc:
                print(f"  缺附件 -> {type(exc).__name__}")
            try:
                await attachments.download(USER_ID + 1, draft.id, "a.csv")
            except errors.ConversationNotFoundError:
                print("  别人下载 -> ConversationNotFoundError")

        deleted = await service.delete_conversation_resources(USER_ID, target.id)
        print(f"  物理清理 = {deleted}")
        print(f"  checkpoint 清过 = {agents.deleted == [target.id]}")
        print(f"  沙箱目录清过 = {sandbox.deleted == [target.id]}")
        async with conversation_repository(fake_pg) as repo:  # type: ignore[arg-type]
            gone = await repo.get(USER_ID, target.id, include_deleting=True)
        print(f"  行已删除 = {gone is None}")

        runs.running = True
        blocked = await service.delete_conversation_resources(
            USER_ID, draft.id, draft_expired_before=target.create_at
        )
        runs.running = False
        print(f"  草稿在跑时不动 = {blocked is False}")

        expired = await service.cleanup_expired_drafts()
        print(f"  本批过期草稿 = {expired}（cutoff 之后的不算）")

        runs.running = True
        pending_batch = await service.cleanup_pending_deletions()
        runs.running = False
        print(f"  待删除回收 = {pending_batch}（已标删的不看 is_running）")

        async with conversation_repository(fake_pg) as repo:  # type: ignore[arg-type]
            remaining = await repo.list_by_user(USER_ID)
            kept_draft = await repo.get(USER_ID, draft.id)
        print(f"  剩余 = {[item.title for item in remaining]}")
        print(f"  草稿还在 = {kept_draft is not None}")
    finally:
        async with engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE"))
        await engine.dispose()
        print(f"  临时 schema 已清理 = {SCHEMA}")


class FakeTitleService:
    """假标题服务：记录调用，用来验证后台任务确实提交了。"""

    calls: list[UUID] = []

    def __init__(self, postgres: Any) -> None:
        self._postgres = postgres

    async def generate_and_update(
        self, user_id: int, conversation_id: UUID, user_text: str
    ) -> None:
        FakeTitleService.calls.append(conversation_id)
        if user_text == "boom":
            raise RuntimeError("模型炸了")


class FakeLifecycle:
    """假生命周期服务：记录清理调用次数。"""

    def __init__(self) -> None:
        self.deleted: list[UUID] = []
        self.cleaned = 0

    async def delete_conversation_resources(
        self, user_id: int, conversation_id: UUID
    ) -> bool:
        self.deleted.append(conversation_id)
        return True

    async def cleanup_pending_deletions(self) -> int:
        self.cleaned += 1
        return 0

    async def cleanup_expired_drafts(self) -> int:
        self.cleaned += 1
        return 0


async def show_tasks() -> None:
    """后台任务：提交、关闭守卫、失败只记日志。"""
    print("\n后台任务：")
    lifecycle = FakeLifecycle()
    tasks = ConversationTasks(object(), lifecycle)  # type: ignore[arg-type]
    original = tasks_module.ConversationTitleService
    tasks_module.ConversationTitleService = FakeTitleService  # type: ignore[assignment]
    try:
        tasks.start()
        await asyncio.sleep(0.01)
        print(f"  首轮清理次数 = {lifecycle.cleaned}")
        print(f"  周期任务名 = {[t.get_name() for t in tasks._tasks]}")
        tasks.generate_title(USER_ID, CONVERSATION_ID, "昨天华东的 GMV")
        tasks.delete_conversation(USER_ID, CONVERSATION_ID)
        await asyncio.sleep(0.01)
        print(f"  标题任务跑过 = {FakeTitleService.calls == [CONVERSATION_ID]}")
        print(f"  删除任务跑过 = {lifecycle.deleted == [CONVERSATION_ID]}")
        tasks.generate_title(USER_ID, CONVERSATION_ID, "boom")
        await asyncio.sleep(0.01)
        print(f"  失败不重试 = {len(FakeTitleService.calls) == 2}")
    finally:
        tasks_module.ConversationTitleService = original  # type: ignore[assignment]

    await tasks.close()
    print(f"  关闭后任务数 = {len(tasks._tasks)}")
    print(f"  关闭后跳过标题 = {tasks.generate_title(USER_ID, CONVERSATION_ID, 'x') is None}")
    try:
        tasks.delete_conversation(USER_ID, CONVERSATION_ID)
    except RuntimeError as exc:
        print(f"  关闭后提交被拒 = {exc}")


async def main() -> None:
    """依次验证四部分。"""
    logger.remove()
    logger.add(lambda message: None, level="ERROR")
    await show_registry()
    await show_turn_events()
    await show_lifecycle()
    await show_tasks()


if __name__ == "__main__":
    from app.shared.async_runtime import run_async

    run_async(main())