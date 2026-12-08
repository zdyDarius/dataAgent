"""应用内会话标题、资源删除与定时清理任务。"""

import asyncio
from collections.abc import Awaitable, Callable
from uuid import UUID

from loguru import logger

from app.assistant.services.conversation import ConversationLifecycleService
from app.assistant.services.title import ConversationTitleService
from app.shared.clients.postgres_client_manager import PostgresClientManager

# 5 分钟扫一轮：删除是异步收尾，用户不需要秒级生效；扫太勤只是空转 PG
_CLEANUP_INTERVAL_SECONDS = 300


class ConversationTasks:
    """在 Web 事件循环中执行任务，并在资源关闭前取消和回收任务。"""

    def __init__(
        self,
        postgres: PostgresClientManager,
        conversations: ConversationLifecycleService,
    ) -> None:
        # 被谁调：runtime._create_resources（启动一次），实例进 WebResources.tasks
        # 参数：
        #   postgres: PostgresClientManager —— 标题服务自己开事务时用
        #   conversations: ConversationLifecycleService —— 真正的清理逻辑
        # 返回：
        #   None
        # 怎么做（存依赖 + 初始化集合与标志）：
        #   1. self._postgres、self._conversations 存依赖
        #   2. self._tasks = set()：登记所有后台任务，close 时统一取消
        #   3. self._closing = False：关闭标志，关了就拒绝新任务
        # 例：启动后 _tasks 里只有 _cleanup_loop 一个任务
        self._postgres = postgres
        self._conversations = conversations
        self._tasks: set[asyncio.Task] = set()
        self._closing = False

    def start(self) -> None:
        """启动周期清理，首轮立即扫描持久化的待删除记录。"""
        # 被谁调：runtime lifespan 启动阶段（resources.tasks.start()，每个进程一次）
        # 参数：
        #   无
        # 返回：
        #   None
        # 怎么做（一步）：
        #   1. self._submit("conversation-cleanup", self._cleanup_loop)：
        #      清理循环也是普通后台任务，走和标题、删除同一个提交通道
        # 例：启动后立刻跑第一轮扫描（补删 + 草稿清理），不用等 5 分钟
        self._submit("conversation-cleanup", self._cleanup_loop)

    def generate_title(
        self, user_id: int, conversation_id: UUID, user_text: str
    ) -> None:
        """后台生成标题；关闭期间跳过，失败保留即时标题，不重试。"""
        # 被谁调：api_create_conversation（带初始消息且非草稿时）与
        #   ConversationTurnService.start（prepare 提交成功后，草稿或默认标题的会话）
        # 参数：
        #   user_id: int —— 会话归属
        #   conversation_id: UUID —— 要改标题的会话，同时进任务名
        #   user_text: str —— 首条消息正文；即时标题取它前 64 字，模型输入也用它
        # 返回：
        #   None —— 立即返回，标题在后台生成，结果只体现在数据库的 title 列
        # 怎么做（两步；失败兜底由 _submit 挂的结束回调统一记，这里只写业务）：
        #   1. self._closing 时直接 return：关闭期不再接新任务（静默——标题只是装饰）
        #   2. generate() 闭包只写业务：调 ConversationTitleService
        #      .generate_and_update（标题服务自己开事务、自己 commit），交给 _submit
        # 例：模型超时或报错 → _on_done 记日志，用户看到的仍是首条消息前 64 字
        if self._closing:
            return

        async def generate() -> None:
            # 只写业务：调标题服务；失败兜底由 _submit 挂的结束回调统一记
            await ConversationTitleService(self._postgres).generate_and_update(
                user_id, conversation_id, user_text
            )

        self._submit(f"conversation-title:{conversation_id}", generate)

    def delete_conversation(self, user_id: int, conversation_id: UUID) -> None:
        """提交会话物理资源清理；持久化删除标记用于后续补偿。"""
        # 被谁调：api_delete_conversations（标记成功后提交，每个会话一次）
        # 参数：
        #   user_id: int / conversation_id: UUID —— 要清理的会话与归属
        # 返回：
        #   None —— 立即返回，清理在后台任务里跑
        # 怎么做（一步；lambda 把参数绑成无参调用，交给 _submit 统一登记）：
        #   1. self._submit(name, lambda: ...delete_conversation_resources(...))——
        #      失败日志、结束摘除全由 _submit 挂的 _on_done 统一负责
        # 例：提交抛 RuntimeError → 路由记日志“等待定时补偿”；库里已有删除标记，
        #   下一轮照样删干净
        self._submit(
            f"conversation-delete:{conversation_id}",
            lambda: self._conversations.delete_conversation_resources(
                user_id, conversation_id
            ),
        )

    async def close(self) -> None:
        """取消并等待任务退出，随后应用可关闭数据库和沙箱。"""
        # 被谁调：runtime lifespan 退出阶段（stack 回调，逆序关闭时排在数据库/沙箱前）
        # 参数：
        #   无
        # 返回：
        #   None
        # 怎么做（四步：拒新、取消、等待、清空）：
        #   1. self._closing = True：之后 _submit 直接拒绝新任务，
        #      generate_title 也直接 return
        #   2. 先复制 self._tasks 快照，再逐个 cancel()——回调会改集合，
        #      不能边遍历边删
        #   3. await asyncio.gather(*tasks, return_exceptions=True)：等它们真的退出，
        #      取消异常不上抛
        #   4. self._tasks.clear()
        # 例：退出时正在生成标题 → 任务被取消，shutdown 不被拖住；close 后关库和沙箱
        self._closing = True
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()

    def _submit(self, name: str, operation: Callable[[], Awaitable[object]]) -> None:
        # 被谁调：start、generate_title 与 delete_conversation（每次提交后台任务一次）
        # 参数：
        #   name: str —— 任务名，出现在 asyncio 调试输出与失败日志里
        #   operation: Callable[[], Awaitable[object]] —— 无参可等待工厂，
        #   延后到创建任务前一刻才调用
        # 返回：
        #   None —— 提交成功即返回；关闭期或无事件循环时抛异常
        # 怎么做（四步，重点是失败时关协程）：
        #   1. self._closing → raise RuntimeError("后台任务服务正在关闭")：
        #      让调用方知道没提交成功
        #   2. coro = operation()：此刻才拿协程对象，失败路径才有东西可关
        #   3. try: asyncio.create_task(coro, name=name)；except: coro.close()
        #      再 raise——create_task 失败时协程已创建但永远不会被调度，
        #      不 close 会打 “coroutine was never awaited”并漏掉内部资源清理
        #   4. 加进 self._tasks，add_done_callback(self._on_done)：
        #      结束摘除 + 失败记日志，全在回调里
        # 例：事件循环已关闭时提交 → create_task 抛 RuntimeError → 协程被 close，
        #   调用方收到异常（路由记日志，靠补偿兜底）
        if self._closing:
            raise RuntimeError("后台任务服务正在关闭")
        coro = operation()
        try:
            task = asyncio.create_task(coro, name=name)
        except Exception:
            # create_task 失败时协程对象已经创建但永远不会被调度，必须显式 close()，
            # 否则解释器会打 “coroutine was never awaited” 并漏掉协程内部的资源
            coro.close()
            raise
        self._tasks.add(task)
        task.add_done_callback(self._on_done)

    def _on_done(self, task: asyncio.Task) -> None:
        """任务结束统一收尾：从集合摘除；失败（非取消）记日志。"""
        # 被谁调：asyncio 的 done 回调——start、generate_title、delete_conversation
        #   提交的每个任务结束时各一次
        # 参数：
        #   task: asyncio.Task —— 刚结束的任务；get_name() 取回提交时的任务名
        # 返回：
        #   None
        # 怎么做（两步，先摘后查）：
        #   1. self._tasks.discard(task)：无论怎么结束都摘除，集合不越攒越大
        #   2. 取消的任务直接 return——task.exception() 对取消任务会抛
        #      CancelledError，必须先挡；其余取 exception()，非 None 记日志
        # 例：标题任务抛 TimeoutError → 记一行“后台任务失败”，名字取自任务名；
        #   close() 取消 → 只摘除，不打失败日志
        self._tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.opt(exception=exc).error("后台任务失败: name={}", task.get_name())

    async def _cleanup_loop(self) -> None:
        """在当前 Web 进程中串行执行周期扫描。"""
        # 被谁调：start 提交的后台任务（每进程一个，直到 close 取消）
        # 参数：
        #   无
        # 返回：
        #   None —— 无限循环，靠取消退出
        # 怎么做（一轮两件事，再睡）：
        #   1. try 里直接 await 两类扫描：先 cleanup_pending_deletions
        #      （补偿优先——用户已经点过删除，尽快收尾），再 cleanup_expired_drafts
        #      （清 24h 没动的草稿）
        #   2. except Exception: logger.exception——失败不炸循环，下一轮照跑；
        #      不捕 BaseException，close() 的取消照样放行
        #   3. await asyncio.sleep(300)：5 分钟一轮，扫太勤只是空转 PG
        # 例：某轮 PG 抖动 → 记日志，睡 5 分钟后下一轮继续
        while True:
            try:
                await self._conversations.cleanup_pending_deletions()
                await self._conversations.cleanup_expired_drafts()
            except Exception:  # noqa: BLE001
                logger.exception("周期清理失败")
            await asyncio.sleep(_CLEANUP_INTERVAL_SECONDS)