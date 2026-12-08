# 文件：app/assistant/services/conversation.py
"""会话回合、历史与附件读取，以及会话资源生命周期。"""

# =====================================================================
# 课堂骨架。配套完整实现：../app_assistant/services/conversation.py（493 行，
# 每个方法都有步骤注释和数据示例，课前预习、课后 diff 都看它）。
#
# 用法：
#   【主动实现】的方法：课上跟着步骤提示补实现，写完和完整实现对照。
#   【直接解读】的方法：代码就在下面，带步骤注释，读懂即可，不用写。
#
# 为什么有的写、有的不写：
#   要写的 = 藏着设计决策的方法——先停 Run 还是先改状态、事务在哪结束、删除怎么幂等。这些决策写错，
#            整个模块的行为就错。
#   给全的 = 纯搬运——逐字段拷贝、参数转发、一行推导式，逐行写没有
#            教学价值，读懂注释就够了。
# =====================================================================

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

from app.assistant import errors
from app.assistant.errors import (
    ConversationNotFoundError,
    ConversationNotResumableError,
)
from app.assistant.messages import project_messages
from app.assistant.models import chat as chat_schema
from app.assistant.repositories.conversation import ConversationPGRepo
from app.assistant.services.run import ConversationRunService

if TYPE_CHECKING:
    from app.assistant.agents.manager import AgentManager
    from app.assistant.services.tasks import ConversationTasks
    from app.sandbox import DockerSandboxManager

# 草稿保留 24 小时：短于一天，用户第二天回来会话已经没了；
# 长于一天，库里会堆一批永远不会打开的会话
_DRAFT_TTL_MINUTES = 1440
_CLEANUP_BATCH_SIZE = 100


# 【直接解读】读图状态里的 messages，交给投影层
async def list_messages(
    agents: AgentManager,
    files: DockerSandboxManager,
    user_id: int,
    conversation_id: UUID,
) -> list[chat_schema.MessageResponse]:
    """从 LangGraph 最新线程状态读取消息。"""
    # 被谁调：GET /chat/ls/{conversation_id} → api_get_messages（每打开一个会话一次）
    # 参数：
    #   agents: AgentManager —— 编译 Planner 并读最新 StateSnapshot
    #   files: DockerSandboxManager —— 投影时解析产物附件
    #   user_id: int / conversation_id: UUID —— 同时是 thread_id 的组成，决定读哪条线程
    # 返回：
    #   list[MessageResponse] —— 按时间顺序的完整消息；状态里没有 messages、或值不是列表时返回 []
    # 怎么做（三步）：
    #   1. state = await agents.read_planner_state(...)，取 state.values.get("messages", [])
    #   2. 不是 list 就返回 []（检查点里的值不一定是我们想要的形状）
    #   3. 交给 project_messages 逐条投影——历史接口与流式路径共用同一个投影函数，前端拿到的结构一致
    # 例：跑了 3 轮的会话 → 返回 6 条（3 条 user + 3 条 assistant），带附件的那条含 attachments
    state = await agents.read_planner_state(user_id, conversation_id)
    messages = state.values.get("messages", [])
    if not isinstance(messages, list):
        return []

    return await project_messages(messages, files, user_id, conversation_id)


class ConversationTurnService:
    """提交新回合或恢复已有 Planner 回合。"""

    # 【直接解读】存仓库、Run 服务、Agent 和任务调度四个依赖
    def __init__(
        self,
        *,
        repository: ConversationPGRepo,
        runs: ConversationRunService,
        agents: AgentManager,
        tasks: ConversationTasks,
    ) -> None:
        """绑定 Conversation 持久化、后台 Run 和 Checkpoint 读取能力。"""
        # 被谁调：api/dependencies.py::_get_conversation_turn_service（每个 /stream、
        #   /resume 请求组装一次）
        # 参数：
        #   repository: ConversationPGRepo —— 请求级仓库，事务由本服务开（session.begin()）
        #   runs: ConversationRunService —— 进程级 Run 注册表
        #   agents: AgentManager —— resume 时判断是否还有待执行节点
        #   tasks: ConversationTasks —— 提交标题生成
        # 返回：
        #   None
        # 怎么做（四个赋值）：
        #   1. 全部关键字参数直接挂到 self._repository / _runs / _agents / _tasks，没有逻辑
        # 例：请求进来 → FastAPI 依赖注入建好 → 路由调 turns.start(...)
        self._repository = repository
        self._runs = runs
        self._agents = agents
        self._tasks = tasks

    async def start(
        self,
        user_id: int,
        conversation_id: UUID,
        message: chat_schema.UserMessageRequest,
    ) -> AsyncGenerator[chat_schema.ChatStreamEventPayload]:
        """【主动实现】更新 Conversation 状态、提交标题任务并启动 Planner Run。"""
        # 业务场景：用户发一条消息后的受理流程：改会话状态、定标题、起后台 Run，三件事顺序不能乱。
        # 被谁调：POST /chat/stream → api_stream_chat（用户每发一条消息一次）
        # 参数：
        #   user_id: int —— 来自 JWT（current_user.id）
        #   conversation_id: UUID —— 请求体里的会话 id
        #   message: chat_schema.UserMessageRequest —— 用户这条消息，parts 非空
        # 返回：
        #   AsyncGenerator[ChatStreamEventPayload] —— 直接透传 Run 的首订阅者事件流（cursor 从 0 开始）
        # 怎么做（8 步，说清状态在事务内外怎么流动）：
        #   1. 定义内部 prepare()：它由 _execute 在后台任务里调用，不在 HTTP 请求里执行
        #   2. prepare 里 async with self._repository.session.begin()：一个短事务，
        #      同时覆盖 get 与 update
        #   3. get(user_id, conversation_id)，None → raise ConversationNotFoundError（消息进 ready，
        #      start 抛给路由，HTTP 返回 404）
        #   4. user_text = 各 part.text 用换行拼起来再 strip：即时标题与模型输入都来自它
        #   5. generate_title = 正文非空 且（is_draft 或 title == "新对话"）：
        #      只有草稿或默认标题才值得让模型重新起名
        #   6. update(title=user_text[:64] if generate_title else None, is_draft=False)：草稿转正式、
        #      标题先用前 64 字顶上；事务出块即提交，列表页立刻能看到新标题，而不是等模型几十秒
        #   7. 事务退出之后才 tasks.generate_title(...)：模型生成要几十秒，不能占着事务和 PG 连接
        #   8. return await self._runs.start(user_id, conversation_id, message, prepare=prepare)：
        #      Run 注册成功、prepare 也通过，才把事件流交回去
        # 例：新建草稿会话发第一句“帮我看下上个月GMV” → 事务内 title 变成这 10 个字、is_draft=False、
        #   update_at 刷新；
        #   事务外起标题任务，模型返回后覆盖成“上月GMV查询”
        async def prepare() -> None:
            """在注册的 Run 中更新目录并调度标题。"""
            # 被谁调：ConversationRunService.start 把 start() 里的 prepare 交给 _execute，
            #   在后台任务里最先调用一次
            # 参数：
            #   无
            # 返回：
            #   None —— 成功即返回；抛 ConversationNotFoundError 表示会话不存在，
            #   异常经 run.ready 交给 HTTP 层
            # 怎么做（一个短事务，两句写）：
            #   1. async with self._repository.session.begin()：进入即开始事务，出块提交、抛异常回滚
            #   2. 事务内 get 读会话行：is_draft 与 title 决定要不要生成标题；None 直接抛
            #   3. 仍在事务内 update：title（即时标题）+ is_draft=False，与 get 同一次提交——
            #      列表页看到的标题和正式态同时生效
            #   4. 出事务后才 tasks.generate_title：模型写标题是另一个任务、另一个事务，
            #      失败也只影响标题
            # 例：会话 title="新对话"、is_draft=True → 事务内改成 user_text 前 64 字且转正式；
            #   出事务后起标题任务
            async with self._repository.session.begin():
                conversation = await self._repository.get(user_id, conversation_id)
                if conversation is None:
                    raise ConversationNotFoundError

                # 标题先用首条消息的前 64 字顶上（即时标题），后台再让模型覆盖：
                # 用户不想等模型返回才看到列表页有标题，也不想看到“新对话”
                user_text = "\n".join(part.text for part in message.parts).strip()
                generate_title = bool(user_text) and (
                    conversation.is_draft or conversation.title == "新对话"
                )
                await self._repository.update(
                    user_id,
                    conversation_id,
                    title=user_text[:64] if generate_title else None,
                    is_draft=False,
                )

            if generate_title:
                self._tasks.generate_title(user_id, conversation_id, user_text)

        return await self._runs.start(
            user_id,
            conversation_id,
            message,
            prepare=prepare,
        )

    async def resume(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> AsyncGenerator[chat_schema.ChatStreamEventPayload]:
        """【主动实现】验证 Conversation 和 Checkpoint 后恢复 Planner Run。"""
        # 业务场景：连接断了但回合没跑完，客户端带同一 conversation_id 回来续流。
        # 被谁调：POST /chat/{conversation_id}/resume → api_resume_chat（每次“继续”一次）
        # 参数：
        #   user_id: int / conversation_id: UUID —— 定位会话与 LangGraph 线程
        # 返回：
        #   AsyncGenerator[ChatStreamEventPayload] —— Run 的事件流；从缓存 0 开始重放，
        #   不会丢已生成的内容
        # 怎么做（两个检查分居事务内外，5 步）：
        #   1. 定义内部 prepare()：同样在 Run 的后台任务里执行
        #   2. 事务内只做 get：会话不存在或已标记删除 → ConversationNotFoundError；读完立刻退出事务
        #   3. 事务退出后才 await can_resume_planner(...)：它要建图、连 checkpointer 读状态，
        #      耗时可能远超一个事务，一直挂着会让 PG 连接被白白占住
        #   4. 没有待执行节点 → raise ConversationNotResumableError（这一轮其实已经跑完了）
        #   5. return await self._runs.start(user_id, conversation_id, None, prepare=prepare)：
        #      user_message=None 一路传到 run_agent_turn，astream 的 input 也是 None
        # 例：用户跑到一半关页面 → 回来点“继续” → 两项检查通过后，同一线程从待执行节点接着跑，
        #   已生成的事件从缓存重放
        async def prepare() -> None:
            """检查会话与图状态，并在进入模型前结束数据库事务。"""
            # 被谁调：ConversationRunService.start 把 resume() 里的 prepare 交给 _execute，
            #   在后台任务里最先调用一次
            # 参数：
            #   无
            # 返回：
            #   None —— 通过即返回；ConversationNotFoundError 表示会话不存在，
            #   ConversationNotResumableError 表示没有待执行节点
            # 怎么做（事务内只校验存在，事务外才读图）：
            #   1. 短事务里只调 get：确认会话存在且未被标记删除，读完立刻退出
            #   2. 出事务调 can_resume_planner：建图、连 checkpointer 读 StateSnapshot，可能很慢，
            #      不能占着事务
            #   3. 返回 False（next 为空）→ 抛 ConversationNotResumableError
            # 例：上一轮停在待审批节点 → next 非空，通过；已经跑完的线程 → next 为空，抛不可恢复
            async with self._repository.session.begin():
                if await self._repository.get(user_id, conversation_id) is None:
                    raise ConversationNotFoundError
            # 事务先结束再查图状态：读 checkpoint 要建/连一次图，时间可能远超一个事务，
            # 一直挂着事务会让 PG 连接被白白占住
            if not await self._agents.can_resume_planner(
                user_id,
                conversation_id,
            ):
                raise ConversationNotResumableError

        return await self._runs.start(user_id, conversation_id, None, prepare=prepare)


class AttachmentService:
    """校验会话归属并下载附件。"""

    # 【直接解读】存仓库与沙箱，没有逻辑
    def __init__(
        self,
        repository: ConversationPGRepo,
        sandbox: DockerSandboxManager,
    ) -> None:
        # 被谁调：api/dependencies.py::_get_attachment_service（每个附件下载请求组装一次）
        # 参数：
        #   repository: ConversationPGRepo —— 校验会话归属
        #   sandbox: DockerSandboxManager —— 真正从会话目录读文件
        # 返回：
        #   None
        # 怎么做（两个赋值）：
        #   1. self._repository = repository；self._sandbox = sandbox
        # 例：GET 附件 → 依赖注入建好 → download(user_id, conversation_id, f_path)
        self._repository = repository
        self._sandbox = sandbox

    # 【直接解读】先校验归属再下文件，找不到转 AttachmentNotFoundError
    async def download(self, user_id: int, conversation_id: UUID, f_path: str) -> bytes:
        # 被谁调：api/attachments.py::api_get_attachment（GET /get，用户每点一次下载一次）
        # 参数：
        #   user_id: int —— 归属校验依据
        #   conversation_id: UUID —— 定位会话沙箱目录
        #   f_path: str —— 前端拿到的会话相对路径（Attachment.f_path），不是绝对路径
        # 返回：
        #   bytes —— 文件内容；会话不存在抛 ConversationNotFoundError，
        #   文件不存在抛 AttachmentNotFoundError(detail=f_path)
        # 怎么做（先归属、后读文件）：
        #   1. repository.get(user_id, conversation_id)：None 就抛 ConversationNotFoundError——
        #      不是自己的会话一律 404，不泄露存在性
        #   2. await sandbox.download_file(...)：内部会归一化路径并校验可下载
        #   3. FileNotFoundError → raise AttachmentNotFoundError(detail=f_path) from None
        # 例：f_path="output/chart.png" → 返回二进制；路径不存在 → 404，detail 里带原路径
        conversation = await self._repository.get(user_id, conversation_id)
        if conversation is None:
            raise errors.ConversationNotFoundError
        try:
            content = await self._sandbox.download_file(
                user_id,
                conversation_id,
                f_path,
            )
        except FileNotFoundError:
            raise errors.AttachmentNotFoundError(detail=f_path) from None
        return content


class ConversationLifecycleService:
    """统一删除会话状态和沙箱文件。"""

    # 【直接解读】存仓库工厂、删除锁与三个依赖
    def __init__(
        self,
        repository_factory: Callable[
            [], AbstractAsyncContextManager[ConversationPGRepo]
        ],
        agents: AgentManager,
        sandbox: DockerSandboxManager,
        runs: ConversationRunService | None = None,
    ) -> None:
        """初始化会话资源与进程内删除协调。"""
        # 被谁调：runtime._create_resources（进程启动一次），实例进 WebResources.conversations
        # 参数：
        #   repository_factory: Callable[[], AbstractAsyncContextManager[ConversationPGRepo]] ——
        #   无参工厂，runtime 传 lambda: conversation_repository(assistant)
        #   agents: AgentManager —— 删 checkpoint（delete_conversation_state）
        #   sandbox: DockerSandboxManager —— 删会话目录（delete_conversation）
        #   runs: ConversationRunService | None —— 停后台 Run，测试或早期装配时可为 None
        # 返回：
        #   None
        # 怎么做（存依赖 + 建一把锁）：
        #   1. 四个依赖挂到 self；asyncio.Lock() 作为进程内删除锁（试运行期没有分布式锁，
        #      只保证单进程串行）
        #   2. 注意工厂是“每次用才开一个 with 块”：一次删除里会开多次——读状态一个事务、
        #      删行另一个事务
        # 例：装配后 self._deletion_lock 全局唯一，所有删除入口共用它
        self._repository_factory = repository_factory
        self._deletion_lock = asyncio.Lock()
        self._agents = agents
        self._sandbox = sandbox
        self._runs = runs

    async def request_conversation_deletion(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> bool:
        """【主动实现】先隐藏会话阻止新回合，再取消并等待当前执行退出。"""
        # 业务场景：用户点删除时先让会话从列表消失、挡住新回合，再停掉正在跑的执行。
        # 被谁调：POST /chat/delete → api_delete_conversations（一次请求里对每个 conversation_id 逐个调）
        # 参数：
        #   user_id: int / conversation_id: UUID —— 要删的会话与归属，必须都匹配
        # 返回：
        #   bool —— True 表示标记成功（含本来就标记过的）；
        #   False 表示会话不存在或不属于该用户（路由转 404）
        # 怎么做（只做“隐藏”，不删文件，6 步）：
        #   1. async with self._deletion_lock：同一进程内即时删除与周期补偿可能同时处理同一会话，
        #      两个都往下跑就会双重删沙箱目录（第二次必然报错）
        #   2. 开短事务 get(..., include_deleting=True)：必须能读到已标记删除的行，
        #      否则重复请求会误判成“不存在”
        #   3. 不存在 → return False（此时已退出 with 块）
        #   4. deletion_requested_at 为空才 update(deletion_requested_at=now)：
        #      之后普通 get/list 都看不到这个会话，update 的 WHERE 也会挡住新的写入，不会有新回合挤进来
        #   5. 事务退出后 runs.stop(...)：等后台 Run 真的退出（生成器 aclose 完成）
        #   6. 物理清理（checkpoint、沙箱目录、数据库行）不在这里做，
        #      由 tasks.delete_conversation 异步提交
        # 例：删除后立刻刷新列表 → 会话已消失；库里那行还在（deletion_requested_at 有值），
        #   沙箱文件也在，等下一轮清理
        async with self._deletion_lock:
            async with self._repository_factory() as repository:
                conversation = await repository.get(
                    user_id, conversation_id, include_deleting=True
                )

                if conversation is None:
                    return False
                if conversation.deletion_requested_at is None:
                    # 证明还没有标记删除时间
                    await repository.update(
                        user_id,
                        conversation_id,
                        deletion_requested_at=datetime.now(UTC)
                    )
            if self._runs is not None:
                await self._runs.stop(user_id, conversation_id)
            return True

    async def delete_conversation_resources(
        self,
        user_id: int,
        conversation_id: UUID,
        *,
        draft_expired_before: datetime | None = None,
    ) -> bool:
        """【主动实现】串行执行幂等资源清理，避免即时删除与周期补偿重复清理。"""
        # 业务场景：真正的资源清理，即时删除和周期补偿共用这一个函数，必须幂等、可重复调用。
        # 被谁调：三个入口：tasks.delete_conversation（用户主动删，即时）；
        #   cleanup_expired_drafts（过期草稿）；cleanup_pending_deletions（补偿）——
        #   所以必须能被重复调用
        # 参数：
        #   user_id: int / conversation_id: UUID —— 要清理的会话与归属
        #   draft_expired_before: datetime | None —— 非 None 表示这次是“草稿清理”，
        #   要复核草稿身份与最后活动时间；None 表示“正式删除”
        # 返回：
        #   bool —— True 表示本次真的清掉一个会话；False 表示跳过（不存在、不是草稿、
        #   排队期间被打开过、撞上正在跑的 Run）
        # 怎么做（三段：判条件 → 事务外删外部资源 → 事务内删行，7 步）：
        #   1. async with self._deletion_lock：两个入口同时处理同一会话时只让一个往下走
        #   2. 草稿清理前置：draft_expired_before 非空且 runs.is_running(...) → return False——
        #      Run 可能还在写文件，删掉目录会让它拿到一堆 FileNotFoundError，下一轮再来
        #   3. 事务1：get(include_deleting=True)；不存在 → return False
        #   4. 草稿复核：不是草稿、或 update_at 已晚于 cutoff → return False（排队期间用户打开过，
        #      不能删）
        #   5. deletion_requested_at 为空则补标记——先让它从列表消失，再动文件，
        #      顺序反了会出现“文件没了但列表还在”
        #   6. 事务1 退出，按序做三件不可回滚的事：runs.stop（等 Run 退出）
        #      → agents.delete_conversation_state（删 checkpoint）→ sandbox.delete_conversation（删会话目录）
        #   7. 事务2：repository.delete 删行，return True
        # 例：删到一半进程被 kill → 行上已有 deletion_requested_at，重启后 cleanup_pending_deletions
        #   取到它，从上一步接着做（第 5 步会因标记已存在而跳过），最终 checkpoint、目录、行都补齐
        async with self._deletion_lock:
            if (
                draft_expired_before is not None
                and self._runs is not None
                # 草稿清理撞上正在跑的 Run 就放弃这一轮：Run 可能还在写文件，
                # 删掉目录会让它拿到一堆 FileNotFoundError
                and self._runs.is_running(user_id, conversation_id)
            ):
                return False
            async with self._repository_factory() as repository:
                conversation = await repository.get(
                    user_id,
                    conversation_id,
                    include_deleting=True,
                )
                if conversation is None:
                    return False
                if draft_expired_before is not None and (
                    not conversation.is_draft
                    or conversation.update_at > draft_expired_before
                ):
                    return False
                if conversation.deletion_requested_at is None:
                    await repository.update(
                        user_id,
                        conversation_id,
                        deletion_requested_at=datetime.now(UTC),
                    )
            if self._runs is not None:
                await self._runs.stop(user_id, conversation_id)
            await self._agents.delete_conversation_state(user_id, conversation_id)
            await self._sandbox.delete_conversation(user_id, conversation_id)
            async with self._repository_factory() as repository:
                await repository.delete(user_id, conversation_id)
            return True

    # 【直接解读】算 cutoff、取一批、逐条删
    async def cleanup_expired_drafts(self) -> int:
        """执行一批过期草稿回收。"""
        # 被谁调：ConversationTasks._cleanup_loop（每 5 分钟一轮，排在待删除补偿之后）
        # 参数：
        #   无
        # 返回：
        #   int —— 本批真正清掉的条数（单批上限 100）
        # 怎么做（取一批、逐条清）：
        #   1. cutoff = datetime.now(UTC) - timedelta(minutes=1440)：草稿保留 24 小时，
        #      短于一天用户第二天回来就没了
        #   2. 一个短事务 list_expired_drafts(cutoff, limit=100)，取完立即退出——
        #      不要占着连接做几十次删除
        #   3. 逐条 delete_conversation_resources(..., draft_expired_before=cutoff)，成功才计数
        # 例：一批 100 条里 3 条在排队期间被用户打开（update_at 变新）→ 返回 97
        cutoff = datetime.now(UTC) - timedelta(minutes=_DRAFT_TTL_MINUTES)
        async with self._repository_factory() as repository:
            drafts = await repository.list_expired_drafts(
                cutoff,
                limit=_CLEANUP_BATCH_SIZE,
            )
        deleted = 0
        for draft in drafts:
            if await self.delete_conversation_resources(
                draft.user_id,
                draft.id,
                draft_expired_before=cutoff,
            ):
                deleted += 1
        return deleted

    # 【直接解读】取一批待清理行、逐条删
    async def cleanup_pending_deletions(self) -> int:
        """执行一批已标记删除的物理资源清理。"""
        # 被谁调：ConversationTasks._cleanup_loop（每 5 分钟一轮，且排在草稿清理之前）
        # 参数：
        #   无
        # 返回：
        #   int —— 本批真正清掉的条数（单批上限 100）
        # 怎么做（取一批、逐条清）：
        #   1. 一个短事务 list_pending_deletions(limit=100)，取完立即退出
        #   2. 逐条 delete_conversation_resources(...)：不带 draft_expired_before，表示正式删除，
        #      不做草稿复核
        #   3. 返回成功计数
        # 例：用户点了删除但进程正好重启 → 重启后第一轮就把这些“已标记未清理”的行补完
        async with self._repository_factory() as repository:
            conversations = await repository.list_pending_deletions(
                limit=_CLEANUP_BATCH_SIZE
            )
        deleted = 0
        for conversation in conversations:
            if await self.delete_conversation_resources(
                conversation.user_id,
                conversation.id,
            ):
                deleted += 1
        return deleted