# 文件：app/assistant/agents/manager.py
"""管理应用共享模型和工具，并装配每次 Run 使用的 Agent 图。"""

from contextlib import AsyncExitStack
from pathlib import PurePosixPath
from uuid import UUID

from deepagents import (
    GeneralPurposeSubagentProfile,
    HarnessProfile,
    create_deep_agent,
    register_harness_profile,
)
from deepagents.middleware.subagents import CompiledSubAgent
from langchain_core.language_models import BaseChatModel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import StateSnapshot

from app.assistant.agents.context import build_planner_config, get_thread_id
from app.assistant.agents.filesystem import (
    agent_skills_mount_path,
    build_agent_filesystem,
)
from app.assistant.agents.middleware.message_context import MessageContextMiddleware
from app.assistant.agents.middleware.task_activity import TaskActivityMiddleware
from app.assistant.agents.model_factory import create_configured_model
from app.assistant.agents.resources import ASSISTANT_RESOURCES_DIR, SYSTEM_PROMPTS
from app.assistant.agents.tools.execute_sql import create_execute_sql_tool
from app.assistant.agents.tools.semantic_recall import create_semantic_recall_tool
from app.assistant.agents.tools.shell import create_shell_tool
from app.metadata.services.recall_handler import SemanticRecallHandler
from app.query.services.execution_handler import QueryExecutionHandler
from app.sandbox.backend import DockerSandboxBackend
from app.sandbox.manager import DockerSandboxManager
from app.sandbox.paths import SandboxReadonlyMount
from app.shared.config import app_config
from app.shared.contracts.analysis import AGENT_TYPES, AgentType


class AgentManager:
    """管理共享模型、每次 Run 的图构造和会话图状态。

    生命周期分两段：init() 建好全部模型客户端并一直持有（模型客户端建一次要
    几百毫秒，每轮对话重建不可接受）；图则每次 Run 重建，因为后端、技能挂载、
    工具闭包都绑在具体的 user + conversation 上
    """

    def __init__(
        self,
        checkpointer: AsyncPostgresSaver,
        sandbox: DockerSandboxManager,
        recall: SemanticRecallHandler,
        query: QueryExecutionHandler,
    ) -> None:
        # 被谁调：runtime._create_resources 建应用资源时调用一次，整进程仅此一回；
        #         依赖全部来自 WebResources 的同类资源
        # 参数：
        #   checkpointer: AsyncPostgresSaver —— LangGraph 检查点存储，池在 runtime 里已开好
        #   sandbox: DockerSandboxManager —— 容器池管理器，负责建 / 还会话后端
        #   recall: SemanticRecallHandler —— 语义召回服务，传给召回工具工厂
        #   query: QueryExecutionHandler —— 只读 SQL 执行服务，传给 SQL 工具工厂
        # 返回：None —— 把四个依赖存进实例字段，并解析模型名映射
        # 怎么做（名字解析 → 存字段）：
        #   1. _models 先给空 dict、_model_contexts 给空 AsyncExitStack——真正的
        #      客户端等 init() 建（网络初始化不放构造函数）
        #   2. 读 cfg.agent.specialists[角色].model："default" 就换成
        #      cfg.lm_config.use（跟 Planner 同款），得到 角色→模型名 映射
        #   3. _model_names = {default 名, *映射值} 去重——四个角色可能共用两种模型
        #   数据流：cfg 解析模型名 → _model_names / _specialist_model_names
        #   → init() 按名单建客户端 → _build_planner / _build_specialists 按名取客户端
        # 例：四个角色都配 "default" → _model_names 只有 1 个元素，只建 1 份客户端
        self._checkpointer = checkpointer
        self._sandbox = sandbox
        self._models: dict[str, BaseChatModel] = {}
        self._model_contexts = AsyncExitStack()
        # 三个 Specialist 的模型可以由配置指定，也可以写 default 跟随 Planner。
        # 这里先把名字解析出来存成映射，_model_names 是去重后的全集——
        # 四个角色可能只用两种模型，没必要建四份客户端
        default_model_name = app_config.cfg.lm_config.use
        names: dict[AgentType, str] = {
            kind: (
                default_model_name
                if app_config.cfg.agent.specialists[kind].model == "default"
                else app_config.cfg.agent.specialists[kind].model
            )
            for kind in AGENT_TYPES
        }
        self._model_names = {default_model_name, *names.values()}
        self._planner_model_name = default_model_name
        self._specialist_model_names = names
        self._recall = recall
        self._query = query

    async def init(self) -> None:
        """初始化共享执行资源，失败时释放已创建的客户端。

    先用一个局部 AsyncExitStack 把所有模型建出来，全部成功才 pop_all 交给
    self 持有；中途任何一个失败，with 块退出时会把已建的都关掉
    """
        # 被谁调：runtime.lifespan 启动序列里调用（sandbox.init 之后），进程内一次；
        #         失败会随 AsyncExitStack 一起让启动失败退出
        # 参数：无 —— 名单来自 __init__ 解析好的 self._model_names
        # 返回：None —— 建好的客户端写进 self._models，上下文栈写进 self._model_contexts
        # 怎么做（局部栈缓冲 → 成功才移交）：
        #   1. 开局部 AsyncExitStack，逐个 enter_async_context(create_configured_model(名))，
        #      得到 名→模型客户端 映射
        #   2. 逐个模型注册 harness profile：关掉 deepagents 自带的 general-purpose
        #      子 Agent（它不区分角色，等于绕过任务分工的后门）
        #   3. 全部成功才 pop_all 把栈移交给 self 持有；中途任何一步抛错，with 退出
        #      时局部栈把已建客户端全关掉，self 保持空状态
        #   数据流：self._model_names → create_configured_model 逐个建
        #   → self._models → _build_planner / _build_specialists 按 name 取
        # 例：四个角色都用同一个模型 → _model_names 只有 1 个元素，只建 1 个客户端
        async with AsyncExitStack() as stack:
            models = {
                name: await stack.enter_async_context(create_configured_model(name))
                for name in self._model_names
            }
            for model in models.values():
                # 关掉 deepagents 自带的 general-purpose 子 Agent：
                # 它会继承 Planner 的工具集并且不区分角色，等于给模型开了一个
                # “绕过任务分工”的后门。四个角色已经覆盖全部场景
                model_params = dict(model._get_ls_params())  # pyright: ignore[reportPrivateUsage]
                register_harness_profile(
                    f"{model_params['ls_provider']}:{model_params['ls_model_name']}",
                    HarnessProfile(
                        general_purpose_subagent=GeneralPurposeSubagentProfile(
                            enabled=False
                        ),
                    ),
                )
            self._models = models
            self._model_contexts = stack.pop_all()

    async def create_planner(
        self, user_id: int, conversation_id: UUID
    ) -> CompiledStateGraph:
        """准备会话执行资源并编译图。

    执行路径走 get_backend（会建卷、建容器、分配会话 UID），
    只读路径走 graph_backend（不碰容器）。两条路径下面分开实现
    """
        # 被谁调：ConversationTurnService.start 启动后台 Run 前调用——
        #         每次新回合一次，是全项目最重的方法之一
        # 参数：
        #   user_id: int —— 用户 ID，来自登录态并一路透传
        #   conversation_id: UUID —— 会话 ID，来自请求路径
        # 返回：
        #   CompiledStateGraph —— 编译好的 Planner 图，供 astream / aget_state 使用
        # 怎么做（两步，执行路径）：
        #   1. self._sandbox.get_backend(user_id, conversation_id)：建卷、建容器、
        #      分配会话 UID，拿到可执行的 DockerSandboxBackend
        #   2. 把 backend 交给 _build_planner 编译图（图构造逻辑都在那里）
        #   数据流：sandbox.get_backend 产出 backend → _build_planner 消费
        #   → create_deep_agent 编译 → 返回给 Run 服务执行
        # 例：同一会话第二次 Run 会再调一次 get_backend——容器由池复用，不重复建
        backend = await self._sandbox.get_backend(user_id, conversation_id)
        return self._build_planner(user_id, conversation_id, backend)

    async def read_planner_state(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> StateSnapshot:
        """编译 Planner 并读取检查点状态。"""
        # 被谁调：can_resume_planner 每次都经它取状态；HTTP 层（03_13 的
        #         resume / run 状态接口）经 can_resume_planner 间接使用
        # 参数：
        #   user_id: int —— 用户 ID；conversation_id: UUID —— 会话 ID，均来自请求
        # 返回：
        #   StateSnapshot —— LangGraph 检查点快照；.next 是待执行节点元组，
        #   .values 是图状态（含 messages）
        # 怎么做（两步）：
        #   1. _build_planner(user_id, conversation_id) 不传 backend——走只读的
        #      graph_backend，编译图但不建容器
        #   2. graph.aget_state(build_planner_config(...)) 按 thread_id 读快照
        #   为什么每次现编一张新图，不缓存 Planner：
        #     编译产物是纯结构（节点+边+通道），不含任何状态，组装是毫秒级
        #     操作；真正贵的东西已各自复用——模型客户端 init() 建一次进程持有，
        #     容器由 get_backend 池化。历史状态也从来不在图对象里，而在 PG：
        #     Run 执行时 checkpointer 按 thread_id 把每步快照写进 checkpoint 表。
        #     缓存图既救不了"进程重启后读档"（缓存随进程消失，checkpoint 在
        #     PG 里持久），还会引入陈旧风险（装配输入变了，拿到旧图）。
        #   为什么新图能读到历史：
        #     同 user + 同 conversation → get_thread_id 拼出同一个 thread_id
        #     → aget_state 定位 PG 里同一条 checkpoint 链。新图只需 state
        #     schema 与存档时一致（同一份代码编译必然一致）即可反序列化——
        #     图是程序，checkpoint 是存档，重启示动新程序读旧存档。
        #   为什么不建容器（backend=None → graph_backend）：
        #     本方法只调 aget_state，只碰 checkpointer（PG），图永远不会被
        #     执行，backend 纯粹是编译时的占位零件；若走 get_backend，每次
        #     刷新页面/resume 判断都要付一次建容器的代价。
        #   数据流：_build_planner 产出图 → aget_state 查 checkpointer → 快照返回上层
        # 例：会话从没跑过 → 返回空快照，next 为空元组
        graph = self._build_planner(user_id, conversation_id)
        return await graph.aget_state(build_planner_config(user_id, conversation_id))

    async def can_resume_planner(self, user_id: int, conversation_id: UUID) -> bool:
        """通过图状态判断 Planner 是否还有待执行节点。

    next 非空 = 上次停在某个待执行节点上（比如工具调用到一半进程重启）。
    这是“断线重连能接上”的判据，比在 Redis 里另存一个标志可靠
    """
        # 被谁调：HTTP 层 resume 接口前置判断（每条 resume 请求一次）；
        #         run 状态接口也可能用，决定前端显示"可恢复"还是"新建回合"
        # 参数：
        #   user_id: int —— 用户 ID；conversation_id: UUID —— 会话 ID，均来自请求
        # 返回：
        #   bool —— True=检查点里还有待执行节点，可以 resume；False=没有可恢复的 Run
        # 怎么做（一行委托）：await read_planner_state(...) 拿快照，取 .next 转 bool；
        #         自己不碰 checkpointer，读状态的细节全在 read_planner_state
        #   数据流：checkpointer 快照 .next → bool → HTTP 层决定能否 resume
        # 例：工具调用到一半进程重启 → next 非空 → True，断线重连能接上
        return bool((await self.read_planner_state(user_id, conversation_id)).next)

    async def delete_conversation_state(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> None:
        """由生命周期服务等待 Run 退出后清理会话 Checkpoint。"""
        # 被谁调：ConversationLifecycleService 删除会话的收尾阶段调用（确认 Run 已
        #         退出后才调）——每删一个会话一次
        # 参数：
        #   user_id: int —— 用户 ID；conversation_id: UUID —— 会话 ID，来自删除请求
        # 返回：None —— 检查点线程被删除，旧消息状态不可再恢复
        # 怎么做（两步转发）：
        #   1. get_thread_id(user_id, conversation_id) 反查出 LangGraph 线程键
        #   2. self._checkpointer.adelete_thread(thread_id) 删整条 checkpoint 线
        #   数据流：user_id + conversation_id → get_thread_id → checkpointer 删除
        #   （顺序依赖 context.get_thread_id 的拼接规则，两边必须一致）
        # 例：删除会话 conv-9 → 线程 "user_7:conversation_conv-9" 的所有 checkpoint 消失
        thread_id = get_thread_id(user_id, conversation_id)
        await self._checkpointer.adelete_thread(thread_id)

    async def close(self) -> None:
        """释放共享模型客户端。"""
        # 被谁调：runtime._create_resources 注册的 close 回调——进程退出或
        #         lifespan 结束时由 AsyncExitStack 调用一次
        # 参数：无
        # 返回：None —— self._models 清空、_model_contexts 里的 httpx 客户端全部关闭
        # 怎么做（两步清理）：先 clear 名字到客户端的映射（防止误用已关的客户端），
        #         再 aclose AsyncExitStack——栈里是 create_configured_model 的
        #         with 上下文，关闭动作最终落在异步 httpx 客户端上
        #   数据流：_model_contexts → create_configured_model 的退出逻辑 → httpx 关闭
        # 例：不调它进程也能退（uvicorn 会 reap），但连接会以告警方式泄漏
        self._models.clear()
        await self._model_contexts.aclose()

    def _build_planner(
        self,
        user_id: int,
        conversation_id: UUID,
        backend: DockerSandboxBackend | None = None,
    ) -> CompiledStateGraph:
        """编译 Planner 与 task 子 Agent，供状态读取或执行使用。

    backend 传 None 时用 graph_backend（只读，不碰容器），
    这样读状态和判断能不能恢复都不产生副作用
    """
        # 被谁调：create_planner（传执行 backend）和 read_planner_state（不传）每次都
        #         经它编译图；can_resume_planner 间接使用——一次 Run / 一次状态读取各一次
        # 参数：
        #   user_id: int —— 用户 ID；conversation_id: UUID —— 会话 ID，均来自请求
        #   backend: DockerSandboxBackend | None —— 执行路径由 create_planner 传入；
        #   None = 只读场景，现场用 graph_backend 现编
        # 返回：
        #   CompiledStateGraph —— 编译好的 Planner 图；checkpointer 已挂上，
        #   可 astream 执行也可 aget_state 读快照
        # 怎么做（装配五件套）：
        #   1. backend 为 None 时 self._sandbox.graph_backend(...) 现编只读后端
        #   2. build_agent_filesystem(backend, tools=["read_file"])：Planner 只给读文件
        #   3. create_deep_agent 组装：planner 提示词 + Planner 模型客户端
        #      （self._models[_planner_model_name]）+ shell 工具 + _build_specialists
        #      产出的三个子 Agent
        #   4. 中间件按序挂 filesystem、TaskActivityMiddleware、MessageContextMiddleware
        #   5. backend=filesystem.backend、checkpointer=self._checkpointer
        #   数据流：sandbox → build_agent_filesystem → create_deep_agent；
        #   self._models（init 产出）按名取模型；_build_specialists（见下）产出子图
        # 例：读状态时 backend=None → 不建卷、不分配 UID，只有执行路径才 get_backend
        if backend is None:
            backend = self._sandbox.graph_backend(user_id, conversation_id)
        # Planner 只给 read_file：它负责拆任务和汇总，不该直接写文件。
        # 写文件是 Explorer / Analyst 的活，权限收窄能避免产出没人负责的文件
        filesystem = build_agent_filesystem(backend, tools=["read_file"])
        return create_deep_agent(
            name="planner",
            system_prompt=SYSTEM_PROMPTS["planner"],
            model=self._models[self._planner_model_name],
            tools=[create_shell_tool(backend)],
            subagents=self._build_specialists(backend),
            middleware=[
                filesystem,
                TaskActivityMiddleware(),
                MessageContextMiddleware(),
            ],
            backend=filesystem.backend,
            checkpointer=self._checkpointer,
        )

    def _build_specialists(
        self, backend: DockerSandboxBackend
    ) -> list[CompiledSubAgent]:
        """构造无 Checkpoint 的专业图，共用当前会话工作区。

    三个 Specialist 都 checkpointer=False：它们的中间状态不需要断点恢复，
    真正要恢复的是 Planner。省掉 checkpoint 也省掉了写库开销
    """
        # 被谁调：_build_planner 组装 create_deep_agent(subagents=...) 时调用一次；
        #         每次 Run 编译 Planner 图都会连带编译这三个子图
        # 参数：
        #   backend: DockerSandboxBackend —— 当前会话的沙箱后端，来自
        #   _build_planner；三个角色共用同一工作区
        # 返回：
        #   list[CompiledSubAgent] —— 三项，每项 name + description + runnable；
        #   description 是 Planner 选人（task 工具的 subagent_type）的依据
        # 怎么做（每角色一份 filesystem → 各自组装）：
        #   1. agent_skills_mount_path("analyst") 得到 /skills/analyst/
        #   2. explorer / reviewer 各建一份 build_agent_filesystem(backend)；
        #      analyst 额外传 skill_mount（源目录=ASSISTANT_RESOURCES_DIR/analyst/skills）
        #   3. 三个角色逐个 create_deep_agent：各自提示词 + 各自模型客户端
        #      （self._models[_specialist_model_names[角色]]）+ 各自工具集：
        #      explorer=召回+execute_sql+shell，analyst=shell+skills，reviewer=shell；
        #      全部 checkpointer=False
        #   4. CompiledSubAgent 包一层 name / description 返回
        #   数据流：backend → 三份 filesystem → 三个子图 → Planner 的 subagents 参数
        # 例：Planner 调 task(subagent_type="explorer") 时，靠 description 判断该不该选它
        # 只有 Analyst 挂技能目录：分析方法和可视化规范是它的专业知识，
        # Explorer / Reviewer 不需要，挂上去只会占上下文
        analyst_skills = agent_skills_mount_path("analyst")
        explorer_filesystem = build_agent_filesystem(backend)
        analyst_filesystem = build_agent_filesystem(
            backend,
            skill_mount=SandboxReadonlyMount(
                source=ASSISTANT_RESOURCES_DIR / "analyst" / "skills",
                target=PurePosixPath(analyst_skills),
            ),
        )
        reviewer_filesystem = build_agent_filesystem(backend)
        return [
            CompiledSubAgent(
                name="explorer",
                description="检索元数据、执行 SQL，取得可信数据并返回文件路径。",
                runnable=create_deep_agent(
                    name="explorer",
                    system_prompt=SYSTEM_PROMPTS["explorer"],
                    model=self._models[self._specialist_model_names["explorer"]],
                    tools=[
                        create_semantic_recall_tool(self._recall),
                        create_execute_sql_tool(self._query),
                        create_shell_tool(backend),
                    ],
                    middleware=[explorer_filesystem, MessageContextMiddleware()],
                    backend=explorer_filesystem.backend,
                    checkpointer=False,
                ),
            ),
            CompiledSubAgent(
                name="analyst",
                description="基于数据文件进行分析、计算和可视化。",
                runnable=create_deep_agent(
                    name="analyst",
                    system_prompt=SYSTEM_PROMPTS["analyst"],
                    model=self._models[self._specialist_model_names["analyst"]],
                    tools=[create_shell_tool(backend)],
                    middleware=[analyst_filesystem, MessageContextMiddleware()],
                    backend=analyst_filesystem.backend,
                    skills=[analyst_skills],
                    checkpointer=False,
                ),
            ),
            CompiledSubAgent(
                name="reviewer",
                description="检查分析口径、计算过程与交付物。",
                runnable=create_deep_agent(
                    name="reviewer",
                    system_prompt=SYSTEM_PROMPTS["reviewer"],
                    model=self._models[self._specialist_model_names["reviewer"]],
                    tools=[create_shell_tool(backend)],
                    middleware=[reviewer_filesystem, MessageContextMiddleware()],
                    backend=reviewer_filesystem.backend,
                    checkpointer=False,
                ),
            ),
        ]