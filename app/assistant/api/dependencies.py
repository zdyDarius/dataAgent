# 文件：app/assistant/api/dependencies.py
"""Assistant HTTP 接口的应用资源与请求级服务依赖。"""


from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends

from app.assistant.agents.manager import AgentManager
from app.assistant.repositories.conversation import ConversationPGRepo
from app.assistant.services.conversation import (
    AttachmentService,
    ConversationLifecycleService,
    ConversationTurnService,
)
from app.assistant.services.run import ConversationRunService
from app.assistant.services.tasks import ConversationTasks
from app.dependencies import WebResourcesDep
from app.sandbox import DockerSandboxManager


def _get_sandbox_manager(resources: WebResourcesDep) -> DockerSandboxManager:
    """【直接解读】获取应用级沙箱管理器。"""
    # 被谁调：FastAPI 依赖注入解析 SandboxManagerDep 时自动调用——
    #         每个声明该依赖的请求一次；chat.py 的 /ls/{id}（取消息）等用它
    # 参数：
    #   resources: WebResourcesDep —— 依赖注入链自动取到的 app.state.resources
    # 返回：
    #   DockerSandboxManager —— runtime 建好的容器池管理器（应用级单例）
    # 怎么做（一行转发）：直接返回 resources.sandbox，应用级资源不做任何新建
    #   数据流：app.state.resources.sandbox → 接口层 → 会话后端 / 附件下载
    # 例：/ls/{conversation_id} 里 SandboxManagerDep 注入的就是这个返回值
    return resources.sandbox


SandboxManagerDep = Annotated[DockerSandboxManager, Depends(_get_sandbox_manager)]


def _get_agent_manager(resources: WebResourcesDep) -> AgentManager:
    """【直接解读】获取应用级 Agent 管理器。"""
    # 被谁调：FastAPI 解析 AgentManagerDep 时自动调用——chat.py 取消息接口等
    #         每个声明该依赖的请求一次
    # 参数：
    #   resources: WebResourcesDep —— 注入链取到的 app.state.resources
    # 返回：
    #   AgentManager —— 共享模型与图构造管理器（应用级单例）
    # 怎么做（一行转发）：直接返回 resources.agents
    #   数据流：app.state.resources.agents → conversation_service.list_messages
    #   读 LangGraph 状态
    # 例：GET /ls/{id} 经它拿到 AgentManager 再读检查点里的消息
    return resources.agents


AgentManagerDep = Annotated[AgentManager, Depends(_get_agent_manager)]


def _get_conversation_run_service(resources: WebResourcesDep) -> ConversationRunService:
    """【直接解读】获取应用级 Conversation Run 管理器。"""
    # 被谁调：FastAPI 解析 ConversationRunServiceDep 时自动调用——run 状态 /
    #         订阅 / stop 三个接口每个请求一次
    # 参数：
    #   resources: WebResourcesDep —— 注入链取到的 app.state.resources
    # 返回：
    #   ConversationRunService —— 进程内 Run 注册表（应用级单例）
    # 怎么做（一行转发）：直接返回 resources.runs
    #   数据流：app.state.resources.runs → is_running / subscribe / stop
    # 例：GET /{id}/run 靠它回答"是否执行中"
    return resources.runs


ConversationRunServiceDep = Annotated[
    ConversationRunService,
    Depends(_get_conversation_run_service),
]


def _get_conversation_lifecycle_service(
    resources: WebResourcesDep,
) -> ConversationLifecycleService:
    """【直接解读】获取应用级会话生命周期服务。"""
    # 被谁调：FastAPI 解析 ConversationLifecycleServiceDep 时自动调用——
    #         删除会话接口每个请求一次
    # 参数：
    #   resources: WebResourcesDep —— 注入链取到的 app.state.resources
    # 返回：
    #   ConversationLifecycleService —— 删除受理等生命周期用例（应用级单例）
    # 怎么做（一行转发）：直接返回 resources.conversations
    #   数据流：app.state.resources.conversations → request_conversation_deletion
    # 例：POST /delete 经它受理删除标记
    return resources.conversations


ConversationLifecycleServiceDep = Annotated[
    ConversationLifecycleService,
    Depends(_get_conversation_lifecycle_service),
]


def _get_conversation_tasks(resources: WebResourcesDep) -> ConversationTasks:
    """【直接解读】获取当前应用的会话后台任务服务。"""
    # 被谁调：FastAPI 解析 ConversationTasksDep 时自动调用——创建 / 删除会话接口
    #         每个请求一次
    # 参数：
    #   resources: WebResourcesDep —— 注入链取到的 app.state.resources
    # 返回：
    #   ConversationTasks —— 后台标题生成 / 删除补偿任务的提交入口（应用级单例）
    # 怎么做（一行转发）：直接返回 resources.tasks
    #   数据流：app.state.resources.tasks → tasks.generate_title / delete_conversation
    # 例：POST /create 经它把标题生成丢给后台
    return resources.tasks


ConversationTasksDep = Annotated[ConversationTasks, Depends(_get_conversation_tasks)]


# 应用级资源用普通函数依赖（直接取 resources.xxx），请求级资源用 async 生成器：
# 生成器退出时自动关会话，接口不需要关心什么时候关
async def _get_conversation_pg_repo(
    resources: WebResourcesDep,
) -> AsyncIterator[ConversationPGRepo]:
    """【直接解读】创建会话目录数据访问。"""
    # 被谁调：FastAPI 解析 ConversationPGRepoDep 时自动调用——声明它的每个请求
    #         一次；请求结束时生成器恢复，session 自动关闭
    # 参数：
    #   resources: WebResourcesDep —— 注入链取到的 app.state.resources
    # 返回：
    #   AsyncIterator[ConversationPGRepo] —— 生成器，yield 出包装好 session 的
    #   会话目录仓库；请求结束 session 关闭（连接归还池）
    # 怎么做（请求级资源模板）：resources.assistant.session() 开一个会话作用域，
    #   把 session 包进 ConversationPGRepo yield 出去——应用级资源用普通函数、
    #   请求级资源用 async 生成器的分界就在这里
    #   数据流：resources.assistant（连接池）→ session → ConversationPGRepo
    #   → 接口层；请求结束 → session 关闭
    # 例：/create 与 /ls 共用这套依赖，各自拿到独立的 session，互不串连接
    async with resources.assistant.session() as session:
        yield ConversationPGRepo(session)


ConversationPGRepoDep = Annotated[
    ConversationPGRepo,
    Depends(_get_conversation_pg_repo),
]


def _get_conversation_turn_service(
    repository: ConversationPGRepoDep,
    runs: ConversationRunServiceDep,
    agents: AgentManagerDep,
    tasks: ConversationTasksDep,
) -> ConversationTurnService:
    """【直接解读】组装请求级会话回合用例。"""
    # 被谁调：FastAPI 解析 ConversationTurnServiceDep 时自动调用——
    #         /stream 与 /resume 两个启动回合接口每个请求一次
    # 参数（四个全部来自上面的依赖，注入链自动解析）：
    #   repository: ConversationPGRepoDep —— 会话目录仓库（请求级，带 session）
    #   runs: ConversationRunServiceDep —— Run 注册表（应用级）
    #   agents: AgentManagerDep —— Agent 管理器（应用级）
    #   tasks: ConversationTasksDep —— 后台任务服务（应用级）
    # 返回：
    #   ConversationTurnService —— 回合用例：start / resume 各建一条后台 Run
    #   并返回事件流
    # 怎么做（四个依赖原样注入构造函数）：不做任何加工；
    #   service 里 start / resume 的逻辑在 03_12 的 services 层
    #   数据流：repo + runs + agents + tasks → ConversationTurnService
    #   → /stream 的 turns.start(user_id, conversation_id, message)
    # 例：POST /stream 注入一次，接口内只调 turns.start 拿事件流
    return ConversationTurnService(
        repository=repository, runs=runs, agents=agents, tasks=tasks
    )


ConversationTurnServiceDep = Annotated[
    ConversationTurnService, Depends(_get_conversation_turn_service)
]


def _get_attachment_service(
    repository: ConversationPGRepoDep,
    sandbox: SandboxManagerDep,
) -> AttachmentService:
    """【直接解读】绑定当前请求的附件服务资源。"""
    # 被谁调：FastAPI 解析 AttachmentServiceDep 时自动调用——attachments.py 的
    #         /get 下载接口每个请求一次
    # 参数（两个依赖由注入链自动解析）：
    #   repository: ConversationPGRepoDep —— 会话目录仓库（请求级，带 session）
    #   sandbox: SandboxManagerDep —— 沙箱管理器（应用级），下载要读会话工作区
    # 返回：
    #   AttachmentService —— 附件下载用例：download(user_id, conversation_id, f_path)
    #   校验归属后从容器卷读文件
    # 怎么做（两个依赖原样注入构造函数）：不做任何加工；
    #   下载逻辑在 03_12 的 services 层
    #   数据流：repo（查归属）+ sandbox（读工作区）→ AttachmentService
    #   → GET /get 的 service.download(...)
    # 例：/get 里 AttachmentServiceDep 注入的就是这个返回值
    return AttachmentService(repository, sandbox)


AttachmentServiceDep = Annotated[AttachmentService, Depends(_get_attachment_service)]