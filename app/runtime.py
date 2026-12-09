# 文件：app/runtime.py
"""Web 进程资源所有权与启动装配；每次 lifespan 创建独立实例。"""

from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass

from elasticsearch import AsyncElasticsearch
from fastapi import FastAPI
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from loguru import logger
from psycopg import AsyncConnection
from psycopg.conninfo import make_conninfo
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool

from app.assistant.agents.manager import AgentManager
from app.assistant.repositories.conversation import conversation_repository
from app.assistant.services.conversation import ConversationLifecycleService
from app.assistant.services.run import ConversationRunService
from app.assistant.services.tasks import ConversationTasks
from app.metadata.services.recall_handler import SemanticRecallHandler
from app.query.services.execution_handler import QueryExecutionHandler
from app.sandbox import DockerSandboxManager
from app.shared.clients.doris_client_manager import (
    DorisQueryClientRegistry,
)
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg
from app.shared.database.base import AssistantBase, AuthBase, MetaBase


@dataclass(frozen=True, slots=True)
class WebResources:
    """14 项进程级资源；只给启动入口与 HTTP 依赖用，不传进业务服务。"""

    auth: PostgresClientManager
    meta: PostgresClientManager
    assistant: PostgresClientManager
    query_clients: DorisQueryClientRegistry
    embedding: EmbeddingClient
    es: AsyncElasticsearch
    checkpoint_pool: AsyncConnectionPool[AsyncConnection[DictRow]]
    checkpointer: AsyncPostgresSaver
    sandbox: DockerSandboxManager
    agents: AgentManager
    runs: ConversationRunService
    conversations: ConversationLifecycleService
    recall: SemanticRecallHandler
    tasks: ConversationTasks


def _create_resources(stack: AsyncExitStack) -> WebResources:
    """建 14 项资源，每建一个当场登记关闭，最后打包返回。

    参数：stack 是 lifespan 开的 AsyncExitStack，每建一个资源 push 一个 close
    返回：WebResources，14 项资源打包（11 项有 close，见 6.1 表）
    步骤：
      1. auth / meta / assistant 三个 PG 管理器，各 push close
      2. Doris 注册表 → embedding → ES，各 push close
      3. checkpoint_pool（open=False）→ 包成 checkpointer
      4. sandbox → recall → agents → runs → conversations → tasks，各 push close
      5. 打包成 WebResources 返回
    """
    auth = PostgresClientManager(cfg.auth_postgresql, AuthBase)
    # 建一个登记一个：栈退出时后进先出，中途失败也不漏连接
    stack.push_async_callback(auth.close)
    meta = PostgresClientManager(cfg.meta_postgresql, MetaBase)
    stack.push_async_callback(meta.close)
    assistant = PostgresClientManager(cfg.langgraph_postgresql, AssistantBase)
    stack.push_async_callback(assistant.close)
    query_clients = DorisQueryClientRegistry(cfg.doris)
    stack.push_async_callback(query_clients.close)
    embedding = EmbeddingClient(cfg.embedding)
    stack.push_async_callback(embedding.close)
    es = AsyncElasticsearch(
        hosts=[f"http://{cfg.elasticsearch.host}:{cfg.elasticsearch.port}"]
    )
    stack.push_async_callback(es.close)

    db = cfg.langgraph_postgresql
    conninfo = make_conninfo(
        host=db.host,
        port=db.port,
        user=db.user,
        password=db.password.get_secret_value(),
        dbname=db.database,
    )
    checkpoint_pool = AsyncConnectionPool[AsyncConnection[DictRow]](
        conninfo=conninfo,        # 连 LangGraph 库，checkpoint 表在这个库
        min_size=1,               # 开池先建 1 条，空闲时也只留这 1 条
        max_size=20,              # 上限 20 条，到顶后借连接排队不再新建
        open=False,               # 构造时不联网，开池留给 lifespan
        # autocommit + prepare_threshold=0 是 checkpointer 的硬要求：它自己管事务，
        # 又在同一条连接上反复执行同名语句，服务端预处理会缓存错类型
        kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
    )
    stack.push_async_callback(checkpoint_pool.close)
    # checkpointer 不单独关：它复用这个池，池关了它就没了
    checkpointer = AsyncPostgresSaver(checkpoint_pool)

    sandbox = DockerSandboxManager()
    stack.push_async_callback(sandbox.close)
    # recall 只借用 meta / embedding / es，自己不持有连接，不登记
    recall = SemanticRecallHandler(meta, embedding, es)
    agents = AgentManager(
        checkpointer,
        sandbox,
        recall,
        QueryExecutionHandler(sandbox, auth, query_clients),
    )
    stack.push_async_callback(agents.close)
    runs = ConversationRunService(agents, sandbox)
    stack.push_async_callback(runs.close)
    # 传 lambda 工厂而非仓库实例：每次删除各开短事务，长活实例不能攥 session
    conversations = ConversationLifecycleService(
        lambda: conversation_repository(assistant),
        agents,
        sandbox,
        runs,
    )
    tasks = ConversationTasks(assistant, conversations)
    stack.push_async_callback(tasks.close)

    return WebResources(
        auth=auth,
        meta=meta,
        assistant=assistant,
        query_clients=query_clients,
        embedding=embedding,
        es=es,
        checkpoint_pool=checkpoint_pool,
        checkpointer=checkpointer,
        sandbox=sandbox,
        agents=agents,
        runs=runs,
        conversations=conversations,
        recall=recall,
        tasks=tasks,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    """启动按依赖顺序初始化，退出逆序清理；每个应用实例一份资源。

    参数：app 是 main.py 传进来的 FastAPI 实例，资源挂到 app.state.resources
    返回：异步上下文管理器；yield 前是启动段，yield 期间服务请求，
          finally（含启动失败）走栈的逆序关闭
    步骤：
      1. 开 AsyncExitStack，_create_resources 建资源并登记关闭
      2. checkpoint_pool.open(wait=True)：checkpointer.setup 要用已开的池
      3. checkpointer.setup() → sandbox.init() → agents.init()
      4. 三个 PG 库 init_tables()
      5. tasks.start() 最后：它一启动就同时访问库和沙箱
      6. 挂 app.state → yield → finally 先删引用，退回栈时逆序关闭
    """
    async with AsyncExitStack() as stack:
        resources = _create_resources(stack)
        logger.info("开始初始化应用资源")
        # wait=True：真建好最小连接数才返回，下一行 setup 立刻要用
        await resources.checkpoint_pool.open(wait=True)
        await resources.checkpointer.setup()
        # 沙箱先起：agents.init 要读它的挂载配置、挂它的工具
        await resources.sandbox.init()
        await resources.agents.init()
        for postgres in (resources.auth, resources.meta, resources.assistant):
            await postgres.init_tables()
        logger.info("应用资源初始化完成")
        # tasks 最后：start 立刻扫待删除会话，同时打库和沙箱
        resources.tasks.start()
        app.state.resources = resources
        try:
            yield
        finally:
            # 删引用而不是置 None：退出后进来的请求立刻 AttributeError
            del app.state.resources