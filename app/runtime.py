# 文件：app/runtime.py
"""Web 进程资源所有权与启动装配；每次 lifespan 创建独立实例。"""

from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass

from elasticsearch import AsyncElasticsearch
from fastapi import FastAPI
from loguru import logger

from app.metadata.services.recall_handler import SemanticRecallHandler
from app.shared.clients.elasticsearch_client import create_elasticsearch_client
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg
from app.shared.database.base import AuthBase, MetaBase


@dataclass(frozen=True, slots=True)
class WebResources:
    """仅供启动入口和 HTTP 依赖组装使用，不传入业务服务。"""
    # 被谁调：_create_resources 构造后挂到 app.state.resources；
    #         HTTP 依赖层（app/dependencies.py）从那里按字段取用，业务服务不直接收它
    # 字段：
    #   auth: PostgresClientManager —— 身份库客户端，init_tables 建业务自己的表
    #   meta: PostgresClientManager —— 元数据库客户端，providers 读目录、召回处理器用
    #   embedding: EmbeddingClient —— 向量模型客户端
    #   es: AsyncElasticsearch —— ES 客户端，元数据三类索引的检索入口
    #   recall: SemanticRecallHandler —— 语义召回处理器，只持有 meta/embedding/es 三个引用
    # 字段只是声明，值在 _create_resources 里 WebResources(...) 传入
    auth: PostgresClientManager
    # 03_04 新增四项：元数据库、嵌入模型客户端、ES 客户端、语义召回处理器
    meta: PostgresClientManager
    embedding: EmbeddingClient
    es: AsyncElasticsearch
    recall: SemanticRecallHandler


def _create_resources(stack: AsyncExitStack) -> WebResources:
    """构造资源后立即注册清理，联网初始化由 lifespan 执行。"""
    # 被谁调：lifespan 启动分支里调一次（每次应用 lifespan 创建独立实例，
    #         不与其他应用实例共享资源）；往下游它 new 出的 SemanticRecallHandler
    #         被 recall_handler.search → providers 用
    # 参数：
    #   stack: AsyncExitStack —— lifespan 开的退出栈，关闭回调登记在它上面，
    #           栈退出时按登记逆序执行
    # 返回：WebResources —— 五个字段的资源包，lifespan 拿去 init_tables 并挂到 app.state
    # 怎么做：
    # 1. 逐个 new 四个外部资源（两个 PG、一个嵌入、一个 ES）
    # 2. 每 new 完立刻 push_async_callback(close)，退出时逆序关闭
    # 3. 最后 new 召回处理器（它只持有前三个，没有自己的连接）
    # 4. 打包成 WebResources 返回
    # 例：退出时的关闭顺序是 es → embedding → meta → auth（后登记的先进栈）
    #     顺序反过来（auth 先关）也不会错，但逆序能让"依赖别人的先关"
    auth = PostgresClientManager(cfg.auth_postgresql, AuthBase)
    # 把关闭动作登记到栈上，退出时按登记逆序执行，不用手写嵌套 finally
    stack.push_async_callback(auth.close)
    # 元数据库用的是另一个 Base：它有一套自己的目录表，和身份库的表互不相干
    meta = PostgresClientManager(cfg.meta_postgresql, MetaBase)
    stack.push_async_callback(meta.close)
    embedding = EmbeddingClient(cfg.embedding)
    stack.push_async_callback(embedding.close)
    # ES 客户端不需要 await 建连，构造即用；关闭才需要 await
    # es = AsyncElasticsearch(
    #     hosts=[f"http://{cfg.elasticsearch.host}:{cfg.elasticsearch.port}"]
    # )
    es = create_elasticsearch_client(cfg.elasticsearch)
    stack.push_async_callback(es.close)
    # 召回处理器只持有三个客户端，没有自己的连接，因此不需要额外的关闭回调
    recall = SemanticRecallHandler(meta, embedding, es)
    return WebResources(auth=auth, meta=meta, embedding=embedding, es=es, recall=recall)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """启动时创建资源，失败及退出时逆序清理，避免应用实例之间共享连接。"""
    # 被谁调：FastAPI(lifespan=lifespan) 注册（见 13 篇 main.py 的 _create_app），
    #         uvicorn 启动时进一次、退出/崩溃时出一次，每个应用实例各一次；
    #         往下游它调 _create_resources，资源包被 HTTP 依赖层消费
    # 参数：
    #   app: FastAPI —— FastAPI 传入的应用实例，本方法往它的 state 上挂 resources
    # 返回：asynccontextmanager 包装的异步生成器；yield 前是启动逻辑，
    #       yield 后（finally）是退出清理
    # 怎么做：
    # 1. 开 AsyncExitStack，建资源并登记关闭回调
    # 2. 两套库各跑一次 init_tables（建表，已存在则跳过）
    # 3. 挂到 app.state.resources，HTTP 依赖从这里取
    # 4. yield 交出自控制权；finally 里摘掉，防止实例间复用
    # 例：启动日志两行 —— "开始初始化应用资源" → "应用资源初始化完成"
    #     init_tables 幂等，第二次启动不会报"table already exists"
    async with AsyncExitStack() as stack:
        resources = _create_resources(stack)
        logger.info("开始初始化应用资源")
        # 按模型定义建表，表已存在则跳过
        await resources.auth.init_tables()
        await resources.meta.init_tables()
        logger.info("应用资源初始化完成")
        # 挂到 app.state，供 app/dependencies.py 取出
        app.state.resources = resources
        try:
            yield
        finally:
            # 退出时摘掉，避免应用实例之间复用旧对象
            del app.state.resources