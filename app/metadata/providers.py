# 文件：app/metadata/providers.py
"""元数据应用服务组装。"""

from elasticsearch import AsyncElasticsearch

from app.metadata.repositories.column_index import ColumnESRepo
from app.metadata.repositories.metric_index import MetricESRepo
from app.metadata.repositories.postgres import MetaPGRepo
from app.metadata.repositories.source_doris import SourceDorisRepo
from app.metadata.repositories.value_index import ValueESRepo
from app.metadata.services.index import MetaIndexService
from app.metadata.services.search import SemanticCatalog, SemanticResourceRecallService
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.clients.postgres_client_manager import PostgresClientManager


def build_meta_index_service(
    meta_repo: MetaPGRepo,
    source_repo: SourceDorisRepo,
    es_client: AsyncElasticsearch,
    embedding_client: EmbeddingClient,
) -> MetaIndexService:
    """创建元数据索引同步服务。"""
    # 被谁调：app/metadata/runtime.py 的 metadata_import_service（导入脚本的资源上下文）
    #         在建完 PG 会话、Doris 连接、ES、嵌入客户端后调一次；每次脚本运行一次
    # 参数：
    #   meta_repo: MetaPGRepo —— 元数据库读写仓储，来自 runtime 里 MetaPGRepo(session)，
    #               包着刚开好的 PG 会话
    #   source_repo: SourceDorisRepo —— 业务库（Doris）读取仓储，来自
    #               SourceDorisRepo(connection)，包着 Doris 连接
    #   es_client: AsyncElasticsearch —— ES 异步客户端，来自 runtime 的 AsyncExitStack
    #   embedding_client: EmbeddingClient —— 向量模型客户端，来自 cfg.embedding
    # 返回：MetaIndexService —— import_full / import_incremental_values 都靠它干活；
    #       本函数只做装配，不含导入逻辑
    # 怎么做：三个 ES 仓储各 new 一个、传同一个 es_client，其余依赖原样塞进服务
    # 例：一次装配 6 个依赖，其中 3 个仓储只差一个索引名（data-agents-column /
    #     data-agents-metric / data-agents-value），底下的连接池是同一个
    # 三个 ES 仓储共用一个客户端：它们只是索引名不同，连接池没必要复制三份
    return MetaIndexService(
        meta_repo=meta_repo,
        source_repo=source_repo,
        column_repo=ColumnESRepo(client=es_client),
        metric_repo=MetricESRepo(client=es_client),
        embedding_client=embedding_client,
        value_repo=ValueESRepo(client=es_client),
    )


async def load_semantic_catalog(
    postgres: PostgresClientManager,
) -> SemanticCatalog:
    """读一次完整目录，摊成按名字检索的内存索引结构。"""
    # 被谁调：下面的 build_semantic_resource_recall_service（每次召回调一次），
    #         以及 scripts/recall_debug.py（调试时要先拿到目录才能逐路打 ES）
    # 参数：postgres: PostgresClientManager —— 元数据库客户端管理器，来自 WebResources.meta
    # 返回：SemanticCatalog —— tables 按表名、columns 按 (表,字段)、metrics 按指标名
    # 怎么做：开短会话读三张表 → async with 退出即归还连接 → 内存里摊成三个 dict
    # 例：45 张表 + 958 个字段 + 114 个指标 = 1117 行 → 三个 dict 共 1117 个 key
    async with postgres.session() as session:
        repo = MetaPGRepo(session)
        tables = await repo.list_table_infos()
        columns = await repo.list_column_infos()
        metrics = await repo.list_metric_infos()
    # 三个字典是检索用的索引结构：表按名查、字段按 (表, 字段) 查、指标按名查
    return SemanticCatalog(
        tables={item.name: item for item in tables},
        columns={(item.t_name, item.name): item for item in columns},
        metrics={item.name: item for item in metrics},
    )


async def build_semantic_resource_recall_service(
    postgres: PostgresClientManager,
    es_client: AsyncElasticsearch,
    embedding_client: EmbeddingClient,
) -> SemanticResourceRecallService:
    """先读取完整目录并关闭会话，再构建不依赖数据库事务的检索服务。"""
    # 被谁调：recall_handler.py 的 SemanticRecallHandler.search——每次语义检索请求
    #         调一次（服务不缓存、目录每次重读）；链路：HTTP 工具 → Handler.search → 这里
    # 参数：
    #   postgres: PostgresClientManager —— 元数据库客户端管理器，来自
    #           WebResources.meta（app/runtime.py 装配），用它的 .session() 开短会话
    #   es_client: AsyncElasticsearch —— ES 客户端，来自 WebResources.es，三个仓储共用
    #   embedding_client: EmbeddingClient —— 向量模型客户端，来自 WebResources.embedding
    # 返回：SemanticResourceRecallService —— recall() 用的检索服务；
    #       返回时会话已关闭，服务只依赖 ES 和嵌入客户端，不占 PG 连接
    # 怎么做：
    # 1. 开一次会话，把三张表全读出来（表、字段、指标）
    # 2. async with 退出 → 连接立刻归还，不等检索
    # 3. 在内存里把三个 list 摊成三个 dict（表按名、字段按 (表,字段)、指标按名），
    #    这三个 dict 就是 SemanticCatalog，是 recall 阶段的白名单和补全数据源
    # 4. new 召回服务，三个 ES 仓储共用同一个客户端
    # 例：45 张表 + 958 个字段 + 114 个指标 = 1117 行记录，
    #     → SemanticCatalog(tables 45 个 key, columns 958 个 key, metrics 114 个 key)
    # 目录一次性全读进内存：检索阶段要做白名单校验、补外键和主键，反复回库比一次读完慢得多
    # 关键：session 在 return 之前就退出了，async with 结束即归还连接；
    # 后面的 recall() 只碰 ES 和嵌入服务，不会占着 PG 连接等网络 IO
    catalog = await load_semantic_catalog(postgres)
    return SemanticResourceRecallService(
        embedding_client=embedding_client,
        column_repo=ColumnESRepo(es_client),
        metric_repo=MetricESRepo(es_client),
        value_repo=ValueESRepo(es_client),
        catalog=catalog,
    )
