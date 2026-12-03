# 文件：app/metadata/services/recall_handler.py
"""语义召回用例编排。"""

from dataclasses import dataclass

from elasticsearch import AsyncElasticsearch

from app.metadata.models.search import (
    SemanticResourceRecallRequest,
    SemanticResourceRecallResponse,
)
from app.metadata.providers import (
    build_semantic_resource_recall_service,
)
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.clients.postgres_client_manager import PostgresClientManager


@dataclass(frozen=True, slots=True)
class SemanticRecallHandler:
    """读取完整元数据目录并执行语义召回。"""

    # 只持有三个"客户端型"资源，不持有会话：会话由 providers 在读目录时临时开
    # 这样这个对象可以长期挂在 app.state 上，不会因为空闲而占着数据库连接
    meta: PostgresClientManager
    embedding: EmbeddingClient
    es: AsyncElasticsearch

    async def search(
        self, request: SemanticResourceRecallRequest
    ) -> SemanticResourceRecallResponse:
        """取得完整目录，再在读取会话之外执行外部检索。"""
        # 被谁调：HTTP 层的语义召回工具（11 篇 create_semantic_recall_tool 里的
        #         recall.search(request)），每次模型发起元数据检索调一次；本文件是
        #         04 篇链路的入口，往下是 providers → Service.recall
        # 参数：
        #   request: SemanticResourceRecallRequest —— 检索请求，来自工具层模型参数：
        #           terms（检索词）、resource_types（column/metric/value 子集）、
        #           limit_per_type（每类返回上限）
        # 返回：SemanticResourceRecallResponse —— status/metrics/columns/values/tables/
        #       failures/warnings/truncated，由 service.recall 原样给出，本方法不加工
        # 怎么做：
        # 1. build_semantic_resource_recall_service 读一遍目录、装配服务（读完即关会话）
        # 2. await service.recall(request) 把结果直接返回
        # 例：入参 terms=["商品类目","下单金额"]，limit_per_type=5
        #     → 返回 5 指标 + 75 字段 + 5 取值 + 2 张表，会话此时早已关闭
        # 每次检索都重建服务、重读一次目录：
        # 元数据是人工导入的、不是高频变化的，但比起缓存失效逻辑，三次小查询更便宜也更不会错
        service = await build_semantic_resource_recall_service(
            self.meta, self.es, self.embedding
        )
        return await service.recall(request)