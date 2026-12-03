"""元数据（下）自检：一次召回打通全文、向量、取值三条通道。

前置：已执行 `uv run python -m scripts.import_metadata --full`，三个索引里有全量数据。
在项目根目录执行：uv run python -m app.metadata.check_metadata_recall
"""

from collections import Counter

from elasticsearch import AsyncElasticsearch

from app.metadata.models.search import (
    SemanticResourceRecallRequest,
    SemanticResourceRecallResponse,
)
from app.metadata.services.recall_handler import SemanticRecallHandler
from app.shared.async_runtime import run_async
from app.shared.clients.elasticsearch_client import create_elasticsearch_client
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg
from app.shared.database.base import MetaBase

# 取值可能很长，打印时截断，避免一行占满屏幕
_VALUE_PREVIEW = 24


def show(title: str, response: SemanticResourceRecallResponse) -> None:
    """按资源类型打印一次召回结果。"""
    print(f"\n=== {title} ===")
    print(f"status={response.status} truncated={response.truncated}")

    print(f"指标（{len(response.metrics)} 个）：")
    for item in response.metrics:
        print(f"  {item.name} {item.rank_score:.4f}")

    print(f"取值（{len(response.values)} 条）：")
    for item in response.values:
        value = item.value[:_VALUE_PREVIEW]
        print(f"  {item.t_name}.{item.c_name}={value} {item.rank_score:.4f}")

    direct = [item for item in response.columns if item.rank_score is not None]
    print(f"字段（{len(response.columns)} 个，其中直接命中 {len(direct)} 个）：")
    for item in direct:
        reasons = "+".join(item.inclusion_reasons)
        print(f"  {item.t_name}.{item.name} {item.rank_score:.4f} 原因={reasons}")
    # 其余字段是补出来的上下文，按引入原因计数就够了
    reasons_counter: Counter[str] = Counter()
    for item in response.columns:
        if item.rank_score is not None:
            continue
        reasons_counter.update(item.inclusion_reasons)
    summary = " ".join(f"{name}={count}" for name, count in sorted(reasons_counter.items()))
    print(f"  补充字段按原因统计：{summary}")

    roles_counter = Counter(table.role for table in response.tables)
    tables = " ".join(f"{name}({count})" for name, count in sorted(roles_counter.items()))
    print(f"表（{len(response.tables)} 张：{tables}）：")
    print(f"  {' '.join(table.name for table in response.tables)}")

    if response.failures:
        print("失败通道：")
        for failure in response.failures:
            print(f"  {failure.resource_type}/{failure.channel} term={failure.term}")
    if response.warnings:
        print("告警：")
        for warning in response.warnings:
            print(f"  {warning}")


async def main() -> None:
    meta = PostgresClientManager(cfg.meta_postgresql, MetaBase)
    embedding = EmbeddingClient(cfg.embedding)
    # es = AsyncElasticsearch(
    #     hosts=[f"http://{cfg.elasticsearch.host}:{cfg.elasticsearch.port}"]
    # )
    es = create_elasticsearch_client(cfg.elasticsearch)
    try:
        handler = SemanticRecallHandler(meta, embedding, es)

        # 一次请求打三条通道：字段、指标、取值
        response = await handler.search(
            SemanticResourceRecallRequest(
                terms=["商品类目", "下单金额"],
                resource_types=["column", "metric", "value"],
                limit_per_type=5,
            )
        )
        show("三类资源同时召回：商品类目 + 下单金额", response)

        # 只检指标：resource_types 收窄后不应该出现字段和取值
        response = await handler.search(
            SemanticResourceRecallRequest(
                terms=["GMV"],
                resource_types=["metric"],
                limit_per_type=3,
            )
        )
        show("只检指标：GMV", response)
    finally:
        await embedding.close()
        await es.close()
        await meta.close()


if __name__ == "__main__":
    run_async(main())
