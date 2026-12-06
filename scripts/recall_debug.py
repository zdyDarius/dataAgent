# 文件：scripts/recall_debug.py
"""手动跑一次 5 路语义召回，打印每一路命中与最终上下文。

用 IDE 直接运行本文件即可：参数写在文件末尾的 main(...) 调用里，改完点运行。
也可以在项目根目录用模块方式运行：python -m scripts.recall_debug

链路：本文件 → load_semantic_catalog（读 PG 目录）→ 三个 ES 仓储逐路检索
      → SemanticResourceRecallService.recall（RRF 融合 + 字段补全）→ 打印
"""

import sys
import time
from collections import Counter
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

# IDE 直接运行时 sys.path[0] 是 scripts/，这里补上项目根，下面才能 import app.*
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# 注意：下面的 app 导入必须在 sys.path 调整之后，否则 IDE 直接运行会找不到包
from loguru import logger

from app.metadata.models.catalog import ColumnInfo, MetricInfo, ValueInfo
from app.metadata.models.search import (
    SearchHit,
    SemanticColumnRecallResult,
    SemanticResourceRecallRequest,
    SemanticResourceRecallResponse,
    SemanticResourceType,
    SemanticValueRecallResult,
)
from app.metadata.providers import load_semantic_catalog
from app.metadata.repositories.column_index import ColumnESRepo
from app.metadata.repositories.metric_index import MetricESRepo
from app.metadata.repositories.value_index import ValueESRepo
from app.metadata.services.search import (
    _INDEX_SEARCH_LIMIT_MULTIPLIER,
    SemanticCatalog,
    SemanticResourceRecallService,
)
from app.shared.async_runtime import run_async
from app.shared.clients.elasticsearch_client import create_elasticsearch_client
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg
from app.shared.database.base import MetaBase

# 取值可能很长，打印时截断，避免一行占满屏幕
_VALUE_PREVIEW = 24


def _render_column(item: ColumnInfo | SemanticColumnRecallResult) -> str:
    """字段命中的展示名：表名.字段名。"""
    return f"{item.t_name}.{item.name}"


def _render_metric(item: MetricInfo) -> str:
    """指标命中的展示名：指标名。"""
    return item.name


def _render_value(item: ValueInfo | SemanticValueRecallResult) -> str:
    """取值命中的展示名：表名.字段名=取值。"""
    return f"{item.t_name}.{item.c_name}={item.value[:_VALUE_PREVIEW]}"


def _print_route(
    title: str,
    hits: Sequence[SearchHit[Any]],
    render: Callable[[Any], str],
    limit: int,
) -> None:
    """打印某一路的原始命中；同资源的多条文档会标注第几条，方便看融合前的重复。"""
    # 参数：title —— 路径名（如 "1/5 列 BM25"）；hits —— 该路 ES 返回的命中；
    #       render —— 把 item 转成展示名的函数（字段/指标/取值各不相同）；
    #       limit —— 该路请求的条数上限，用来说明"少于是候选不够，不是被截断"
    # 为何标重复：一个资源拆成名称/别名/描述多条文档，BM25 与 kNN 都会各返回一遍，
    #            融合前按 resource_key 去重取最高分——这里把重复显式打出来
    note = f"（请求 {limit} 条，候选不足）" if len(hits) < limit else ""
    print(f"  [{title}] {len(hits)} 条{note}")
    occurrences: Counter[str] = Counter()
    for rank, hit in enumerate(hits, start=1):
        label = render(hit.item)
        occurrences[label] += 1
        mark = (
            f"   ← 同资源第 {occurrences[label]} 条文档"
            if occurrences[label] > 1
            else ""
        )
        print(f"    {rank:2d}. {label:<46s} {hit.score:8.3f}{mark}")


async def _explain_routes(
    *,
    terms: list[str],
    embeddings: list[list[float]],
    catalog: SemanticCatalog,
    column_repo: ColumnESRepo,
    metric_repo: MetricESRepo,
    value_repo: ValueESRepo,
    index_limit: int,
) -> None:
    """按关键词逐路打印 5 路原始命中，对应 services/search.py 里 5×N 个检索任务。"""
    # 白名单：只允许召回目录里存在的字段/指标，和正式链路同一份过滤口径
    column_keys = frozenset(catalog.columns)
    metric_keys = frozenset(catalog.metrics)
    print(f"\n========== 5 路原始命中（每个词每路取 {index_limit} 条） ==========")
    for term, vector in zip(terms, embeddings, strict=True):
        print(f"\n--- term={term!r}")
        # 1/5、2/5：列（字段）全文 + 向量
        _print_route(
            "1/5 列 BM25",
            await column_repo.search_text_hits(
                term, catalog_keys=column_keys, limit=index_limit
            ),
            _render_column,
            index_limit,
        )
        _print_route(
            "2/5 列 kNN",
            await column_repo.search_vector_hits(
                vector, catalog_keys=column_keys, limit=index_limit
            ),
            _render_column,
            index_limit,
        )
        # 3/5、4/5：指标（口径）全文 + 向量
        _print_route(
            "3/5 指标 BM25",
            await metric_repo.search_text_hits(
                term, catalog_keys=metric_keys, limit=index_limit
            ),
            _render_metric,
            index_limit,
        )
        _print_route(
            "4/5 指标 kNN",
            await metric_repo.search_vector_hits(
                vector, catalog_keys=metric_keys, limit=index_limit
            ),
            _render_metric,
            index_limit,
        )
        # 5/5：取值索引只有 BM25，没有向量
        _print_route(
            "5/5 取值 BM25",
            await value_repo.search_hits(
                term, catalog_columns=column_keys, limit=index_limit
            ),
            _render_value,
            index_limit,
        )


def _print_response(response: SemanticResourceRecallResponse) -> None:
    """打印融合后的最终上下文：命中字段、补全字段、指标、取值、表。"""
    direct = [item for item in response.columns if item.rank_score is not None]
    print("\n========== 融合后的最终响应 ==========")
    print(
        f"status={response.status} truncated={response.truncated} terms={response.terms}"
    )
    print(
        f"字段 {len(response.columns)}（直接命中 {len(direct)}）"
        f" | 指标 {len(response.metrics)} | 取值 {len(response.values)}"
        f" | 表 {len(response.tables)}"
    )

    print("\n-- 字段")
    for item in response.columns:
        score = "补全" if item.rank_score is None else f"{item.rank_score:.4f}"
        reasons = "+".join(item.inclusion_reasons)
        print(f"  {_render_column(item):<46s} {score:>8s}  {reasons}")

    print("\n-- 指标")
    for item in response.metrics:
        columns = ",".join(ref["c_name"] for ref in item.relevant_columns)
        print(f"  {item.name:<16s} {item.rank_score:.4f}  依赖字段={columns}")

    print("\n-- 取值")
    for item in response.values:
        print(f"  {_render_value(item):<52s} {item.rank_score:.4f}")

    print("\n-- 表")
    print("  " + " ".join(table.name for table in response.tables))

    if response.failures:
        print("\n-- 失败通道")
        for failure in response.failures:
            print(f"  {failure.resource_type}/{failure.channel} term={failure.term}")
    if response.warnings:
        print("\n-- 告警")
        for warning in response.warnings:
            print(f"  {warning}")


async def run(
    *,
    terms: list[str],
    types: list[SemanticResourceType],
    limit: int,
    explain: bool,
) -> None:
    """装配资源 → 读目录 →（可选）逐路打印 → 正式召回 → 打印结果。"""
    # 参数：terms —— 检索词；types —— 要查的资源类型；limit —— 每类最终条数；
    #       explain —— 是否逐路打印 5 路原始命中
    # 资源三件套与正式链路一致：PG（读目录）、ES（检索）、Embedding（向量化）
    request = SemanticResourceRecallRequest(
        terms=terms, resource_types=types, limit_per_type=limit
    )
    meta = PostgresClientManager(cfg.meta_postgresql, MetaBase)
    es = create_elasticsearch_client(cfg.elasticsearch)
    embedding = EmbeddingClient(cfg.embedding)
    try:
        started = time.perf_counter()
        catalog = await load_semantic_catalog(meta)
        logger.info(
            "目录加载完成 tables={} columns={} metrics={} 耗时={:.2f}s",
            len(catalog.tables),
            len(catalog.columns),
            len(catalog.metrics),
            time.perf_counter() - started,
        )
        column_repo = ColumnESRepo(es)
        metric_repo = MetricESRepo(es)
        value_repo = ValueESRepo(es)

        if explain:
            # 索引层多召回几倍候选，和正式链路的扩召倍数保持一致，才看得到同样的候选池
            index_limit = limit * _INDEX_SEARCH_LIMIT_MULTIPLIER
            embeddings = await embedding.aembed_documents(request.terms)
            started = time.perf_counter()
            await _explain_routes(
                terms=request.terms,
                embeddings=embeddings,
                catalog=catalog,
                column_repo=column_repo,
                metric_repo=metric_repo,
                value_repo=value_repo,
                index_limit=index_limit,
            )
            logger.info("逐路打印完成 耗时={:.2f}s", time.perf_counter() - started)

        service = SemanticResourceRecallService(
            embedding_client=embedding,
            column_repo=column_repo,
            metric_repo=metric_repo,
            value_repo=value_repo,
            catalog=catalog,
        )
        started = time.perf_counter()
        response = await service.recall(request)
        logger.info(
            "召回完成 字段={} 指标={} 取值={} 表={} 耗时={:.2f}s",
            len(response.columns),
            len(response.metrics),
            len(response.values),
            len(response.tables),
            time.perf_counter() - started,
        )
        _print_response(response)
    finally:
        await embedding.close()
        await es.close()
        await meta.close()


def main(
    terms: list[str],
    types: list[SemanticResourceType],
    limit: int = 5,
    explain: bool = True,
) -> None:
    """IDE 入口：参数由文件末尾的调用传入，改完直接点运行。"""
    # 参数：terms —— 检索词，如 ["北京", "页面浏览量"]
    #       types —— 资源类型，column/metric/value 任意子集
    #       limit —— 每类最终返回条数，1-20
    #       explain —— True 先逐路打印 5 路原始命中，False 只看最终上下文
    run_async(run(terms=terms, types=types, limit=limit, explain=explain))


if __name__ == "__main__":
    # 改这里就行：检索词、资源类型、每类条数、是否逐路打印
    main(
        terms=["财年", "GMV"],
        types=["column", "metric", "value"],
        limit=5,
        explain=True,
    )
