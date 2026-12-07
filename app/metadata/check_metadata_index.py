"""元数据（中）自检：字段/指标向量索引 + 取值索引 + 两种检索。

只索引 2 张表的字段与全部指标，用于验证写入与检索链路；全量导入在 03_04 的脚本里。
在项目根目录执行：uv run python -m app.metadata.check_metadata_index
"""

from app.metadata.models.catalog import column_resource_key
from app.metadata.repositories.column_index import ColumnESRepo
from app.metadata.repositories.metric_index import MetricESRepo
from app.metadata.repositories.postgres import MetaPGRepo
from app.metadata.repositories.source_doris import SourceDorisRepo
from app.metadata.repositories.value_index import ValueESRepo
from app.metadata.services.index import MetaIndexService
from app.shared.async_runtime import run_async
from app.shared.clients.doris_client_manager import DorisClientManager
from app.shared.clients.elasticsearch_client import create_elasticsearch_client
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg
from app.shared.database.base import MetaBase

TABLES = ("dim_date", "dim_category_info_zip")
VALUE_COLUMNS = (("dim_date", "day_name_cn"), ("dim_category_info_zip", "category_name"))


async def main() -> None:
    es = create_elasticsearch_client(cfg.elasticsearch)
    embedding = EmbeddingClient(cfg.embedding)
    meta = PostgresClientManager(cfg.meta_postgresql, MetaBase)
    doris = DorisClientManager(cfg.doris)
    try:
        column_repo = ColumnESRepo(es)
        metric_repo = MetricESRepo(es)
        value_repo = ValueESRepo(es)

        # 第一步：读目录 + 重建索引 + 写字段/指标文档（不需要事务）
        async with meta.session() as session:
            meta_repo = MetaPGRepo(session)
            columns = [
                item
                for item in await meta_repo.list_column_infos()
                if item.t_name in TABLES
            ]
            metrics = await meta_repo.list_metric_infos()
            print(f"待索引：columns={len(columns)} metrics={len(metrics)}")

            async with doris.engine.connect() as connection:
                service = MetaIndexService(
                    meta_repo,
                    SourceDorisRepo(connection),
                    column_repo,
                    metric_repo,
                    embedding,
                    value_repo,
                )
                for repo in (column_repo, metric_repo, value_repo):
                    await repo.reset_index()
                await service._build_column_indexes(columns)
                await service._build_metric_indexes(metrics)

        # 第二步：取值同步自己开事务（服务内部 session.begin()），所以换一个新会话
        async with meta.session() as session:
            async with doris.engine.connect() as connection:
                service = MetaIndexService(
                    MetaPGRepo(session),
                    SourceDorisRepo(connection),
                    column_repo,
                    metric_repo,
                    embedding,
                    value_repo,
                )
                await service._sync_column_values(list(VALUE_COLUMNS), mode="full")

        for index_name in ("data-agents-column", "data-agents-metric", "data-agents-value"):
            count = await es.count(index=index_name)
            print(f"  {index_name}: {count.body['count']} 条")

        # 一个字段会拆成多条文档（名称/描述/别名），检索结果按资源去重后打印
        print("全文检索「日期」：")
        hits = await column_repo.search_text_hits("日期", catalog_keys=None, limit=6)
        seen = set()
        for hit in hits:
            key = (hit.item.t_name, hit.item.name)
            if key in seen:
                continue
            seen.add(key)
            print(f"  {hit.item.t_name}.{hit.item.name} score={hit.score:.2f}")

        print("向量检索「商品类目」：")
        vector = (await embedding.aembed_documents(["商品类目"]))[0]
        hits = await column_repo.search_vector_hits(
            vector, catalog_keys=None, score_threshold=0.5, limit=6
        )
        seen = set()
        for hit in hits:
            key = (hit.item.t_name, hit.item.name)
            if key in seen:
                continue
            seen.add(key)
            print(f"  {hit.item.t_name}.{hit.item.name} score={hit.score:.2f}")

        print("指标全文检索「GMV」：")
        hits = await metric_repo.search_text_hits("GMV", catalog_keys=None, limit=4)
        seen = set()
        for hit in hits:
            if hit.item.name in seen:
                continue
            seen.add(hit.item.name)
            print(f"  {hit.item.name} score={hit.score:.2f}")

        print("取值检索「手机」：")
        hits = await value_repo.search_hits("手机", catalog_columns=None, limit=3)
        for hit in hits:
            print(
                f"  {hit.item.t_name}.{hit.item.c_name}={hit.item.value} "
                f"score={hit.score:.2f}"
            )

        print("白名单过滤（只允许 dim_date.date_key）：")
        allowed = frozenset({("dim_date", "date_key")})
        hits = await column_repo.search_text_hits("日期", catalog_keys=allowed, limit=5)
        seen = set()
        for hit in hits:
            key = (hit.item.t_name, hit.item.name)
            if key in seen:
                continue
            seen.add(key)
            print(
                f"  {hit.item.t_name}.{hit.item.name} "
                f"key={column_resource_key(hit.item.t_name, hit.item.name)}"
            )
    finally:
        await embedding.close()
        await es.close()
        await doris.close()
        await meta.close()


if __name__ == "__main__":
    run_async(main())
