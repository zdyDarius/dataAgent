"""元数据（上）自检：YAML 契约 → Doris 读取 → PG 目录落库。

在项目根目录执行：uv run python -m app.metadata.check_metadata_source
"""

from pathlib import Path

import yaml
from sqlalchemy import text

from app.metadata.config import MetaConfig
from app.metadata.models.catalog import (
    COLUMN_EXAMPLE_LIMIT,
    ColumnInfo,
    MetricInfo,
    TableInfo,
    serialize_column_examples,
)
from app.metadata.repositories.postgres import MetaPGRepo
from app.metadata.repositories.source_doris import SourceDorisRepo
from app.shared.async_runtime import run_async
from app.shared.clients.doris_client_manager import DorisClientManager
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg
from app.shared.database.base import MetaBase


async def _build_catalog(
    config: MetaConfig,
    source: SourceDorisRepo,
) -> tuple[list[TableInfo], list[ColumnInfo], list[MetricInfo]]:
    """按配置读 Doris 结构和样例，构造三类目录实体。"""
    tables: list[TableInfo] = []
    columns: list[ColumnInfo] = []
    for table_config in config.tables:
        if not await source.table_exists(table_config.name):
            raise SystemExit(f"源表不存在: {table_config.name}")
        types = await source.get_column_types(table_config.name)
        samples = await source.get_table_columns_sample_values(
            table_config.name,
            [column.name for column in table_config.columns],
            COLUMN_EXAMPLE_LIMIT,
        )
        tables.append(
            TableInfo(
                name=table_config.name,
                role=table_config.role,
                primary_key_columns=await source.get_primary_key_columns(
                    table_config.name
                ),
                description=table_config.description,
                value_index_cursor_column=table_config.value_index_cursor_column,
            )
        )
        for column_config in table_config.columns:
            columns.append(
                ColumnInfo(
                    t_name=table_config.name,
                    name=column_config.name,
                    type=types.get(column_config.name, "unknown"),
                    description=column_config.description,
                    examples=serialize_column_examples(
                        samples.get(column_config.name, [])
                    ),
                    alias=list(column_config.alias),
                    index_values=column_config.index_values,
                    reference_t_name=column_config.reference_t_name,
                    reference_c_name=column_config.reference_c_name,
                )
            )
    metrics = [
        MetricInfo(
            name=metric.name,
            description=metric.description,
            alias=list(metric.alias),
            relevant_columns=[
                {"t_name": reference.t_name, "c_name": reference.c_name}
                for reference in metric.relevant_columns
            ],
        )
        for metric in config.metrics
    ]
    return tables, columns, metrics


async def main() -> None:
    config = MetaConfig.model_validate(
        yaml.safe_load(Path("conf/meta_config.yaml").read_text(encoding="utf-8"))
    )
    print(f"YAML 校验通过：tables={len(config.tables)} metrics={len(config.metrics)}")

    meta = PostgresClientManager(cfg.meta_postgresql, MetaBase)
    doris = DorisClientManager(cfg.doris)
    try:
        await meta.init_tables()
        async with doris.engine.connect() as connection:
            source = SourceDorisRepo(connection)
            print("Doris 侧：")
            print(f"  dim_date 存在: {await source.table_exists('dim_date')}")
            print(f"  dim_date 主键: {await source.get_primary_key_columns('dim_date')}")
            types = await source.get_column_types("dim_date")
            print(f"  dim_date 字段数: {len(types)}")
            print(f"  前三个字段: {list(types.items())[:3]}")
            samples = await source.get_table_columns_sample_values(
                "dim_date", ["date_key", "calendar_year"], 5
            )
            print(f"  dim_date 样例: {samples}")
            tables, columns, metrics = await _build_catalog(config, source)

        async with meta.session() as session:
            repo = MetaPGRepo(session)
            async with session.begin():
                await repo.replace_catalog(tables, columns, metrics)
            print("PG 侧：目录已写入 meta 库")
            table_infos = await repo.list_table_infos()
            column_infos = await repo.list_column_infos()
            metric_infos = await repo.list_metric_infos()
            print(
                f"  table_info={len(table_infos)} "
                f"column_info={len(column_infos)} "
                f"metric_info={len(metric_infos)}"
            )
            one = await repo.get_table_info("dim_date")
            print(f"  dim_date 角色={one.role} 主键={one.primary_key_columns}")
            column = await repo.get_column_info("dim_date", "date_key")
            print(f"  dim_date.date_key 类型={column.type} 样例={column.examples[:3]}")
            metric = metric_infos[0]
            print(f"  指标示例: {metric.name} 字段={metric.relevant_columns[:2]}")
            rows = await session.scalar(text("select count(*) from column_metric"))
            print(f"  column_metric 行数={rows}")
    finally:
        await doris.close()
        await meta.close()


if __name__ == "__main__":
    run_async(main())
