# 文件：app/metadata/services/index.py
"""元数据全量导入、索引构建与字段取值增量同步。"""

import json
import unicodedata
import uuid
from collections.abc import AsyncIterator
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import yaml
from loguru import logger
from pydantic import ValidationError as PydanticValidationError
from yaml import YAMLError

from app.metadata import errors as meta_error
from app.metadata.config import MetaConfig
from app.metadata.models.catalog import (
    COLUMN_EXAMPLE_LIMIT,
    ColumnInfo,
    ColumnKey,
    MetricInfo,
    TableInfo,
    ValueInfo,
    column_key_reference,
    column_resource_key,
    serialize_column_examples,
)
from app.metadata.models.search import (
    SemanticIndexDocument,
    SemanticTextType,
    ValueIndexSyncMode,
)
from app.metadata.repositories.column_index import ColumnESRepo
from app.metadata.repositories.metric_index import MetricESRepo
from app.metadata.repositories.postgres import MetaPGRepo
from app.metadata.repositories.source_doris import SourceDorisRepo
from app.metadata.repositories.value_index import ValueESRepo
from app.shared.clients.embedding_client_manager import EmbeddingClient


def parse_metadata_yaml(content: bytes) -> MetaConfig:
    """作用：把上传的 YAML 字节流转成校验通过的 MetaConfig，所有失败转成业务异常。"""
    # 实现步骤：空内容拦截 → 解码解析 → 结构校验 → 跨条目校验 → 三类异常转业务异常

    # 空文件直接拒绝，不给后续环节留坑
    if not content:
        raise meta_error.InvalidMetadataError(detail="元数据 YAML 文件不能为空")

    try:
        # 字节流按 UTF-8 解码成字符串，再交给 yaml 反序列化成普通 dict/list
        raw_config = yaml.safe_load(content.decode("utf-8"))
        # pydantic 校验结构：字段类型、必填项、嵌套模型
        config = MetaConfig.model_validate(raw_config)
        # pydantic 管不到的跨条目关系（重名、引用）单独校验
        _validate_metadata_config(config)
        return config
    # 解码失败：文件不是 UTF-8 编码
    except UnicodeDecodeError as exc:
        raise meta_error.InvalidMetadataError(
            detail="元数据 YAML 文件必须使用 UTF-8 编码",
        ) from exc
    # YAML 语法错误：缩进、冒号等格式问题
    except YAMLError as exc:
        raise meta_error.InvalidMetadataError(
            detail=f"元数据 YAML 格式解析失败: {exc}",
        ) from exc
    # 结构不符合 MetaConfig 定义：压缩 pydantic 错误明细，带给调用方定位
    except PydanticValidationError as exc:
        raise meta_error.InvalidMetadataError(
            detail="元数据 YAML 结构不符合规范要求"
        ) from exc


def _validate_metadata_config(config: MetaConfig) -> None:
    """作用：校验 pydantic 管不到的跨条目关系：重名与引用存在性。"""
    # 实现步骤：表名/指标名查重 → 表内字段查重 → 建键集合 → 校验字段引用与指标引用

    # pydantic 只管单条结构，跨条目的引用关系必须在这里查：重名、引用不存在的字段
    table_names = [item.name for item in config.tables]
    metric_names = [item.name for item in config.metrics]
    # set 去重后长度变短，说明存在重复表名
    if len(set(table_names)) != len(table_names):
        raise meta_error.InvalidMetadataError(detail="元数据 YAML 存在重复表名")
    # 同理查重复指标名
    if len(set(metric_names)) != len(metric_names):
        raise meta_error.InvalidMetadataError(detail="元数据 YAML 存在重复指标名")
    # 收集全部 (表名, 字段名) 键，作为后面引用检查的"存在性"依据
    keys = {
        (table.name, column.name) for table in config.tables for column in table.columns
    }
    for table in config.tables:
        # 表内字段名也要查重：同表重名字段会让检索无法定位
        if len({column.name for column in table.columns}) != len(table.columns):
            raise meta_error.InvalidMetadataError(detail=f"存在重复字段: {table.name}")
        for column in table.columns:
            # 配了外键引用（reference）的字段：引用目标必须真实存在于键集合
            if column.reference_t_name is not None:
                reference = (column.reference_t_name, column.reference_c_name)
                if reference not in keys:
                    raise meta_error.InvalidMetadataError(
                        detail=f"字段引用无效: {table.name}.{column.name}"
                    )
    # 指标关联的每个字段引用同样必须是真实存在的字段
    for metric in config.metrics:
        if any((ref.t_name, ref.c_name) not in keys for ref in metric.relevant_columns):
            raise meta_error.InvalidMetadataError(
                detail=f"指标引用不存在的字段: {metric.name}"
            )


class MetaIndexService:
    """导入元数据并同步字段、字段值和指标检索索引。"""

    # 每批送 64 条文本做向量化：一次请求太大容易超时，太小请求数太多
    _embedding_batch_size = 64

    def __init__(
        self,
        meta_repo: MetaPGRepo,
        source_repo: SourceDorisRepo,
        column_repo: ColumnESRepo,
        metric_repo: MetricESRepo,
        embedding_client: EmbeddingClient,
        value_repo: ValueESRepo,
    ) -> None:
        """作用：装配六个依赖，服务本身不建连接、不做 IO。"""
        # 实现步骤：五个仓储/客户端存入私有属性；备好水位上界缓存
        # 读目录、写目录、读写水位
        self._meta_repo = meta_repo
        # 校验源表、读字段类型与样例、流式读取取值
        self._source_repo = source_repo
        # 写字段语义索引
        self._column_repo = column_repo
        # 写指标语义索引
        self._metric_repo = metric_repo
        # 文本转向量
        self._embedding_client = embedding_client
        # 写取值索引
        self._value_repo = value_repo
        # 同一次批量同步里缓存每个 (表, 游标列) 的上界，同表多字段不重复查 max
        self._value_upper_bounds: dict[tuple[str, str], Any] = {}

    async def import_full(self, meta_config: MetaConfig) -> None:
        """作用：全量导入入口——校验源表后替换 PG 目录，重建三份索引。"""
        # 实现步骤：校验造实体 → 清三个索引 → 事务替换目录 → 字段/指标/取值索引依次重建
        # 顺序不能换：先校验源表 → 再清空三个索引 → 再替换 PG 目录 → 最后重建三类索引
        # 先清索引后写库：中途失败时，宁可索引空着（可重建），也不要库里是新目录、索引是旧数据
        # 第 1 步：逐表校验源表/游标列/字段存在性，同时构造三类实体；失败整体抛错
        table_infos, column_infos, metric_infos = await self._build_metadata(
            meta_config
        )
        logger.info("元数据配置和源表校验通过")
        # 第 2 步：三份索引删掉重建，丢弃全部旧文档
        for repo in (self._column_repo, self._metric_repo, self._value_repo):
            await repo.reset_index()
        # 第 3 步：一个事务里整体替换 PG 目录，要么全新要么保持旧目录
        async with self._meta_repo.session.begin():
            await self._meta_repo.replace_catalog(
                table_infos, column_infos, metric_infos
            )
        logger.info(
            "元数据目录写入完成 tables={} columns={} metrics={}",
            len(table_infos),
            len(column_infos),
            len(metric_infos),
        )
        # 第 4 步：字段语义索引（名称/描述/别名 → 向量文档）
        await self._build_column_indexes(column_infos)
        logger.info("字段语义索引构建完成")
        # 第 5 步：指标语义索引
        await self._build_metric_indexes(metric_infos)
        logger.info("指标语义索引构建完成")
        # 第 6 步：取值索引，只处理开了 index_values 的字段，全量模式扫全表
        await self._sync_column_values(
            [(item.t_name, item.name) for item in column_infos if item.index_values],
            mode="full",
        )
        logger.info("字段取值索引构建完成")
        logger.info("元数据全量导入完成")

    async def import_incremental_values(self) -> None:
        """作用：增量同步入口——只刷新配了游标列且开启 index_values 的字段取值。"""
        # 实现步骤：读目录快照 → 空目录报错 → 筛配游标的表 → 筛可同步字段 → 增量同步
        # 增量只动取值索引：字段/指标索引是语义文本，没变就不用重建
        # 事务里一次性读出表和字段目录（快照），事务结束再走 ES 逻辑
        async with self._meta_repo.session.begin():
            tables = await self._meta_repo.list_table_infos()
            columns = await self._meta_repo.list_column_infos()
        # 目录为空说明还没全量导入过，增量无从谈起
        if not tables:
            raise RuntimeError("元数据目录为空，请先执行全量导入")
        # 只有表上配了 value_index_cursor_column 才有水位可推进
        eligible = {
            table.name
            for table in tables
            if table.value_index_cursor_column is not None
        }
        # 两个条件取交集：字段开了 index_values，且其所在表配了游标列
        await self._sync_column_values(
            [
                (item.t_name, item.name)
                for item in columns
                if item.index_values and item.t_name in eligible
            ],
            mode="incremental",
        )
        logger.info("字段取值增量导入完成")

    async def _build_metadata(
        self,
        meta_config: MetaConfig,
    ) -> tuple[list[TableInfo], list[ColumnInfo], list[MetricInfo]]:
        """作用：逐表校验源表并构造 TableInfo / ColumnInfo / MetricInfo 三类实体。"""
        # 实现步骤：每表查存在性 → 反查主键造 TableInfo → 查类型校验游标列与字段 → 取样例造 ColumnInfo → 造 MetricInfo
        # 校验三件事：源表存在、游标列存在、配置里的字段在源表里都有
        # 任何一条不满足就整体失败，不写半份目录
        table_infos: list[TableInfo] = []
        column_infos: list[ColumnInfo] = []

        # 逐张表处理：先校验，再取真实信息，最后造实体
        for table_config in meta_config.tables:
            # 源表必须在 Doris 里真实存在，配置写错表名直接整体失败
            if not await self._source_repo.table_exists(table_config.name):
                raise meta_error.InvalidMetadataError(
                    detail=f"数仓源表不存在: {table_config.name}"
                )

            # 主键不来自配置，从源表反查真实主键（后面权限与行级过滤要用）
            primary_key_columns = await self._source_repo.get_primary_key_columns(
                table_config.name
            )
            # 表实体：名称/角色/描述来自配置，主键来自源表
            table_infos.append(
                TableInfo(
                    name=table_config.name,
                    role=table_config.role,
                    primary_key_columns=primary_key_columns,
                    description=table_config.description,
                    value_index_cursor_column=table_config.value_index_cursor_column,
                )
            )

            # 从源表读全部字段的真实类型：字段存在性与类型都以源表为准
            column_types = await self._source_repo.get_column_types(table_config.name)
            # 取值索引增量同步的游标列（比如更新时间）
            cursor_column = table_config.value_index_cursor_column
            # 配了游标列但源表里没有：增量同步会跑挂，提前拦下
            if cursor_column is not None and cursor_column not in column_types:
                raise meta_error.InvalidMetadataError(
                    detail=(
                        "源表中未找到取值索引增量游标字段: "
                        f"{table_config.name}.{cursor_column}"
                    )
                )
            # 配置里声明的每个字段都必须在源表里存在
            for column_config in table_config.columns:
                if column_config.name not in column_types:
                    raise meta_error.InvalidMetadataError(
                        detail=(
                            "源表中未找到指定字段: "
                            f"{table_config.name}.{column_config.name}"
                        )
                    )

            # 本表要取样的字段名单
            target_column_names = [col.name for col in table_config.columns]
            # 一次查回所有目标字段的样例值（避免逐字段扫表）
            table_column_samples = (
                await self._source_repo.get_table_columns_sample_values(
                    table_config.name,
                    target_column_names,
                    COLUMN_EXAMPLE_LIMIT,  # 每个字段最多取多少条样例
                )
            )

            # 逐字段造 ColumnInfo：类型来自源表，样例来自 Doris，其余来自配置
            for column_config in table_config.columns:
                # 该字段没取到样例就给空列表，不中断
                column_values = table_column_samples.get(column_config.name, [])
                column_infos.append(
                    ColumnInfo(
                        t_name=table_config.name,
                        name=column_config.name,
                        type=column_types[column_config.name],  # 类型以源表为准
                        examples=serialize_column_examples(column_values),
                        description=column_config.description,
                        alias=sorted(set(column_config.alias)),  # 别名去重排序
                        index_values=column_config.index_values,
                        reference_t_name=column_config.reference_t_name,
                        reference_c_name=column_config.reference_c_name,
                    )
                )

        # 指标没有源表可校验，直接从配置造实体
        metric_infos = [
            MetricInfo(
                name=metric_config.name,
                description=metric_config.description,
                # 关联字段先去重（dict.fromkeys 保序）再排序，最后转成字段引用
                relevant_columns=[
                    column_key_reference(key)
                    for key in sorted(
                        dict.fromkeys(
                            (reference.t_name, reference.c_name)
                            for reference in metric_config.relevant_columns
                        )
                    )
                ],
                alias=sorted(set(metric_config.alias)),
            )
            for metric_config in meta_config.metrics
        ]
        return table_infos, column_infos, metric_infos

    async def _build_column_indexes(self, columns: list[ColumnInfo]) -> None:
        """作用：把字段实体转成语义文档并写入字段索引。"""
        # 实现步骤：拍平成 (resource_key, payload) → 生成向量文档 → 批量写入
        # 每个字段转成一个 (resource_key, payload) 对，交给通用文档构造器
        documents = await self._build_semantic_documents(
            "column",  # 资源类型进 uuid5，是文档身份的一部分
            [
                (
                    # resource_key："表.字段"，检索白名单按它过滤
                    column_resource_key(column.t_name, column.name),
                    {
                        # payload 原样存入文档（enabled=False 只存不索引），命中后整体还原
                        # 例（dim_date.date_key 这一个字段）：
                        #   {"t_name": "dim_date", "name": "date_key", "type": "int(11)",
                        #    "examples": [20260101, 20260102, 20260105, ...],
                        #    "description": "日期键，格式为 YYYYMMDD。", "alias": ["日期键"],
                        #    "index_values": false, "reference_t_name": null, "reference_c_name": null}
                        "t_name": column.t_name,
                        "name": column.name,
                        "type": column.type,
                        "examples": column.examples,
                        "description": column.description,
                        "alias": column.alias,
                        "index_values": column.index_values,
                        "reference_t_name": column.reference_t_name,
                        "reference_c_name": column.reference_c_name,
                    },
                )
                for column in columns
            ],
        )
        # 批量写入字段索引（内部含向量、uuid5 文档 id 与统一 refresh）
        await self._column_repo.write_documents(documents)

    async def _build_metric_indexes(self, metrics: list[MetricInfo]) -> None:
        """作用：把指标实体转成语义文档并写入指标索引。"""
        # 实现步骤：拍平成 (resource_key, payload) → 生成向量文档 → 批量写入
        documents = await self._build_semantic_documents(
            "metric",  # 资源类型进 uuid5，是文档身份的一部分
            [
                (
                    # 指标的 resource_key 就是指标名本身，无坐标转换
                    metric.name,
                    {
                        # payload 存指标的业务字段，命中后还原成 MetricInfo
                        # 例（指标"页面浏览量"）：
                        #   {"name": "页面浏览量",
                        #    "description": "页面访问事件行数，公式为 COUNT(page_view_id)。",
                        #    "relevant_columns": [{"t_name": "dwd_traffic_page_view_di", "c_name": "page_view_id"},
                        #                         {"t_name": "dwd_traffic_page_view_di", "c_name": "biz_date"}],
                        #    "alias": ["PV", "浏览量", "访问量"]}
                        # 这个指标拆出 5 条文档：name 1 条 + description 1 条 + alias 3 条
                        "name": metric.name,
                        "description": metric.description,
                        "relevant_columns": metric.relevant_columns,
                        "alias": metric.alias,
                    },
                )
                for metric in metrics
            ],
        )
        # 批量写入指标索引
        await self._metric_repo.write_documents(documents)

    async def _build_semantic_documents(
        self,
        resource_type: str,
        resources: list[tuple[str, dict[str, Any]]],
    ) -> list[SemanticIndexDocument]:
        """作用：把资源拆成"一段文本一条文档"，批量转向量后组装语义文档。"""
        # 实现步骤：收集文本 → NFC 规范化去重 → 分批转向量 → zip 配对组装文档
        # NFC 规范化：同一个汉字的不同 Unicode 写法要合并成一个
        # entries.setdefault：文本重复时保留第一次出现的类型（名称优先于别名）
        # sorted(entries)：输出顺序稳定，便于比对与复现
        # 收集所有待向量化文本：(resource_key, 文本, 文本类型, payload)
        texts: list[tuple[str, str, SemanticTextType, dict[str, Any]]] = []
        # 进来的一条资源长这样（dim_date.date_key）：
        #   resource_key = '["dim_date","date_key"]'
        #   payload      = {"name": "date_key", "description": "日期键，格式为 YYYYMMDD。",
        #                   "alias": ["日期键"], "t_name": "dim_date", "type": "int(11)", ...}
        # 逐资源处理
        for resource_key, payload in resources:
            # 资源内文本去重表：规范化文本 → 文本类型
            entries: dict[str, SemanticTextType] = {}
            # 名称和描述各一条，排在前面（重复时类型优先级更高）
            source_texts: list[tuple[str, SemanticTextType]] = [
                (payload["name"], "name"),
                (payload["description"], "description"),
            ]
            # 别名追加在名称/描述之后：setdefault 保留先出现的类型
            source_texts.extend((alias, "alias") for alias in payload["alias"])
            for text_value, text_type in source_texts:
                # NFC 规范化 + 去首尾空白，消除同一文本的不同写法
                # normalize("NFC")：统一合并成单个标准编码；再strip()去掉前后多余空格、不可见空白
                canonical = unicodedata.normalize("NFC", text_value).strip()
                # 空文本（比如没写描述）直接跳过
                if canonical:
                    # setdefault：第一次出现的类型生效，重复文本不再覆盖
                    entries.setdefault(canonical, text_type)
            # 该资源的每段唯一文本进总表；sorted 保证顺序稳定
            # date_key 这三段去重后是 3 条（名称、别名、描述各不同，没有撞车）：
            #   {"date_key": "name", "日期键": "alias", "日期键，格式为 YYYYMMDD。": "description"}
            texts.extend(
                (resource_key, text_value, entries[text_value], payload)
                for text_value in sorted(entries)
            )
        # 走完所有资源后，texts 里是扁平的"文本清单"，每条形如：
        #   ('["dim_date","date_key"]', "date_key", "name", {...})
        #   ('["dim_date","date_key"]', "日期键", "alias", {...})
        #   ('["dim_date","date_key"]', "日期键，格式为 YYYYMMDD。", "description", {...})
        # 全量导入时这个清单有 2163 条（958 个字段的 name + description + alias 摊平去重后的总数）
        documents: list[SemanticIndexDocument] = []
        # 每 64 条一批调 embedding：一次太大超时、太小请求数多
        # 2163 条文本 → 34 批（前 33 批各 64 条，最后一批 51 条）
        for index in range(0, len(texts), self._embedding_batch_size):
            # 第一批 batch 就是上面那 3 条 + 后面 61 条别的字段的文本
            batch = texts[index : index + self._embedding_batch_size]
            # 一批文本一次性转向量
            embeddings = await self._embedding_client.aembed_documents(
                [text_value for _, text_value, _, _ in batch]
            )
            # 返回等长的向量列表：64 条文本 → 64 个 1024 维的 float 列表
            #   [[0.0137, -0.0241, ...1024 个...], [...], ...]
            # strict=True：文本数和向量数必须一一对应，错位直接报错
            for (resource_key, text_value, text_type, payload), embedding in zip(
                batch, embeddings, strict=True
            ):
                documents.append(
                    SemanticIndexDocument(
                        # uuid5：由 (资源类型, 资源键, 文本) 派生稳定 id，重复导入落到同一文档
                        id=str(
                            uuid.uuid5(
                                uuid.NAMESPACE_URL,
                                json.dumps(
                                    [resource_type, resource_key, text_value],
                                    ensure_ascii=False,
                                    separators=(",", ":"),
                                ),
                            )
                        ),
                        # 文档五个业务字段：资源键 / 文本 / 类型 / 向量 / 快照
                        resource_key=resource_key,
                        text=text_value,
                        text_type=text_type,
                        embedding=embedding,
                        payload=payload,
                        # 以 date_key 的 name 那条为例，组装出来是：
                        #   id         = "eaafb075-cc79-5701-aaca-3289f2b3040c"
                        #   resource_key = '["dim_date","date_key"]'
                        #   text       = "date_key"
                        #   text_type  = "name"
                        #   embedding  = 1024 维向量
                        #   payload    = {"name": "date_key", "description": "日期键，格式为 YYYYMMDD。", ...}
                    )
                )
        # 958 个字段走完，返回 2163 条文档，交给 write_documents 批量写进 data-agents-column
        return documents

    async def _sync_column_values(
        self,
        column_keys: list[ColumnKey],
        *,
        mode: ValueIndexSyncMode,
    ) -> None:
        """作用：按顺序同步一批字段的取值索引，每个字段独立推进自己的水位。"""
        # 实现步骤：清上界缓存 → 去重 → 逐字段调单字段同步
        # 入参示例：
        #   column_keys = [("dim_channel_info", "channel_name"),
        #                  ("dim_channel_info", "channel_code"),
        #                  ("dim_channel_info", "channel_name")]   ← 第三个是重复的
        #   mode        = "incremental"
        # 上一批同步留下的上界缓存作废（源表数据可能已变）
        # 例：上一轮缓存里有 ("dim_channel_info","dw_update_time") → datetime(2026,10,1,8,0)
        #     这里清空，本轮会重新查一次 max，不会拿着过期上界去扫
        self._value_upper_bounds.clear()
        # dict.fromkeys 去重且保序：同一字段不会同步两次
        # 例：上面 3 个键去重后剩 2 个 → ("dim_channel_info","channel_name")、("dim_channel_info","channel_code")
        for column_key in dict.fromkeys(column_keys):
            # 每个字段独立读水位、独立写 ES、独立提交水位，互不影响
            # *column_key：把 ("dim_channel_info","channel_name") 拆成 t_name、c_name 两个实参
            # 例：本轮 channel_name 写进 1 条新值、channel_code 写进 0 条，两者水位各自推进/各自不动
            await self._sync_column_value_index(
                *column_key,
                requested_mode=mode,
            )

    async def _sync_column_value_index(
        self,
        t_name: str,
        c_name: str,
        *,
        requested_mode: ValueIndexSyncMode,
    ) -> None:
        """作用：同步单个字段：读水位 → 写 ES → 成功后才提交新水位。"""
        # 实现步骤：事务读配置与水位 → ensure_index → 执行同步 → 水位推进则提交
        # 水位只在 ES 写成功之后前移；写失败就停在旧水位，下轮重试同一段数据
        # 入参示例：t_name="dim_channel_info"，c_name="channel_name"，requested_mode="full"
        # 事务一：读字段与表的目录信息（游标列、上次水位）
        async with self._meta_repo.session.begin():
            # 返回字段级那一行：t_name、name、index_values、value_index_cursor_value 等
            column_info = await self._meta_repo.get_column_info(t_name, c_name)
            # 返回表级那一行：name、role、value_index_cursor_column 等
            table_info = await self._meta_repo.get_table_info(t_name)
            # 游标列配置在表上，例："dw_update_time"；没配就是 None
            cursor_column = table_info.value_index_cursor_column
            # 上次水位值存在字段上，例：{"type": "datetime", "value": "2026-10-01T08:00:00"}；首跑为 None
            cursor_value = column_info.value_index_cursor_value
        # 首次同步时索引可能还没建，兜底确保存在（已存在不报错，纯一次幂等检查）
        await self._value_repo.ensure_index()
        # 执行真正的扫描与写入，返回的是 (写入条数, 新水位) 这个二元组
        # 四种可能的返回值，分别对应四种收尾动作：
        #   full 首跑          → (7, {"type":"datetime","value":"2026-10-01T08:00:00"})  写库
        #   incremental 有新增 → (1, {"type":"datetime","value":"2026-10-02T09:00:00"})  写库
        #   incremental 无新增 → (0, 原样回传旧水位)                                      不写库
        #   表上没配游标列      → (4, None)                                              不写库
        upserted_count, new_cursor = await self._run_value_sync(
            t_name, c_name, cursor_column, cursor_value, mode=requested_mode
        )
        # 水位确实推进了才写回：新值为 None（没游标）或没变化都跳过
        # 例：new_cursor={"...T09:00:00"}、cursor_value={"...T08:00:00"} → 两个条件都真，进事务二
        # 例：new_cursor=None（表没配游标列）→ 第一个条件假，跳过
        # 例：new_cursor 与 cursor_value 完全相等（无新增）→ 第二个条件假，跳过
        if new_cursor is not None and new_cursor != cursor_value:
            # 事务二：把新水位持久化到 PG
            async with self._meta_repo.session.begin():
                await self._meta_repo.update_value_index_cursor(
                    t_name, c_name, new_cursor
                )
        # 日志示例：
        # 字段取值导入完成 table=dim_channel_info column=channel_name values=7
        #   watermark={'type': 'datetime', 'value': '2026-10-01T08:00:00'}
        logger.info(
            "字段取值导入完成 table={} column={} values={} watermark={}",
            t_name,
            c_name,
            upserted_count,
            new_cursor,
        )

    async def _run_value_sync(
        self,
        t_name: str,
        c_name: str,
        cursor_column: str | None,
        cursor_value: dict[str, Any] | None,
        *,
        mode: ValueIndexSyncMode,
    ) -> tuple[int, dict[str, Any] | None]:
        """作用：按模式确定扫描范围，写完取值后返回条数与新水位。"""
        # 实现步骤：取上界 → 按模式选批次来源 → 分批写入 → 有写入才 refresh → 算新水位
        # 返回值是两个东西，缺一不可：条数只进日志，新水位要落 PG（下次从这继续）
        # 入参示例（增量）：t_name="dim_channel_info" c_name="channel_name"
        #                  cursor_column="dw_update_time"
        #                  cursor_value={"type":"datetime","value":"2026-10-01T08:00:00"}
        #                  mode="incremental"
        # full：扫全表；incremental：只扫 (上次水位, 本次上界]；上界没推进就跳过
        # 本次同步的上界：max(游标列) 当前值；没配游标列就是 None
        # 例（增量那一轮）：SELECT max(dw_update_time) FROM dim_channel_info → datetime(2026, 10, 2, 9, 0)
        upper_bound = (
            await self._value_upper_bound(t_name, cursor_column)
            if cursor_column is not None
            else None
        )
        # 例（全量跑）：upper_bound = datetime(2026, 10, 1, 8, 0)，即首批数据入仓的时间
        # 例（没配游标列）：upper_bound = None，下面 new_cursor 也回传 None
        if mode == "full":
            # 全量：流式扫全表全部值
            # 实际 SQL：select distinct channel_name from dim_channel_info
            # 7 行 distinct 出 7 个值，一批（batch_size=1000）就拉完：
            #   ["未知渠道","移动应用","移动网页","桌面网站","微信小程序","线下门店","搜索广告"]
            batches = self._source_repo.iter_column_value_batches(t_name, c_name)
        else:
            # 增量必须有游标列，配置缺失直接报错
            if cursor_column is None:
                raise RuntimeError("字段取值增量同步缺少游标配置")
            # 上次水位反序列化恢复原类型（datetime/Decimal 等）；首跑为 None
            # 例：{"type":"datetime","value":"2026-10-01T08:00:00"} → datetime(2026, 10, 1, 8, 0)
            previous_cursor = (
                self._deserialize_cursor(cursor_value)
                if cursor_value is not None
                else None
            )
            # 上界不存在，或没比上次水位大：源表数据没变化，直接跳过
            # 例：upper_bound = datetime(2026,10,1,8,0)，previous_cursor 也是它 → 命中本分支
            # 这时返回 (0, cursor_value)：条数 0、新水位原样回传，上层比对相等后不写 PG
            if upper_bound is None or (
                previous_cursor is not None and upper_bound <= previous_cursor
            ):
                logger.info("水位未推进，跳过 table={} column={}", t_name, c_name)
                return 0, cursor_value
            # 增量：只扫 (上次水位, 本次上界] 之间的行
            # 例：previous_cursor = datetime(2026, 10, 1, 8, 0)
            #     upper_bound    = datetime(2026, 10, 2, 9, 0)
            #     实际 SQL：select distinct channel_name from dim_channel_info
            #               where dw_update_time <= '2026-10-02 09:00:00'
            #                 and dw_update_time >  '2026-10-01 08:00:00'
            #     窗口内只有 1 行被改过 → 这一批返回 ["抖音信息流"]
            batches = self._source_repo.iter_changed_column_value_batches(
                t_name, c_name, cursor_column, previous_cursor, upper_bound
            )
        # 消费批次流，分批写入取值索引，返回写入条数
        # 例：上面 full 那一批 7 个值 → read_count = 7；增量那一批 1 个值 → read_count = 1
        read_count = await self._upsert_value_batches(batches, t_name, c_name)
        # 有写入才 refresh：没写入时刷新是纯浪费
        # 例：read_count=7 → 刷一次，7 条取值立即可查；read_count=0 → 一次网络请求都不发
        if read_count:
            await self._value_repo.refresh()
        # 新水位：有上界就记本次上界（下次从它继续）；没游标列维持原水位
        # 例：upper_bound = datetime(2026,10,2,9,0)
        #     → new_cursor = {"type": "datetime", "value": "2026-10-02T09:00:00"}
        new_cursor = (
            self._serialize_cursor(upper_bound)
            if upper_bound is not None
            else cursor_value
        )
        # 返回示例串起来看（同一个字段连跑三轮）：
        #   第 1 轮 full        → (7, {"type":"datetime","value":"2026-10-01T08:00:00"})
        #   第 2 轮 incremental → (1, {"type":"datetime","value":"2026-10-02T09:00:00"})
        #   第 3 轮 incremental → (0, {"type":"datetime","value":"2026-10-02T09:00:00"}) 上界没动
        return read_count, new_cursor

    async def _value_upper_bound(self, table: str, cursor: str) -> Any:
        """作用：读某表某游标列的当前最大值，同一批次内只查一次。"""
        # 实现步骤：查缓存 → 未命中才查 Doris 并写缓存 → 返回
        # 同一张表有多个取值字段时，max(游标) 只查一次，避免重复扫表
        # 场景：dim_channel_info 有 6 个 index_values=true 的字段，6 次同步共用这 1 次 max 查询
        # 缓存键：(表名, 游标列名)
        # 例：key = ("dim_channel_info", "dw_update_time")
        key = (table, cursor)
        # 缓存未命中才真正查源表
        # 例（第 1 个取值字段进来）：{ } 里没有这个 key → 查 Doris 得 datetime(2026,10,2,9,0)
        #     查完写回：{("dim_channel_info","dw_update_time"): datetime(2026,10,2,9,0)}
        # 例（第 2~6 个取值字段进来）：key 已在 → 直接返回，一次 SQL 都不发
        if key not in self._value_upper_bounds:
            self._value_upper_bounds[
                key
            ] = await self._source_repo.get_value_sync_upper_bound(table, cursor)
        # 例：首次返回 datetime(2026, 10, 2, 9, 0)；空表 max 返回 None
        return self._value_upper_bounds[key]

    async def _upsert_value_batches(
        self,
        batches: AsyncIterator[list[Any]],
        t_name: str,
        c_name: str,
    ) -> int:
        """作用：消费批次流，过滤空值后分批写入取值索引，返回写入条数。"""
        # 实现步骤：逐批接收 → 过滤 None → 转 ValueInfo → upsert → 累加计数
        # 入参示例：t_name="dim_page_info"，c_name="page_path_pattern"
        count = 0
        # 异步迭代 Doris 批次流，每批是该字段的一组原始值
        # 例：page_path_pattern 这一批读到 [None, "/", "/search", "/cart"]
        #     （None 来自"未知页面"那一行，这个字段在源表里可空）
        async for values in batches:
            # None（SQL NULL）不进索引；值序列化成文本后造 ValueInfo
            value_infos = [
                ValueInfo(
                    value=self._serialize_value(value),
                    t_name=t_name,
                    c_name=c_name,
                )
                for value in values
                if value is not None
            ]
            # 上面那批造出 3 条（4 个原始值里 None 被丢掉）：
            #   ValueInfo(value="/",       t_name="dim_page_info", c_name="page_path_pattern")
            #   ValueInfo(value="/search", t_name="dim_page_info", c_name="page_path_pattern")
            #   ValueInfo(value="/cart",   t_name="dim_page_info", c_name="page_path_pattern")
            # 整批都是 NULL 就跳过，不发空请求
            if value_infos:
                await self._value_repo.upsert(value_infos)
                # count 跨批累加：第 1 批 +3、第 2 批 +2 → 循环结束 count = 5
                count += len(value_infos)
        # 例：page_path_pattern 只有 1 批（4 个值去掉 1 个 NULL）→ 返回 3
        # 例：channel_name 1 批 7 个非空值 → 返回 7
        # 例：空表一批都没产出 → 返回 0，上层据此跳过 refresh
        return count

    @staticmethod
    def _serialize_cursor(value: Any) -> dict[str, object]:
        """作用：把水位值编码成可持久化的 JSON，连类型名一起存。"""
        # 实现步骤：按类型分派——datetime/date/Decimal 转字符串，基础类型原样，不认识就抛错
        # JSON 存不下 datetime/Decimal 的原类型，所以连类型名一起存，反序列化时还原
        # 四个分支各自的结果：
        #   datetime(2026, 10, 1)  → {"type": "datetime", "value": "2026-10-01T00:00:00"}
        #   date(2026, 10, 1)      → {"type": "date",     "value": "2026-10-01"}
        #   Decimal("1234.56")     → {"type": "decimal",  "value": "1234.56"}
        #   20261001               → {"type": "int",      "value": 20261001}
        # datetime：必须先于 date 判断（datetime 是 date 的子类，顺序反了会误判）
        if isinstance(value, datetime):
            # 例：datetime(2026, 10, 1, 8, 0) → {"type": "datetime", "value": "2026-10-01T08:00:00"}
            return {"type": "datetime", "value": value.isoformat()}
        # date：ISO 字符串
        if isinstance(value, date):
            # 例：date(2026, 10, 1) → {"type": "date", "value": "2026-10-01"}
            return {"type": "date", "value": value.isoformat()}
        # Decimal：转字符串保精度
        if isinstance(value, Decimal):
            # 例：Decimal("1234.56") → {"type": "decimal", "value": "1234.56"}（不转字符串会报 JSON 不可序列化）
            return {"type": "decimal", "value": str(value)}
        # bool/int/float/str JSON 原生支持；用 type 而非 isinstance，防 bool 冒充 int
        if type(value) in (bool, int, float, str):
            # 例：20261001 → {"type": "int", "value": 20261001}
            # 例："2026-10-01" → {"type": "str", "value": "2026-10-01"}
            return {"type": type(value).__name__, "value": value}
        # 其余类型（bytes、dict 等）不支持作为水位
        # 例：b"\x01" → TypeError: 不支持的取值索引游标类型: bytes
        raise TypeError(f"不支持的取值索引游标类型: {type(value).__name__}")

    @staticmethod
    def _deserialize_cursor(payload: dict[str, Any]) -> Any:
        """作用：把持久化的 JSON 水位还原成 Doris 里的原类型。"""
        # 实现步骤：按 type 字段分派还原；对不上任何分支就报格式无效
        # 反向还原，和上面四个示例一一对应：
        #   {"type": "datetime", "value": "2026-10-01T00:00:00"} → datetime(2026, 10, 1)
        #   {"type": "decimal",  "value": "1234.56"}             → Decimal("1234.56")
        # 取出类型名和值
        # 例：payload = {"type": "datetime", "value": "2026-10-01T08:00:00"}
        #     → cursor_type = "datetime"，value = "2026-10-01T08:00:00"
        cursor_type = payload.get("type")
        value = payload.get("value")
        # datetime：从 ISO 字符串还原
        if cursor_type == "datetime" and isinstance(value, str):
            # 例：{"type":"datetime","value":"2026-10-01T08:00:00"} → datetime(2026, 10, 1, 8, 0)
            return datetime.fromisoformat(value)
        # date：从 ISO 字符串还原
        if cursor_type == "date" and isinstance(value, str):
            # 例：{"type":"date","value":"2026-10-01"} → date(2026, 10, 1)
            return date.fromisoformat(value)
        # Decimal：字符串还原保精度
        if cursor_type == "decimal" and isinstance(value, str):
            # 例：{"type":"decimal","value":"1234.56"} → Decimal("1234.56")
            return Decimal(value)
        # float：JSON 里可能读回 int，统一转 float
        if cursor_type == "float" and (type(value) is int or type(value) is float):
            # 例：{"type":"float","value":1} → 1.0（JSON 存不住小数点，读回来是 int）
            return float(value)
        # bool/int/str：类型名对上且值类型精确匹配（type is，防 bool 冒充 int）才返回
        if isinstance(cursor_type, str) and type(value) is {
            "bool": bool,
            "int": int,
            "str": str,
        }.get(cursor_type):
            # 例：{"type":"int","value":20261001} → 20261001
            # 例：{"type":"int","value":True} 类型对不上 → 落到下面抛 ValueError
            return value
        # 类型名不认识或值类型不符：水位数据被篡改或损坏
        # 例：{"type":"timestamp","value":"..."} → ValueError: 取值索引游标状态格式无效
        raise ValueError("取值索引游标状态格式无效")

    @staticmethod
    def _serialize_value(value: Any) -> str:
        """作用：把字段原始值转成可检索的索引文本。"""
        # 实现步骤：datetime/date 转 ISO 字符串，其余 str()；None 已在上游过滤
        # 日期转 ISO 字符串，其余直接 str：ES 里只存可检索的文本
        # 例：date(2026, 11, 5) → "2026-11-05"；Decimal("19.99") → "19.99"；123 → "123"
        # datetime 是 date 的子类，放前面才能命中
        if isinstance(value, (datetime, date)):
            # 例：datetime(2026, 10, 2, 9, 0) → "2026-10-02T09:00:00"
            return value.isoformat()
        # 例：True → "True"；1 → "1"（不做类型区分，ES 里只是可检索的文本）
        return str(value)