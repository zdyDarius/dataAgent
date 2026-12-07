# 文件：app/metadata/models/catalog.py
"""元数据目录模型。
用途：维护Doris数据仓库的业务语义元数据，给Agent生成SQL提供表、字段、指标、关联关系、样例值、取值索引等信息。
表结构：
  table_info      表元数据
  column_info     字段元数据
  metric_info     业务指标元数据（GMV、下单量这类）
  column_metric   字段<->指标多对多关联中间表
内存模型：
  ValueInfo       纯内存实体，不入库，用于往ES写入字段取值索引
"""

import json
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, TypedDict

from sqlalchemy import (
    JSON,
    Boolean,
    ForeignKey,
    ForeignKeyConstraint,
    String,
    Text,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.shared.database.base import MetaBase


class ColumnReference(TypedDict):
    """字段引用结构：唯一标识一个字段，用【表名+字段名】二元组定位。
    用于表达：指标依赖哪个字段、字段关联哪个维度字段。
    """
    t_name: str
    c_name: str


# 内存中用元组 (表名,字段名) 作为字典key、集合元素，方便判重、分组
type ColumnKey = tuple[str, str]

# 每个字段最多保存N条非空样例值，给大模型检索、理解字段含义使用
COLUMN_EXAMPLE_LIMIT = 10


def column_reference_key(reference: ColumnReference) -> ColumnKey:
    """将字典格式的字段引用，转为内存可用的元组联合键。
    输入：{"t_name":"xxx","c_name":"yyy"}
    输出：("xxx","yyy")
    """
    return reference["t_name"], reference["c_name"]


def column_key_reference(key: ColumnKey) -> ColumnReference:
    """将内存元组联合键，转回可序列化的字典结构，用于JSON存储、接口返回。
    输入：("xxx","yyy")
    输出：{"t_name":"xxx","c_name":"yyy"}
    """
    return ColumnReference(t_name=key[0], c_name=key[1])


def column_resource_key(t_name: str, c_name: str) -> str:
    """生成稳定无歧义的字符串唯一标识，用于ES索引、缓存key。
    固定json格式，不添加空格，保证同一组表名字段名永远输出一样字符串。
    """
    return json.dumps(
        [t_name, c_name],
        ensure_ascii=False,
        separators=(",", ":"),  # 紧凑格式，消除空格带来的key不一致问题
    )


def serialize_column_examples(examples: list[Any]) -> list[Any]:
    """字段样例值序列化：Doris 查回的 Python 原生值 → 可存 JSON 的稳定形态。

    作用：取值索引同步时，样例值要写进 PostgreSQL 的 json 列（examples）
    和 ES 文档。JSON 不认识 date / datetime / Decimal，必须先转成基本
    类型，再统一排序——同一批值无论同步多少次，落库结果一字不差。

    转换规则（逐个值处理）：
        datetime / date → isoformat 字符串
        Decimal         → float
        其余（str / int / bool）→ 原样保留
    排序：sorted(key=str)——所有元素先转字符串再按字典序比较；
    不同类型之间直接比较会抛 TypeError，统一转字符串后任何混排
    列表都能排出稳定顺序。

    数据示例：
        输入 ["华东区", Decimal("128.50"), datetime(2026, 10, 1, 8, 0)]
        序列化 → ["华东区", 128.5, "2026-10-01T08:00:00"]
        排序后 → [128.5, "2026-10-01T08:00:00", "华东区"]
        （按字符串比："128.5" < "2026-10-01…" < "华东区"）
    """
    serialized: list[Any] = []
    for value in examples:
        if isinstance(value, (datetime, date)):
            serialized.append(value.isoformat())
        elif isinstance(value, Decimal):
            serialized.append(float(value))
        else:
            serialized.append(value)
    return sorted(serialized, key=str)


class TableInfo(MetaBase):
    """表元数据
    记录Doris表基础信息、表角色（事实表/维度表）、逻辑主键、增量游标配置。
    主键直接使用Doris表名，Doris内表名全局唯一，不需要额外自增代理键。
    """

    __tablename__ = "table_info"

    name: Mapped[str] = mapped_column(String(256), primary_key=True, comment="表名称，和Doris表名完全一致")
    role: Mapped[str] = mapped_column(
        String(256), nullable=False, comment="表角色：fact事实表 / dim维度表"
    )
    primary_key_columns: Mapped[list[str]] = mapped_column(
        JSON, nullable=False, comment="逻辑主键字段列表，读取Doris UNIQUE KEY，支持多字段联合主键"
    )
    description: Mapped[str] = mapped_column(Text, nullable=False, comment="业务含义描述，人工维护的语义说明")
    value_index_cursor_column: Mapped[str | None] = mapped_column(
        String(256),
        nullable=True,
        comment="字段取值索引增量游标列。为空=全量同步取值索引；填写字段名=用该字段做增量拉取",
    )


class ColumnInfo(MetaBase):
    """字段元数据
    联合主键：t_name + name（表名+字段名）
    记录字段类型、业务说明、样例值、别名、外键关联、取值索引开关、增量水位。
    """

    __tablename__ = "column_info"
    # 自引用外键：当前字段引用另外一个字段（维度关联）
    # ondelete=SET NULL：被引用的字段元数据删除后，本字段的引用关系置空，不会连带删除本表记录
    __table_args__ = (
        ForeignKeyConstraint(
            ["reference_t_name", "reference_c_name"],
            ["column_info.t_name", "column_info.name"],
            ondelete="SET NULL",
        ),
    )

    t_name: Mapped[str] = mapped_column(
        String(256),
        # 级联删除：table_info表记录删除，该表下所有column_info自动删除
        ForeignKey("table_info.name", ondelete="CASCADE"),
        primary_key=True,
        comment="所属表名称",
    )
    name: Mapped[str] = mapped_column(String(256), primary_key=True, comment="字段名称，Doris原始列名")
    type: Mapped[str] = mapped_column(String(256), nullable=False, comment="Doris字段数据类型，如decimal(18,2)、varchar")
    description: Mapped[str] = mapped_column(Text, nullable=False, comment="字段业务语义说明，给Agent理解用")
    examples: Mapped[list[Any]] = mapped_column(
        JSON, nullable=False, comment="字段采样样例值，最多COLUMN_EXAMPLE_LIMIT条，辅助语义理解"
    )
    alias: Mapped[list[str]] = mapped_column(JSON, nullable=False, comment="字段别名，同义词，例如sale_amount别名：下单金额、GMV金额")
    # 取值索引开关，字段级：只对"用户会把值直接说出口"的字段打开
    # True：同步该字段的 distinct 取值进 data-agents-value，"朝阳"才有机会落到 region_name 上
    # False：取值索引里一条它的文档都没有，只能靠名称/描述/别名在字段索引里被搜到
    index_values: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
        comment="是否开启取值索引：开启后同步该字段的distinct值到ES，用于语义检索",
    )
    reference_t_name: Mapped[str | None] = mapped_column(
        String(256), comment="关联维度表名称（外键对应的表）"
    )
    reference_c_name: Mapped[str | None] = mapped_column(
        String(256), comment="关联维度字段名称（外键对应的字段）"
    )
    value_index_cursor_value: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB, comment="取值索引增量水位：上次同步成功的游标值，用来下一次增量拉取新数据"
    )


class MetricInfo(MetaBase):
    """业务指标元数据
    例如：下单GMV、下单单数、支付金额。
    relevant_columns 不属于PG数据库字段，是内存临时组装字段，查询时通过column_metric关联表填充。
    __allow_unmapped__ 告诉SQLAlchemy不要把relevant_columns当成数据库列映射。
    """

    __tablename__ = "metric_info"
    __allow_unmapped__ = True

    name: Mapped[str] = mapped_column(String(256), primary_key=True, comment="指标唯一名称，如：下单GMV")
    description: Mapped[str] = mapped_column(Text, nullable=False, comment="指标口径说明：计算逻辑、过滤条件、统计范围、是否剔除退款等")
    alias: Mapped[list[str]] = mapped_column(JSON, nullable=False, comment="指标别名，用户口语提问同义词，例如GMV、交易额")
    relevant_columns: list[ColumnReference]

    def __init__(
        self,
        *,
        name: str,
        description: str,
        alias: list[str],
        relevant_columns: list[ColumnReference] | None = None,
    ) -> None:
        """初始化指标。
        relevant_columns 是运行时关联出来的字段列表，不持久化入库，接口返回、LLM上下文使用。
        """
        self.name = name
        self.description = description
        self.alias = alias
        self.relevant_columns = relevant_columns or []


class ColumnMetric(MetaBase):
    """字段与指标的多对多中间表
    作用：记录一个指标依赖哪些原始字段。
    主键：t_name + c_name + metric_name
    例：指标【下单GMV】关联 dwd_trade_order_detail_di.sale_amount
    """

    __tablename__ = "column_metric"

    __table_args__ = (
        ForeignKeyConstraint(
            ["t_name", "c_name"],
            ["column_info.t_name", "column_info.name"],
            ondelete="CASCADE",
        ),
    )

    t_name: Mapped[str] = mapped_column(
        String(256),
        primary_key=True,
        comment="关联字段所在表名",
    )
    c_name: Mapped[str] = mapped_column(
        String(256),
        primary_key=True,
        comment="关联字段名称",
    )
    metric_name: Mapped[str] = mapped_column(
        String(256),
        ForeignKey("metric_info.name", ondelete="CASCADE"),
        primary_key=True,
        comment="指标名称",
    )


@dataclass
class ValueInfo:
    """纯内存数据载体，不入库。
    用途：取值索引同步任务使用，包装一条字段的枚举值，写入ES取值索引库。
    """
    value: str       # 字段的单个枚举取值
    t_name: str      # 该取值来自哪张表
    c_name: str      # 该取值来自哪个字段
