# 文件：app/metadata/models/search.py
"""语义索引的数据模型：索引文档、检索命中项、召回请求与响应。"""

from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.metadata.models.catalog import ColumnReference

# 可检索的三类资源：字段、指标、字段枚举取值
SemanticResourceType = Literal["column", "metric", "value"]
# 资源拆成多条文档，标记这条文本是名称/描述/别名，用来做boost加权
SemanticTextType = Literal["name", "description", "alias"]
# 取值索引同步模式：全量同步 / 增量水位同步
ValueIndexSyncMode = Literal["full", "incremental"]


@dataclass(frozen=True, slots=True)
class SemanticIndexDocument:
    """
    待写入ES语义索引的单条文档
    设计：一个资源拆成多条文档，一条文档只承载一段文本（名称/别名/描述）
    """
    # id：确定性UUID5，重复导入直接覆盖（如 "eaafb075-cc79-5701-aaca-3289f2b3040c"）
    id: str
    # resource_key：唯一标识，白名单过滤、分组去重（如 '["dim_date","date_key"]'）
    resource_key: str
    text: str  # 待检索文本：名称/别名/描述（如 "date_key" / "日期键"）
    text_type: SemanticTextType  # 文本类型，定 boost 档位（name/alias/description）
    # embedding：文本向量，维度与mapping一致（如 [0.0137, -0.0241, …共1024个浮点数]）
    embedding: list[float]
    # payload：资源完整快照，命中后直接还原对象不回查（如 {"t_name": "dim_date", …}）
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class SearchHit[SearchItemT]:
    """检索命中的通用包装对象：把原始资源对象和ES打分包在一起"""
    item: SearchItemT  # 还原后的业务对象：ColumnInfo / MetricInfo / ValueInfo
    score: float       # ES原始分（如 7.31），用于排序、分组去重


class SemanticResourceRecallRequest(BaseModel):
    """
    对外的召回入参模型，Agent调用这个接口发起语义检索
    控制：查什么词、查哪几类资源、每一类最多返回多少候选
    """
    # 示例：terms=["类目", "下单金额"]——口语词、同义词都行
    terms: list[str] = Field(
        min_length=1,
        max_length=50,
        description="用于检索的业务词或同义词，至少 1 个且最多 50 个",
    )
    # 示例：resource_types=["column", "metric"]——一次请求可同时查多类
    resource_types: list[SemanticResourceType] = Field(
        min_length=1,
        max_length=3,
        description="需要检索的字段、指标或字段值资源类型，可多选",
    )
    # 每类最多几条（示例 limit_per_type=5）：上下文容量有限，防信息过载
    limit_per_type: int = Field(
        default=5, ge=1, le=20, description="每类候选的最大数量，范围 1 到 20"
    )

    @field_validator("terms")
    @classmethod
    def normalize_string_list(cls, values: list[str]) -> list[str]:
        """预处理检索词：去除首尾空格、过滤空字符串、去重，保留顺序"""
        normalized = list(
            dict.fromkeys(value.strip() for value in values if value.strip())
        )
        if not normalized:
            raise ValueError("terms 至少需要一个非空检索词")
        return normalized

    @field_validator("resource_types")
    @classmethod
    def deduplicate_resource_types(
        cls, values: list[SemanticResourceType]
    ) -> list[SemanticResourceType]:
        """对传入的资源类型去重，避免重复发起同一类检索"""
        return list(dict.fromkeys(values))


class SemanticColumnRecallResult(BaseModel):
    """召回结果-字段：找到的表字段信息，Agent用来确定SQL可以使用哪些列"""
    t_name: str                  # 表名（如 "dim_date"）
    name: str                    # 字段名（如 "date_key"）
    type: str                    # Doris类型（如 "int(11)"）
    description: str             # 字段描述（如 "日期键，格式为 YYYYMMDD。"）
    alias: list[str]             # 别名（如 ["日期键"]）
    examples: list[Any]          # 样例值（如 [20260101, 20260102, …]）
    reference_t_name: str | None  # 外键指向的表，无引用为 None
    reference_c_name: str | None  # 外键指向的字段，无引用为 None
    inclusion_reasons: list[str]  # 命中理由（如 ["direct_match"]，枚举见下篇）
    rank_score: float | None      # 融合排序分（如 7.31），非命中带入时为 None


class SemanticMetricRecallResult(BaseModel):
    """召回结果-指标：找到指标，包含口径和依赖字段，Agent直接用来拼聚合SQL"""
    name: str         # 指标名（如 "页面浏览量"）
    description: str  # 口径（如 "页面访问事件行数，公式为 COUNT(page_view_id)。"）
    alias: list[str]  # 别名（如 ["PV", "浏览量", "访问量"]）
    # 依赖字段落点（如 dwd_traffic_page_view_di.page_view_id）
    relevant_columns: list[ColumnReference]
    rank_score: float  # 融合排序分（如 29.08）


class SemanticValueRecallResult(BaseModel):
    """召回结果-枚举取值：找到字段的合法枚举值，用于拼接SQL IN()条件"""
    value: str          # 枚举值（如 "朝阳乡"）
    t_name: str         # 所属表（如 "dim_geo_region_zip"）
    c_name: str         # 所属字段（如 "region_name"）
    rank_score: float   # 相关性分（如 11.64）


class SemanticTableContext(BaseModel):
    """命中字段所属表的附加信息，拼SQL的时候用来参考表角色、主键"""
    name: str         # 表名（如 "dim_date"）
    role: str         # 表角色：fact事实表 / dim维度表（如 "dim"）
    description: str  # 表描述（如 "公共日期维度，每个自然日期一行。"）
    primary_key_columns: list[str]  # 逻辑主键列（如 ["date_key"]）


class SemanticRecallFailure(BaseModel):
    """单条检索通道失败记录：记录哪一类资源、哪种检索方式、哪个关键词失败"""
    model_config = ConfigDict(frozen=True)

    resource_type: SemanticResourceType  # 失败的资源类（如 "column"）
    channel: Literal["fulltext", "vector"]  # 失败通道（如 "vector"）
    term: str | None  # 失败的检索词（如 "类目"），系统级失败为 None


class SemanticResourceRecallResponse(BaseModel):
    """
    召回接口最终返回给Agent的完整响应体
    一次性返回三类资源结果、表上下文；支持部分失败（partial）
    """
    status: Literal["success", "partial"]  # "success"全成 / "partial"部分通道失败
    terms: list[str]  # 回显请求词（如 ["类目", "下单金额"]）
    metrics: list[SemanticMetricRecallResult]    # 指标候选
    columns: list[SemanticColumnRecallResult]    # 字段候选
    values: list[SemanticValueRecallResult]      # 取值候选
    tables: list[SemanticTableContext]  # 命中字段对应的表信息
    failures: list[SemanticRecallFailure]  # 失败通道清单（partial 时非空）
    warnings: list[str]  # 警告（如 "向量服务不可用，已降级为纯全文检索"）
    truncated: bool  # True=达到上限，还有更多结果没返回

class InclusionReason(StrEnum):
    """
    字段进入召回上下文的六种引入原因（inclusion_reasons）
    用 StrEnum：成员可直接当字符串用，响应 JSON、给 Agent 的文本都不变；
    好处是调用点写错名字直接类型报错，而不是静默产出一个错误原因
    """
    # 检索直接命中字段（全文或向量都算）：用户要找的维度列——占 30 个名额
    DIRECT_MATCH = "direct_match"
    # 命中指标的 relevant_columns 指向的字段：指标口径需要——占 30 个名额
    METRIC_DEPENDENCY = "metric_dependency"
    # 命中取值所属的字段：值是主角、字段是它的出处——不占名额
    VALUE_OWNER = "value_owner"
    # 参与表上带 reference 的列：写 JOIN 的连接键——不占名额
    FOREIGN_KEY = "foreign_key"
    # 外键指向的对端列：被连接维表的键——不占名额
    REFERENCE_TARGET = "reference_target"
    # 参与表的主键列：去重与聚合的粒度——不占名额
    PRIMARY_KEY = "primary_key"

    @property
    def counts_toward_limit(self) -> bool:
        """30 个名额只数"用户要的"两类；其余补多少条都不挤掉命中字段"""
        return self in (InclusionReason.DIRECT_MATCH, InclusionReason.METRIC_DEPENDENCY)