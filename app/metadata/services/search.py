# 文件：app/metadata/services/search.py
"""确定性的元数据语义资源召回服务。"""

import asyncio
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, field
from typing import Literal, TypeVar

from loguru import logger

from app.metadata.models.catalog import (
    ColumnInfo,
    ColumnKey,
    MetricInfo,
    TableInfo,
    column_reference_key,
)
from app.metadata.models.search import (
    InclusionReason,
    SearchHit,
    SemanticColumnRecallResult,
    SemanticMetricRecallResult,
    SemanticRecallFailure,
    SemanticResourceRecallRequest,
    SemanticResourceRecallResponse,
    SemanticResourceType,
    SemanticTableContext,
    SemanticValueRecallResult,
)
from app.metadata.repositories.column_index import ColumnESRepo
from app.metadata.repositories.metric_index import MetricESRepo
from app.metadata.repositories.semantic_index import SemanticIndexRepo
from app.metadata.repositories.value_index import ValueESRepo
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.database.base import MetaBase

# RRF 的平滑常数，取 60 是论文经验值：分数 = 1/(60+排名)
# 1 名 0.0164、2 名 0.0161，差距很小，避免单个通道的排名主宰最终结果
_RRF_K = 60
# 索引层多召回几倍候选：融合要去重、要按目录过滤，得留出损失空间
_INDEX_SEARCH_LIMIT_MULTIPLIER = 3
# 直接命中 + 指标依赖的字段上限；主键、外键、引用目标不占名额
_MAX_RANKED_CONTEXT_COLUMNS = 30
# 每个字段带 3 个样例值，够模型认字面样子，再多就是浪费提示词
_COLUMN_EXAMPLE_LIMIT = 3
# 同时在途的 ES 查询数：检索词 × 通道 × 资源类型，不设上限会把连接池打满
_DEFAULT_INDEX_QUERY_CONCURRENCY = 8

# 字段/指标两路共用 _collect_semantic_matches：条目类型=ES 命中的元数据 ORM 实体
CandidateItemT = TypeVar("CandidateItemT", bound=MetaBase)
# 候选的去重键类型：字段路是 ("表","列") 元组，指标路是指标名字符串
CandidateKeyT = TypeVar("CandidateKeyT")
# _run_index_query 限流包装器的协程返回类型（如 list[SearchHit[...]]）
IndexResultT = TypeVar("IndexResultT")
# 取值候选的键 (表名, 列名, 值)：取值没有 ORM 实体，三元组直接当分数字典的键
ValueKey = tuple[str, str, str]


@dataclass(frozen=True, slots=True)
class SemanticCatalog:
    """语义召回使用的完整元数据目录。"""

    # 三个字典就是三张查找表，检索过程中不再回库
    # 例：columns 958 个，key 是 ("dim_category_info_zip","category_name") 这种二元组
    #     metrics 114 个，key 就是 "下单GMV" 这样的指标名
    #     tables 45 个，key 是表名
    tables: dict[str, TableInfo]
    columns: dict[ColumnKey, ColumnInfo]
    metrics: dict[str, MetricInfo]


@dataclass(slots=True)
class RecallContext:
    """单次语义召回的输入、目录和可变状态。"""

    # 检索入参（terms/resource_types/limit_per_type），整次召回只读不改
    request: SemanticResourceRecallRequest
    # 内存目录：ES 命中先过它这道白名单，补全的主键外键也从它查
    catalog: SemanticCatalog
    # 三类分数 dict 是融合的核心账本：一个候选被多个词/通道命中就累加 RRF 分。
    # 例：("dim_category_info_zip","category_name") 在"商品类目"下全文+向量各第 1 名
    #     → 0.0164 + 0.0164 = 0.0328；检索阶段只写分，装配阶段只读分
    column_scores: dict[ColumnKey, float] = field(default_factory=dict)
    # 指标分数同上，key 是指标名（如 "下单GMV"）
    metric_scores: dict[str, float] = field(default_factory=dict)
    # 取值分数同上，key 是 (表,列,值) 三元组
    value_scores: dict[ValueKey, float] = field(default_factory=dict)
    # 检索失败清单：非空 → 响应 status="partial"，清单原样返回给调用方
    failures: list[SemanticRecallFailure] = field(default_factory=list)
    # 运行提示（截断等）：装配和 _build_response 都往里写，直达响应 warnings 字段
    warnings: list[str] = field(default_factory=list)

    @property
    def search_limit(self) -> int:
        """计算索引层候选扩召数量。"""
        # 被谁调：recall_handler.search → SemanticResourceRecallService.recall → _retrieve，
        #         再由 _collect_semantic_matches（每个检索词、每个通道构造 ES 查询时读一次）
        #         和 _collect_value_matches（每个检索词读一次）取值；本方法每次召回被读 2×词数+词数次
        # 参数/返回：property，无入参；返回 int，= request.limit_per_type × _INDEX_SEARCH_LIMIT_MULTIPLIER(3)
        # 怎么做：一行乘法。索引层宽进（每词每通道向 ES 要 3 倍候选，给去重和目录过滤留损耗）、
        #         融合层窄出（_rank_candidates 最终只留 limit_per_type 条）
        # 例：limit_per_type=5 → 每个检索词每个通道向 ES 要 15 条，
        #     去重 + 补全之后最终只返回 5 条直接命中
        return self.request.limit_per_type * _INDEX_SEARCH_LIMIT_MULTIPLIER

    def record_backend_failure(
        self,
        backend_name: str,
        error: BaseException,
        *,
        resource_type: SemanticResourceType,
        channel: Literal["fulltext", "vector"],
        term: str | None = None,
    ) -> None:
        """记录检索失败范围并保留任务取消语义。"""
        # 被谁调：三处，每次失败调一次——
        #   _retrieve（向量生成整体失败，字段/指标两个通道各记一次）、
        #   _merge_hits（某个词的某通道查询整体失败，zip 对齐时逐词调）、
        #   _collect_value_matches（某个词的取值检索失败）；
        #   入口链路：recall_handler.search → Service.recall → _retrieve → 这里
        # 参数：
        #   backend_name: str —— 失败后端的显示名，来自调用点硬编码（"向量生成"/"字段全文"/
        #               "字段取值全文"等，_merge_hits 传"字段全文"/"字段向量"），进日志和失败范围串
        #   error: BaseException —— 捕获到的异常对象，来自 except 子句 / gather 的结果列表
        #   resource_type: SemanticResourceType —— "column"/"metric"/"value"，来自调用点，
        #               标明哪类资源受影响
        #   channel: Literal["fulltext", "vector"] —— 失败发生的通道，来自调用点
        #   term: str | None —— 失败的检索词，来自 request.terms；全文章道逐词失败时必传，
        #               向量生成失败影响整批词，传 None
        # 返回：None；副作用两处——打一条带堆栈的 warning 日志；
        #       往共享状态 context.failures 追加 SemanticRecallFailure（同 (资源,通道,词) 去重），
        #       failures 最终被 _build_response 读走决定 status 是 success 还是 partial
        # 怎么做：
        # 1. 不是 Exception 就直接 raise（CancelledError、KeyboardInterrupt 必须往上抛）
        # 2. 拼失败范围字符串：资源/通道/后端 [+ term]
        # 3. logger.opt(exception=...) 打一条带堆栈的 warning
        # 4. 造 SemanticRecallFailure，按 (资源, 通道, 检索词) 去重后追加
        # 入参例：backend_name="字段向量", error=ReadTimeout("..."), resource_type="column",
        #         channel="vector", term="商品类目"
        # 中间值例：failure_scope = "column/vector/字段向量, term=商品类目"
        # 只吞 Exception：CancelledError、KeyboardInterrupt 属于 BaseException，必须往上抛
        # 否则进程被取消时会被当成"检索失败"，继续跑完剩下的查询
        if not isinstance(error, Exception):
            raise error
        failure_scope = (
            f"{resource_type}/{channel}/{backend_name}, term={term}"
            if term is not None
            else f"{resource_type}/{channel}/{backend_name}"
        )
        logger.opt(exception=error).warning(f"语义召回后端失败: {failure_scope}")
        failure = SemanticRecallFailure(
            resource_type=resource_type,
            channel=channel,
            term=term,
        )
        # 同一个 (资源, 通道, 检索词) 失败多次只记一次，响应里不重复列
        if failure not in self.failures:
            self.failures.append(failure)


@dataclass(frozen=True, slots=True)
class RankedCandidates:
    """三类资源的融合排名结果：已排序、已截断、已归一化。"""

    # 每类是 (键, rank_score) 列表，键类型就是 RecallContext 三个分数 dict 的 key。
    # rank_score 不是权重，是归一化相关性分：原始 RRF 累加分 / 本类最高分，榜首恒为 1.0
    # 例：columns=[(("dwd_trade_order_detail_di","receivable_amount"), 1.0),
    #              (("dim_category_info_zip","category_name"), 0.9919)]
    columns: list[tuple[ColumnKey, float]]
    metrics: list[tuple[str, float]]
    values: list[tuple[ValueKey, float]]
    # 三类只要有一类因名额截断就为 True，最终写进响应 truncated
    truncated: bool


@dataclass(slots=True)
class ColumnContext:
    """待返回字段及其引入原因。"""

    info: ColumnInfo
    # 进上下文的原因，可多个：既被直接命中、又是指标依赖、还是主键时全部保留。
    # 用 StrEnum：调用点写错名字直接类型报错，而不是静默产出错误原因
    inclusion_reasons: list[InclusionReason]
    # 归一化相关性分（0~1，榜首恒 1.0），全类只有 direct_match 带分——
    # 指标依赖/取值归属/主键/外键都是补全拉进来的，没参与检索排名，保持 None
    rank_score: float | None = None


class ColumnContextBuilder:
    """合并候选字段，补充主键与直接外键引用，并构建表上下文。"""

    def __init__(
        self,
        catalog: SemanticCatalog,
        warnings: list[str],
    ) -> None:
        """初始化语义目录、告警集合和字段上下文缓存。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response 里
        #         ColumnContextBuilder(context.catalog, context.warnings) 创建；每次召回一次
        # 参数：
        #   catalog: SemanticCatalog —— 只读元数据目录，来自 RecallContext.catalog
        #           （providers.build_semantic_resource_recall_service 启动时从 PG 全量读出）
        #   warnings: list[str] —— RecallContext.warnings 的引用（不是拷贝），写进去
        #           最终进响应的 warnings 字段
        # 返回：None；初始化四个实例状态：_catalog、_warnings、_contexts（按 (表,字段) 去重的
        #       字段上下文，后续所有补全步骤往里写）、_ranked_context_count（名额计数）与
        #       _truncated（截断标志）
        # 怎么做：只做状态初始化，不做任何检索；_contexts 是本类三步补全的共享工作区，
        #         build 的三个 _add_* 步骤都读写它
        # 例：_contexts 跑完长这样
        #   {("dwd_trade_order_detail_di","receivable_amount"): ColumnContext(
        #        info=ColumnInfo(...), inclusion_reasons=["direct_match","metric_dependency"], rank_score=1.0)}
        self._catalog = catalog
        self._warnings = warnings
        self._contexts: dict[ColumnKey, ColumnContext] = {}
        # 只统计"占名额"的字段（直接命中 + 指标依赖），30 条封顶
        self._ranked_context_count = 0
        # 一旦因名额满而丢弃过字段，就置真，最后写进 warnings 和 truncated
        self._truncated = False

    def build(
        self,
        ranked: RankedCandidates,
    ) -> tuple[
        list[SemanticColumnRecallResult],
        list[SemanticTableContext],
        bool,
    ]:
        """依次合并候选、补充直接外键和主键，再构建字段与表响应。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response；
        #         _build_response 在 _rank_context 排出三类候选后 new 一个本类并调 build，
        #         每次召回一次
        # 参数：
        #   ranked: RankedCandidates —— _rank_context 的产出，三类候选的融合排名结果：
        #           columns=[((表,字段), 归一化分)], metrics=[(指标名, 分)],
        #           values=[((表,字段,取值), 分)]，各自已按 limit_per_type 截断；
        #           truncated 表示三类排名是否发生过截断
        # 返回：(字段结果列表, 表上下文列表, 是否截断)。
        #       字段结果带 inclusion_reasons，模型靠它区分"用户要的"（direct_match）和
        #       "写 SQL 用的"（metric_dependency/foreign_key/primary_key）
        # 怎么做（三步共享 _contexts，每步读上一步的产出再追加）：
        #   1. _add_ranked_resources：三类检索结果写入 _contexts，此时参与表=命中字段所在表
        #   2. _add_foreign_key_context：读参与表补外键+对端键，维表被拉进来，参与表变多
        #   3. _add_primary_keys：再读参与表（已含维表）补主键——维表主键来自这一步
        #   顺序不能换：名额只数第 1 步的字段，先跑 2/3 会把命中字段挤出去
        #   4. 截断过就补一条 warning
        #   5. 分别转成字段响应、表上下文，连同 truncated 一起返回
        # 入参例：ranked.columns = [(("dwd_trade_order_detail_di","receivable_amount"), 1.0),
        #                          (("dim_category_info_zip","category_name"), 0.9919)]
        # 返回例：(2 条 SemanticColumnRecallResult, 2 条 SemanticTableContext, True)
        self._add_ranked_resources(ranked)
        self._add_foreign_key_context()
        self._add_primary_keys()
        if self._truncated:
            self._warnings.append(
                "排序后的字段上下文已截断，最多保留 "
                f"{_MAX_RANKED_CONTEXT_COLUMNS} 个资源"
            )
        return (
            self._build_column_results(),
            self._build_table_contexts(),
            self._truncated,
        )

    def _add_ranked_resources(self, ranked: RankedCandidates) -> None:
        """添加直接字段、指标依赖字段和值所属字段。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response →
        #         ColumnContextBuilder.build 的第 1 步；每次召回一次
        # 参数：
        #   ranked: RankedCandidates —— build 收到的同一个融合排名对象；
        #           三类候选只在这里被翻译成"带原因的字段"
        # 返回：None；逐条调 _add_column 往共享状态 _contexts 写字段上下文，
        #       DIRECT_MATCH/METRIC_DEPENDENCY 还会推高 _ranked_context_count
        # 怎么做：原因不是推断出来的，是"key 从哪个列表来"结构决定的——
        #   ranked.columns 的 key 必然被字段索引命中 → DIRECT_MATCH
        #   ranked.metrics 的 key 必然是命中的指标（指标不是字段）→ 查 relevant_columns → METRIC_DEPENDENCY
        #   ranked.values 的 key 必然是命中的取值（三元组）→ 其属主字段 → VALUE_OWNER
        #   占不占名额由原因自己的 counts_toward_limit 属性决定，本方法不再传布尔
        # 1. 直接命中：占名额，带上归一化分数
        # 2. 指标依赖：占名额，不带分数（它没被检索命中，只是口径需要）
        # 3. 取值所属字段：不占名额，后面还有 index_values 口径要校验
        # 例（直接命中）：key=("dim_category_info_zip","category_name") rank_score=0.9919
        #     → inclusion_reasons=[InclusionReason.DIRECT_MATCH]
        # 指标命中了，它口径里用到的字段必须一起给出，否则模型知道"下单GMV"却写不出 SQL
        # 例：下单GMV 的 relevant_columns = [biz_date, receivable_amount]
        #     → 两个字段各补一条 METRIC_DEPENDENCY；receivable_amount 若已被直接命中，
        #       只追加原因，变成 [DIRECT_MATCH, METRIC_DEPENDENCY]
        # 取值命中的字段：说明用户提到的这个值出自哪个字段，但不占截断名额
        # 例：("dim_page_info","page_type","类目") → 补 (dim_page_info, page_type) 标 VALUE_OWNER
        for key, rank_score in ranked.columns:
            self._add_column(key, InclusionReason.DIRECT_MATCH, rank_score)
        # 指标命中了，它口径里用到的字段必须一起给出，否则模型知道"下单GMV"却写不出 SQL
        # 例：下单GMV 的 relevant_columns = [biz_date, receivable_amount]
        #     → 两个字段各补一条 METRIC_DEPENDENCY；receivable_amount 若已被直接命中，
        #       只追加原因，变成 [DIRECT_MATCH, METRIC_DEPENDENCY]
        for metric_name, _ in ranked.metrics:
            for reference in self._catalog.metrics[metric_name].relevant_columns:
                self._add_column(
                    column_reference_key(reference),
                    InclusionReason.METRIC_DEPENDENCY,
                )
        # 取值命中的字段：说明用户提到的这个值出自哪个字段，但不占截断名额
        # 名额由 VALUE_OWNER.counts_toward_limit=False 决定，这里不再传布尔
        # 例：("dim_page_info","page_type","类目") → 补 (dim_page_info, page_type) 标 VALUE_OWNER
        for (t_name, c_name, _), _ in ranked.values:
            self._add_column(
                (t_name, c_name),
                InclusionReason.VALUE_OWNER,
            )

    def _add_foreign_key_context(self) -> None:
        """补充参与表的外键及其直接引用目标，不递归展开。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response →
        #         ColumnContextBuilder.build 的第 2 步；每次召回一次。
        #         读第 1 步 _add_ranked_resources 写出的 _contexts（经 _participating_tables）
        # 参数：无（数据全部来自实例状态 _catalog 与 _contexts）
        # 返回：None；往共享状态 _contexts 追加 foreign_key / reference_target 两类字段上下文，
        #       维表因此被拉进参与表集合（都不占名额，_ranked_context_count 不变）
        # 怎么做：取参与表 → 按 (表,字段) 排序遍历目录里这些表的字段 → 有 reference 就补两条；
        #       目标字段加入 _contexts 后，第 3 步 _add_primary_keys 才能给维表补主键
        # 例：dim_user_info_zip.register_channel_code → (dim_channel_info, channel_code)
        #     补进来两条：源字段标 foreign_key，目标字段标 reference_target，都不占名额
        # 只补一层：事实表的 date_key → dim_date.date_key
        # 递归展开会顺着链路把整个星型模型拉进来，上下文直接爆炸
        participating_tables = self._participating_tables()
        for column in sorted(
            (
                column_info
                for column_info in self._catalog.columns.values()
                if column_info.t_name in participating_tables
            ),
            key=lambda column_info: (column_info.t_name, column_info.name),
        ):
            target_table = column.reference_t_name
            target_column = column.reference_c_name
            if not target_table or not target_column:
                continue
            self._add_column(
                (column.t_name, column.name),
                InclusionReason.FOREIGN_KEY,
            )
            self._add_column(
                (target_table, target_column),
                InclusionReason.REFERENCE_TARGET,
            )

    def _add_primary_keys(self) -> None:
        """为参与结果的表补充主键字段。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response →
        #         ColumnContextBuilder.build 的第 3 步；每次召回一次。
        #         读第 2 步之后扩大了的参与表集合（维表在 _add_foreign_key_context 里被拉进来，
        #         它的主键从这一步才补上）
        # 参数：无（数据来自实例状态：_contexts 算参与表，_catalog 查主键列）
        # 返回：None；往共享状态 _contexts 追加 primary_key 类字段上下文，不占名额
        # 怎么做：参与表按名排序 → 查目录拿 primary_key_columns → 逐列 _add_column
        # 例：dim_category_info_zip 的 primary_key_columns=["category_sk"]
        #     → 补一条 (dim_category_info_zip, category_sk)，不占名额
        # 主键是写 JOIN 和去重的基础，每张参与表都补齐
        for t_name in sorted(self._participating_tables()):
            table_info = self._catalog.tables.get(t_name)
            if table_info is None:
                continue
            for primary_key in table_info.primary_key_columns:
                self._add_column(
                    (t_name, primary_key),
                    InclusionReason.PRIMARY_KEY,
                )

    def _add_column(
        self,
        key: ColumnKey,
        inclusion_reason: InclusionReason,
        rank_score: float | None = None,
    ) -> None:
        """新增字段或合并原因，仅直接命中及指标依赖占用截断名额。"""
        # 被谁调：ColumnContextBuilder 内部所有补全动作的唯一入口，六类原因各有一处——
        #   _add_ranked_resources（DIRECT_MATCH/METRIC_DEPENDENCY/VALUE_OWNER）、
        #   _add_foreign_key_context（FOREIGN_KEY 和 REFERENCE_TARGET 各一条）、
        #   _add_primary_keys（PRIMARY_KEY）；每次补一个字段调一次
        # 参数：
        #   key: ColumnKey —— (表名, 字段名) 二元组，来自三类排名结果 / 目录外键字段 / 表主键列
        #   inclusion_reason: InclusionReason —— 引入原因，六选一的枚举成员；
        #               换枚举而不是裸字符串：调用点写错名字直接类型报错，而不是静默产出错误原因
        #   rank_score: float | None —— 归一化分，只在 DIRECT_MATCH 时由 ranked.columns 带入，
        #               其余原因一律不传（字段没被检索命中，没有分数）
        # 返回：None；写共享状态 _contexts，必要时推高 _ranked_context_count、置 _truncated
        # 怎么做：占不占名额由 inclusion_reason.counts_toward_limit 决定（枚举上的属性：
        #         DIRECT_MATCH / METRIC_DEPENDENCY 为真，其余四类为假），
        #         "30 个名额只算前两类"的规则收在枚举里，调用方想传错都没门
        # 1. 目录里查不到 → 直接 return（ES 可能留着旧文档）
        # 2. 已存在 → 只补 inclusion_reasons，不覆盖分数、不重复计数
        # 3. 要占名额且已满 30 → 置 _truncated 后 return
        # 4. 新建 ColumnContext，占名额才 +1
        # 入参例：key=("dim_category_info_zip","category_name")，
        #         inclusion_reason=InclusionReason.DIRECT_MATCH，rank_score=0.9919
        # 三种结局：
        #   目录没有 → {"dim_category_info_zip","old_column"} 查不到，丢弃
        #   已存在   → 原因从 [DIRECT_MATCH] 变 [DIRECT_MATCH, VALUE_OWNER]
        #   名额满   → 丢弃并置 _truncated=True，响应里 truncated=true
        column_info = self._catalog.columns.get(key)
        # 目录里没有的 key 直接丢：ES 里可能还留着上一版目录的旧文档
        if column_info is None:
            return
        existing = self._contexts.get(key)
        if existing is not None:
            # 已存在就只补原因，不覆盖 rank_score，也不重复占名额
            if inclusion_reason not in existing.inclusion_reasons:
                existing.inclusion_reasons.append(inclusion_reason)
            return
        if (
            inclusion_reason.counts_toward_limit
            and self._ranked_context_count >= _MAX_RANKED_CONTEXT_COLUMNS
        ):
            self._truncated = True
            return
        self._contexts[key] = ColumnContext(
            info=column_info,
            inclusion_reasons=[inclusion_reason],
            rank_score=rank_score,
        )
        if inclusion_reason.counts_toward_limit:
            self._ranked_context_count += 1

    def _participating_tables(self) -> set[str]:
        """返回当前字段上下文涉及的表。"""
        # 被谁调：ColumnContextBuilder 内三处——_add_foreign_key_context（算外键遍历范围）、
        #         _add_primary_keys（算补主键的表）、_build_table_contexts（算响应里的表）；
        #         每处各调一次，三个时点的返回值不同——越晚调集合越大（第 2 步会把维表拉进来）
        # 参数/返回：无入参；返回 set[str]，从共享状态 _contexts 的 key 现场推出来
        # 怎么做：一行集合推导式，对 _contexts 的每个 (表名, 字段名) key 取表名去重；
        #         它是 build 三步之间传递"参与表"这个状态的唯一通道
        # 例：_contexts 的 key 来自 2 张表
        #     {("dwd_trade_order_detail_di","receivable_amount"),
        #      ("dwd_trade_order_detail_di","biz_date"),
        #      ("dim_category_info_zip","category_name")}
        #     → 返回 {"dwd_trade_order_detail_di", "dim_category_info_zip"}
        return {t_name for t_name, _ in self._contexts}

    def _build_column_results(self) -> list[SemanticColumnRecallResult]:
        """将字段上下文转换为响应模型。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response →
        #         ColumnContextBuilder.build 最后一步取返回值；每次召回一次
        # 参数/返回：无入参；返回 list[SemanticColumnRecallResult]，
        #       从共享状态 _contexts 逐条拷贝而来，插入顺序 = 三步补全的写入顺序
        # 怎么做：遍历 _contexts → 逐字段拷到响应模型 → 样例只截前 3；
        #       inclusion_reasons 和 rank_score 原样带出，是模型区分"用户要的/写 SQL 用的"依据
        # 例：ColumnInfo.examples 原有 10 个 ["乳胶床垫","出行装备","实木床",...]
        #     响应里只剩 3 个；rank_score=0.9919 原样带出
        results: list[SemanticColumnRecallResult] = []
        for context in self._contexts.values():
            column_info = context.info
            results.append(
                SemanticColumnRecallResult(
                    t_name=column_info.t_name,
                    name=column_info.name,
                    type=column_info.type,
                    description=column_info.description,
                    alias=column_info.alias,
                    # 样例只截前 3 个：元数据存 10 个，给模型看 3 个足够
                    examples=column_info.examples[:_COLUMN_EXAMPLE_LIMIT],
                    reference_t_name=column_info.reference_t_name,
                    reference_c_name=column_info.reference_c_name,
                    inclusion_reasons=context.inclusion_reasons,
                    rank_score=context.rank_score,
                )
            )
        return results

    def _build_table_contexts(self) -> list[SemanticTableContext]:
        """根据最终字段集合构建表上下文。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response →
        #         ColumnContextBuilder.build 最后一步取返回值；每次召回一次。
        #         读的是第 3 步补全完成后的 _participating_tables()（含维表，表最全）
        # 参数/返回：无入参；返回 list[SemanticTableContext]，按表名字典序排列，
        #       每张带 role（fact/dim）、description、primary_key_columns
        # 怎么做：参与表按名排序 → 查目录（查不到的表跳过，不凭空造）→ 转成表上下文；
        #       模型靠它知道"这次查询牵涉哪些表、各自是事实表还是维表"
        # 例：{"dwd_trade_order_detail_di","dim_category_info_zip"}
        #     → [SemanticTableContext(name="dim_category_info_zip", role="dim",
        #                             primary_key_columns=["category_sk"], ...),
        #        SemanticTableContext(name="dwd_trade_order_detail_di", role="fact",
        #                             primary_key_columns=["order_detail_id"], ...)]
        return [
            SemanticTableContext(
                name=table_info.name,
                role=table_info.role,
                description=table_info.description,
                primary_key_columns=table_info.primary_key_columns,
            )
            for t_name in sorted(self._participating_tables())
            if (table_info := self._catalog.tables.get(t_name)) is not None
        ]


class SemanticResourceRecallService:
    """聚合元数据、语义索引和字段值索引。"""

    def __init__(
        self,
        embedding_client: EmbeddingClient,
        column_repo: ColumnESRepo,
        metric_repo: MetricESRepo,
        value_repo: ValueESRepo,
        catalog: SemanticCatalog,
        max_concurrent_index_queries: int = _DEFAULT_INDEX_QUERY_CONCURRENCY,
    ) -> None:
        """初始化元数据语义资源召回服务。"""
        # 被谁调：recall_handler.search → providers.build_semantic_resource_recall_service
        #         里 new 出来；每次检索请求都重建一次（目录每次重读，见 providers 注释）
        # 参数：
        #   embedding_client: EmbeddingClient —— 向量模型客户端，来自 cfg.embedding 装配
        #   column_repo / metric_repo / value_repo —— 三类 ES 仓储，providers 里各 new 一个、
        #               共用同一个 AsyncElasticsearch 客户端
        #   catalog: SemanticCatalog —— 全量目录，providers 刚从 PG 读出并摊成三个 dict
        #   max_concurrent_index_queries: int —— 同时在途 ES 查询上限，默认 8
        # 返回：None；持有六个依赖 + 建一个 asyncio.Semaphore 实例状态
        # 怎么做：只存依赖、建信号量，服务本身不建任何连接；
        #       信号量按实例维度限流，限制的是一次召回内部的并发，不跨请求排队
        # 例：max_concurrent_index_queries=8 → 一次召回里最多 8 条 ES 查询同时在途
        #     terms 2 个 × 2 通道 = 4 个协程，不会触发限流；
        #     terms 5 个 × 2 通道 × 字段/指标 = 20 个协程，就得分批进
        self._embedding_client = embedding_client
        self._column_repo = column_repo
        self._metric_repo = metric_repo
        self._value_repo = value_repo
        self._catalog = catalog
        # 信号量按实例维度限流：限制的是一次召回内部的并发，不跨请求排队
        self._index_query_semaphore = asyncio.Semaphore(max_concurrent_index_queries)

    async def recall(
        self,
        request: SemanticResourceRecallRequest,
    ) -> SemanticResourceRecallResponse:
        """按完整目录检索并构建响应。"""
        # 被谁调：recall_handler.search（HTTP 层语义召回工具的唯一入口）每次检索调一次；
        #       本方法是服务对外的第一步，后面所有 _collect_* / _build_* 都从它发起
        # 参数：
        #   request: SemanticResourceRecallRequest —— 检索请求，来自工具层：
        #           terms（检索词列表）、resource_types（要哪几类资源）、limit_per_type（每类上限）
        # 返回：SemanticResourceRecallResponse —— status( success/partial )、terms、
        #       metrics、columns、values、tables、failures、warnings、truncated
        # 怎么做（三步，前一步的产出喂给后一步）：
        #   1. 造本次请求的 RecallContext：request + 全量目录 + 五个空共享容器（分数/失败/告警）
        #   2. _retrieve(context)：检索并把命中分数累加进 context 的三个 *_scores
        #   3. _build_response(context)：读分数排名、补全字段、组装响应
        # 例：terms=["商品类目","下单金额"]，limit_per_type=5
        #     → 5 条指标 + 75 条字段（5 直接命中 + 70 补充）+ 5 条取值 + 2 张表
        context = RecallContext(request=request, catalog=self._catalog)
        await self._retrieve(context)
        return self._build_response(context)

    async def _retrieve(self, context: RecallContext) -> None:
        """按资源选择检索，共享一次查询向量生成。"""
        # 被谁调：recall_handler.search → Service.recall 的第 2 步；每次召回一次。
        #         它再按资源类型分派：_collect_column_matches → _collect_metric_matches →
        #         _collect_value_matches
        # 参数：
        #   context: RecallContext —— recall 建好的本次请求上下文；本方法读写它的
        #           request（词/资源类型）、catalog（判断能不能检）、failures（经
        #           record_backend_failure 记失败），分数容器由下游 _collect_* 写
        # 返回：None；检索产出的分数全部落在 context.column_scores / metric_scores / value_scores
        # 怎么做：
        # 1. 先看请求要哪几类资源、目录里有没有相应的东西
        # 2. 字段或指标要检 → 检索词一次性批量转向量（两条路共用）
        # 3. 向量生成失败 → 只记 failure，全文章道照跑
        # 4. 字段 → 指标 → 取值，按序收集
        # 例：terms 2 个 → embeddings 返回 2 条 1024 维向量，
        #     字段检索和指标检索用的就是同一批，模型只调一次
        # 先用目录判断能不能检：目录里没有字段就完全不用发请求
        search_columns = "column" in context.request.resource_types and bool(
            context.catalog.columns
        )
        search_metrics = "metric" in context.request.resource_types and bool(
            context.catalog.metrics
        )
        embeddings: list[list[float]] | None = None
        if search_columns or search_metrics:
            try:
                # 所有检索词一次批量向量化：字段和指标共用同一批向量，不重复调模型
                embeddings = await self._embedding_client.aembed_documents(
                    context.request.terms
                )
            except Exception as exc:  # noqa: BLE001
                # 向量服务挂了不影响全文检索：记下两条失败，继续走后面
                if search_columns:
                    context.record_backend_failure(
                        "向量生成", exc, resource_type="column", channel="vector"
                    )
                if search_metrics:
                    context.record_backend_failure(
                        "向量生成", exc, resource_type="metric", channel="vector"
                    )
        if search_columns:
            await self._collect_column_matches(context, embeddings)
        if search_metrics:
            await self._collect_metric_matches(context, embeddings)
        # 取值检索不需要向量，但同样要有目录才有意义
        if "value" in context.request.resource_types and context.catalog.columns:
            await self._collect_value_matches(context)

    async def _collect_column_matches(
        self,
        context: RecallContext,
        embeddings: list[list[float]] | None,
    ) -> None:
        """收集并融合字段的全文和向量命中。"""
        # 被谁调：recall_handler.search → Service.recall → _retrieve 的字段分支；
        #         请求含 "column" 且目录有字段才进来，每次召回至多一次
        # 参数：
        #   context: RecallContext —— recall 建的共享上下文；catalog.columns 当白名单，
        #           column_scores 收分数
        #   embeddings: list[list[float]] | None —— _retrieve 批量生成的检索词向量，
        #           与 request.terms 一一对应；向量生成失败时为 None（全文章道照跑）
        # 返回：None；分数写入共享状态 context.column_scores（key=(表,字段)，值=RRF 累加分）
        # 怎么做：薄适配——把字段通道的三个差异点（repo、白名单、key 取法）备齐，
        #       转调通用通道 _collect_semantic_matches；字段与指标的全部差异都在这份参数里
        # 例：catalog_keys = 958 个 ("表","字段") 元组组成的 frozenset
        #     key_of(ColumnInfo(t_name="dim_date", name="date_key")) → ("dim_date","date_key")
        await self._collect_semantic_matches(
            context,
            embeddings,
            self._column_repo,
            resource_type="column",
            # 白名单就是整份目录：ES 里可能留着旧文档，用目录当权威口径过滤一遍
            catalog_keys=frozenset(context.catalog.columns),
            scores=context.column_scores,
            key_of=lambda item: (item.t_name, item.name),
            backend_name="字段",
        )

    async def _collect_metric_matches(
        self,
        context: RecallContext,
        embeddings: list[list[float]] | None,
    ) -> None:
        """收集并融合指标的全文和向量命中。"""
        # 被谁调：recall_handler.search → Service.recall → _retrieve 的指标分支；
        #         请求含 "metric" 且目录有指标才进来，每次召回至多一次
        # 参数：
        #   context: RecallContext —— catalog.metrics 当白名单，metric_scores 收分数
        #   embeddings: list[list[float]] | None —— _retrieve 批量生成的检索词向量（与字段共用一批）
        # 返回：None；分数写入共享状态 context.metric_scores（key=指标名，值=RRF 累加分）
        # 怎么做：和 _collect_column_matches 一样是参数准备，转调 _collect_semantic_matches；
        #       和字段唯一的不同：白名单是 114 个指标名，key 就是指标名本身
        # 例：catalog_keys = frozenset({"下单GMV","净支付金额",...})
        #     key_of(MetricInfo(name="下单GMV")) → "下单GMV"
        await self._collect_semantic_matches(
            context,
            embeddings,
            self._metric_repo,
            resource_type="metric",
            catalog_keys=frozenset(context.catalog.metrics),
            scores=context.metric_scores,
            key_of=lambda item: item.name,
            backend_name="指标",
        )

    async def _collect_semantic_matches(
        self,
        context: RecallContext,
        embeddings: list[list[float]] | None,
        repo: SemanticIndexRepo[CandidateItemT, CandidateKeyT],
        *,
        resource_type: Literal["column", "metric"],
        catalog_keys: frozenset[CandidateKeyT],
        scores: dict[CandidateKeyT, float],
        key_of: Callable[[CandidateItemT], CandidateKeyT],
        backend_name: str,
    ) -> None:
        """共用批量查询与排名融合，各通道失败独立记录。"""
        # 被谁调：_collect_column_matches / _collect_metric_matches 各调一次（字段、指标
        #         各传一份差异参数）；链路 recall_handler.search → Service.recall →
        #         _retrieve → _collect_*_matches → 这里
        # 参数：
        #   context: RecallContext —— 读 request.terms 与 search_limit；failures 经
        #           record_backend_failure 写；scores 参数指向 context 的某个分数容器
        #   embeddings: list[list[float]] | None —— 检索词向量，_retrieve 批量生成；
        #           vector 通道按它展开查询，None 则跳过 vector 通道
        #   repo: SemanticIndexRepo —— 被检索的 ES 仓储，来自 self._column_repo 或 _metric_repo
        #   resource_type: Literal["column", "metric"] —— 失败记录里标资源类别，来自调用点
        #   catalog_keys: frozenset —— 目录白名单，来自 context.catalog 的对应字典；
        #           传给 repo 做服务端过滤 + _merge_hits 做客户端过滤
        #   scores: dict —— 累加分数的共享容器（context.column_scores 或 metric_scores）
        #   key_of: Callable —— 从命中对象取候选 key，字段是 (t_name, name)、指标是 name
        #   backend_name: str —— 失败日志用后端名（"字段"/"指标"，拼接"全文"/"向量"后传下）
        # 返回：None；分数经 _merge_hits → _add_candidate_score 累加进 scores
        # 怎么做：
        # 1. 两轮循环：先 fulltext、后 vector，两通道互不影响
        # 2. 每轮按检索词生成 N 个协程（词 × 1 条查询），limit 用 context.search_limit（3 倍扩召）
        # 3. gather(return_exceptions=True) 并发执行，每条查询过 _run_index_query 限流，
        #    失败留在结果列表里
        # 4. 交给 _merge_hits 过滤 + 去重 + 累加 RRF 分
        # 例：terms=["商品类目","下单金额"] → operations 2 个协程
        #     → results = [[SearchHit(category_name, 8.42), ...],   ← "商品类目"的命中
        #                  [SearchHit(receivable_amount, 7.9), ...]] ← "下单金额"的命中
        # 两条通道分开跑，一条挂了另一条的结果照样有效
        for channel in ("fulltext", "vector"):
            if channel == "fulltext":
                # 每个检索词一个查询，全部并发
                operations = [
                    repo.search_text_hits(
                        term, catalog_keys=catalog_keys, limit=context.search_limit
                    )
                    for term in context.request.terms
                ]
            elif embeddings is not None:
                # 向量批次与 terms 一一对应，顺序必须一致
                operations = [
                    repo.search_vector_hits(
                        embedding, catalog_keys=catalog_keys, limit=context.search_limit
                    )
                    for embedding in embeddings
                ]
            else:
                # 向量生成失败，这一通道整体跳过（失败已在 _retrieve 里记录）
                continue
            # return_exceptions=True：单个查询失败不中断其它查询，错误留在结果列表里
            results = await asyncio.gather(
                *(self._run_index_query(operation) for operation in operations),
                return_exceptions=True,
            )
            self._merge_hits(
                context,
                results,
                resource_type=resource_type,
                catalog_keys=catalog_keys,
                scores=scores,
                key_of=key_of,
                backend_name=backend_name
                + ("全文" if channel == "fulltext" else "向量"),
                match_type=channel,
            )

    async def _collect_value_matches(
        self,
        context: RecallContext,
    ) -> None:
        """检索字段取值，并按各检索词的排名累加融合分数。"""
        # 被谁调：recall_handler.search → Service.recall → _retrieve 的取值分支；
        #         请求含 "value" 且目录有字段才进来（取值不需要向量，只走全文），每次召回一次
        # 参数：
        #   context: RecallContext —— 读 request.terms / search_limit / catalog.columns；
        #           分数写进共享状态 context.value_scores，失败经 record_backend_failure 写 failures
        # 返回：None；value_scores 的 key=(表, 字段, 取值)，值=按排名累加的 RRF 分
        # 怎么做：
        # 1. 白名单用整份目录的 (表,字段) 集合
        # 2. 每个检索词一个取值检索协程，并发执行（每条过 _run_index_query 限流）
        # 3. 按词对齐结果，失败记 failure
        # 4. 逐条命中判两道关：字段在目录里、且 index_values=true
        # 5. 过关的按排名累加 1/(60+rank)（调 _add_candidate_score）
        # 例：term="商品类目"，第 1 名 (dim_category_info_zip, category_name, "手机")
        #     → value_scores[(...,"手机")] += 1/61 = 0.016393
        #     第 2 名"手机维修" → += 1/62 = 0.016129
        # 白名单例：catalog_columns 含 958 个 key，ES 里属于已下线字段的取值会被过滤掉
        catalog_columns = frozenset(context.catalog.columns)
        results = await asyncio.gather(
            *(
                self._run_index_query(
                    self._value_repo.search_hits(
                        term,
                        catalog_columns=catalog_columns,
                        limit=context.search_limit,
                    )
                )
                for term in context.request.terms
            ),
            return_exceptions=True,
        )
        for term, result in zip(context.request.terms, results, strict=True):
            if isinstance(result, BaseException):
                context.record_backend_failure(
                    "字段取值全文",
                    result,
                    resource_type="value",
                    channel="fulltext",
                    term=term,
                )
                continue
            for rank, hit in enumerate(result, start=1):
                column_key = (hit.item.t_name, hit.item.c_name)
                column_info = context.catalog.columns.get(column_key)
                # 只认目录里标了 index_values 的字段：没标说明这个字段的取值不该被检索
                if column_info is None or not column_info.index_values:
                    continue
                key = (hit.item.t_name, hit.item.c_name, hit.item.value)
                self._add_candidate_score(
                    context.value_scores,
                    key,
                    rank,
                )

    async def _run_index_query(
        self,
        operation: Awaitable[IndexResultT],
    ) -> IndexResultT:
        """限制当前服务实例的索引查询并发量。"""
        # 被谁调：_collect_semantic_matches（字段/指标的每条 ES 查询包一层）和
        #         _collect_value_matches（每个词的取值查询包一层）；一次召回内
        #         被调 (词数 × 通道数 × 资源类型) 次
        # 参数：
        #   operation: Awaitable[IndexResultT] —— 一条 ES 查询协程，来自调用点的
        #           repo.search_text_hits / search_vector_hits / value_repo.search_hits
        # 返回：IndexResultT —— 查询结果原样透传（list[SearchHit]），本方法不改内容
        # 怎么做：一行 async with——信号量在 __init__ 按实例创建，进不去就挂起排队
        # 用法：所有 ES 查询都包一层
        # 例：限 8，第 9 个协程进到 async with 就挂起，等前面某个查询结束再放行
        # 目的不是提速，是防止 terms 多时一次压满 ES 连接池
        async with self._index_query_semaphore:
            return await operation

    def _merge_hits(
        self,
        context: RecallContext,
        results: list[list[SearchHit[CandidateItemT]] | BaseException],
        *,
        resource_type: Literal["column", "metric"],
        catalog_keys: Collection[CandidateKeyT],
        scores: dict[CandidateKeyT, float],
        key_of: Callable[[CandidateItemT], CandidateKeyT],
        backend_name: str,
        match_type: Literal["fulltext", "vector"],
    ) -> None:
        """按目录过滤命中，每个检索词内去重后按原始排名累加分数。"""
        # 被谁调：recall_handler.search → Service.recall → _retrieve →
        #         _collect_semantic_matches 每个通道调一次（字段全文/字段向量/指标全文/
        #         指标向量，共至多 4 次）；每次把一个通道全部检索词的结果交给它
        # 参数：
        #   context: RecallContext —— 读 request.terms 做对齐；失败经
        #           record_backend_failure 写 context.failures
        #   results: list[list[SearchHit] | BaseException] —— gather 的产出，
        #           与 request.terms 严格等长对齐；某词查询失败的位置是异常对象
        #   resource_type: Literal["column", "metric"] —— 失败记录里的资源类别，来自调用点
        #   catalog_keys: Collection —— 目录白名单，来自 context.catalog；不在名单的命中丢弃
        #   scores: dict —— 共享分数容器（context.column_scores 或 metric_scores），
        #           经 _add_candidate_score 累加
        #   key_of: Callable —— 命中对象 → 候选 key，来自 _collect_*_matches 的参数转发
        #   backend_name: str —— 失败日志用后端名（如"字段全文"），来自 _collect_semantic_matches 拼接
        #   match_type: Literal["fulltext", "vector"] —— 本轮通道，来自循环变量
        # 返回：None
        # 怎么做：
        # 1. terms 与 results 一一对齐
        # 2. 某个词整体失败 → 记 failure，跳下一个词
        # 3. 词内遍历命中：不在目录里 → 丢；本词内已出现过 → 丢
        # 4. 每个 key 只按它在本词里的最好排名加一次分（调 _add_candidate_score）
        # 例：category_name 在字段索引里有 4 条文档（name / description / 2 个 alias），
        #     查"商品类目"时 4 条全中，rank 分别为 1、3、5、7
        #     → seen_keys 挡住后 3 条，只按 rank=1 加 1/61 = 0.016393
        #     （如果不去重，这个字段一次就吃到 1/61+1/63+1/65+1/67，排名会被文档数量左右）
        # zip(strict=True)：terms 与 results 必须等长，长度不一致立即报错而不是错位打分
        for term, result in zip(context.request.terms, results, strict=True):
            if isinstance(result, BaseException):
                context.record_backend_failure(
                    backend_name,
                    result,
                    resource_type=resource_type,
                    channel=match_type,
                    term=term,
                )
                continue
            # 幽灵字段混进 scores → 参与 RRF 排名 → 占掉 top 名额，
            # 把真正有效的候选挤出去 → 最后 _add_column 拿 catalog 一查没有、
            # 又丢弃——白忙一场还劣化了结果。在累加分之前拦掉，脏数据连排名的资格都没有。
            seen_keys: set[CandidateKeyT] = set()
            # 本通道的"已加分名单"，循环开始前是空集 set()
            # （注意：每个通道各自一个 seen_keys，跨通道不去重——去重靠后面 RRF 融合）

            for rank, hit in enumerate(result, start=1):
            # 给结果编名次：① rank=1、② rank=2、③ rank=3、④ rank=4
            # RRF 分就是按名次算的：名次越靠前分越高

                key = key_of(hit.item)
                # hit.item 是完整档案（几百字节），key_of 把它压成身份坐标
                # 例：① → key = ("dim_user_info_zip", "register_channel_code")
                #     这个形状和目录名单、分数容器的键完全一致，后面三步全靠它

                if key not in catalog_keys or key in seen_keys:
                # 两个弃权判断，各拦一种脏数据：
                # ① key not in catalog_keys —— 验票：名单（958 个字段）里没有 → 弃
                #    例：③ ("dim_old_table","old_col") 不在名单里 → 拦下
                # ② key in seen_keys —— 重复票：同字段第二条文档 → 弃
                #    例：② 的 key 和 ① 相同，① 已经加过分、登记过了 → 拦下

                    continue
                # 弃权 = 不加分、不登记，直接看下一条
                # 所以 ② 和 ③ 到这里就结束了

                seen_keys.add(key)
                # 登记这个 key 已经加过分
                # 例：seen_keys = {("dim_user_info_zip", "register_channel_code")}
                # 作用：让下一条同 key 的文档在 ② 判断处被拦住

                self._add_candidate_score(scores, key, rank)
                # 按名次往共享容器累加 RRF 分
                # 例：① 是第 1 名 → scores[("dim_user_info_zip","register_channel_code")] += 1/(60+1) ≈ 0.0164
                # scores 是跨词、跨通道共享的：这个字段如果又被"注册渠道"的向量检索命中（第 2 名）
                # → 再 += 1/(60+2)，累加两次的比只中一次的排名靠前——这就是"融合"

    @staticmethod
    def _add_candidate_score(
        scores: dict[CandidateKeyT, float],
        key: CandidateKeyT,
        rank: int,
    ) -> None:
        """按候选排名累加倒数排名融合分数。"""
        # 被谁调：_merge_hits（字段/指标的每条有效命中调一次）和 _collect_value_matches
        #         （取值的每条过关命中调一次）；一次召回被调次数 = 三类通道的有效命中总数
        # 参数：
        #   scores: dict —— 共享分数容器，来自 context.column_scores / metric_scores /
        #           value_scores，本方法读写它
        #   key: CandidateKeyT —— 候选标识（(表,字段) / 指标名 / (表,字段,取值)），来自
        #           key_of(命中对象) 或取值命中的三元组
        #   rank: int —— 该 key 在本轮结果里的名次（1 起），来自 enumerate(result, start=1)
        # 返回：None；副作用即本方法的全部意义——往 scores 里累加 RRF 分
        # 怎么做：一行累加 scores[key] += 1/(60+rank)。
        # RRF：只看排名、不看原始分数，所以不用校准 BM25 分数和 cosine 相似度的量纲
        # 代价是丢掉了分数差距的信息，第 1 名和第 2 名几乎一样重
        # 例：key 第一次以 rank=1 出现 → 0 + 1/(60+1) = 0.016393
        #     同一个 key 又以 rank=2 出现 → 0.016393 + 1/(60+2) = 0.032522
        #     不同词、不同通道各自独立调用一次，所以"两词两通道全中"最多累加 4 次
        scores[key] = scores.get(key, 0.0) + 1 / (_RRF_K + rank)

    def _build_response(
        self,
        context: RecallContext,
    ) -> SemanticResourceRecallResponse:
        """融合候选排名并组装最终语义召回响应。"""
        # 被谁调：recall_handler.search → Service.recall 的第 3 步（_retrieve 之后）；
        #         每次召回一次，它的返回值就是 recall 的返回值
        # 参数：
        #   context: RecallContext —— recall 建的共享上下文，此时 _retrieve 已把三类分数
        #           写满 column_scores/metric_scores/value_scores；本方法还要读它的
        #           failures（定 status）、warnings（透传）、catalog（补全要用）
        # 返回：SemanticResourceRecallResponse —— status：任一通道失败过就是 partial，
        #       否则 success；metrics/columns/values/tables 四类结果；failures/warnings
        #       原样透传；truncated = 排名截断 or 补全截断（两者取或）
        # 怎么做（排名 → 指标结果 → 取值结果 → 字段/表上下文（含补全）→ 拼响应）：
        #   1. _rank_context：读三类分数，排出 RankedCandidates
        #   2. _build_metric_results：指标排名 → 指标响应
        #   3. _build_value_results：取值排名 → 取值响应
        #   4. ColumnContextBuilder(...).build(ranked)：字段/表上下文（含外键主键补全）
        # 例：context.failures 为空 → status="success"；
        #     向量服务挂过一次 → ["column/vector"] 非空 → status="partial"
        #     两种情况下字段照样返回，只是调用方知道"信息可能不全"
        # ① 排名：context.column_scores 60 个 key → ranked.columns 取 5 条；metrics / values 同理
        ranked = self._rank_context(context)

        # ② 指标 / ③ 取值：把 (key, 归一化分) 翻译成响应模型，不查目录之外的东西
        metric_results = self._build_metric_results(ranked.metrics, context)
        value_results = self._build_value_results(ranked.values)

        # ④ 补全：字段排名交给 ColumnContextBuilder，换实体 + 走关系 + 补原因
        builder = ColumnContextBuilder(context.catalog, context.warnings)
        column_results, table_contexts, context_truncated = builder.build(ranked)

        # ⑤ 拼响应：到这里所有变量都是现成的名字，构造里不再出现函数调用
        return SemanticResourceRecallResponse(
            status="partial" if context.failures else "success",
            terms=context.request.terms,
            metrics=metric_results,
            columns=column_results,
            values=value_results,
            tables=table_contexts,
            failures=context.failures,
            warnings=context.warnings,
            truncated=ranked.truncated or context_truncated,
        )

    def _rank_context(self, context: RecallContext) -> RankedCandidates:
        """对三类候选执行类型内融合排名。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response 的第 1 步；
        #         每次召回一次，产出 RankedCandidates 喂给 _build_metric_results、
        #         _build_value_results 和 ColumnContextBuilder.build
        # 参数：
        #   context: RecallContext —— 读 _retrieve 写满的三类分数容器
        #           （column_scores/metric_scores/value_scores）和 request.limit_per_type
        # 返回：RankedCandidates —— columns/metrics/values 各自排好序、归一化、截过断的
        #       (key, 分数) 列表；truncated 为三类截断标志取或
        # 怎么做：三类各调一次 _rank_candidates，各截各的 limit
        # 例：column_scores 60 个 key → 取 5，truncated=True
        #     metric_scores 3 个 key  → 全留 3，truncated=False
        #     value_scores 8 个 key   → 取 5，truncated=True
        #     → RankedCandidates.truncated = True（三者取或）
        # 三类各自排名：字段分和指标分不该互相比较
        columns, columns_truncated = self._rank_candidates(
            context.column_scores,
            context.request.limit_per_type,
        )
        metrics, metrics_truncated = self._rank_candidates(
            context.metric_scores,
            context.request.limit_per_type,
        )
        values, values_truncated = self._rank_candidates(
            context.value_scores,
            context.request.limit_per_type,
        )
        return RankedCandidates(
            columns=columns,
            metrics=metrics,
            values=values,
            truncated=(columns_truncated or metrics_truncated or values_truncated),
        )

    @staticmethod
    def _rank_candidates(
        scores: dict[CandidateKeyT, float],
        limit: int,
    ) -> tuple[
        list[tuple[CandidateKeyT, float]],
        bool,
    ]:
        """按融合分数排序、截断，以类型内最高分归一化；分数不是概率。"""
        # 被谁调：_rank_context 对三类分数各调一次（字段/指标/取值），每次召回共 3 次
        # 参数：
        #   scores: dict —— 一类候选的 RRF 累加分，来自 context 的某个 *_scores 容器
        #           （_retrieve 阶段写满），本方法只读
        #   limit: int —— 截断上限，来自 request.limit_per_type
        # 返回：(list[(key, 归一化分)], bool) —— 排序截断后的列表 + 是否发生过截断；
        #       分数是类型内相对分（最高 1.0），不是概率
        # 怎么做：
        # 1. 按 分数降序 和 key 正序排序
        # 2. 空候选直接返回 ([], False)
        # 3. 取第一名分数做分母，其余除它再 round 6
        # 4. 截前 limit 条，超出则 truncated=True
        # 入参例：{("dim_category_info_zip","category_name"): 0.032522,
        #          ("dwd_trade_order_detail_di","receivable_amount"): 0.032787}
        # 排序后：receivable_amount 0.032787 > category_name 0.032522
        # 归一化：0.032787/0.032787=1.0，0.032522/0.032787=0.9919（round 6 位）
        # 返回例：([(("dwd_...","receivable_amount"), 1.0),
        #          (("dim_category_info_zip","category_name"), 0.9919)], False)
        # 同分时按 key 的字符串排序，保证同样的输入每次输出同样的顺序
        # scores.items() -> 每一项是一个 (key, 分数) 二元组；sorted 后变成 list[tuple[key, float]]
        ordered = sorted(
            scores.items(),
            # scores 的 key 有三种形状，取决于检索哪类资源：
            # 字段 → ("表名", "字段名")              元组
            # 指标 → "下单GMV"                      字符串
            # 取值 → ("表名", "字段名", "值")        三元组
            # 套 str() 之后：不管传进来的是元组还是字符串，统一变成可比的字符串，永远不会在 sorted 里抛 TypeError
            key=lambda item: (-item[1], str(item[0])),
        )
        # sorted(scores.items(), key=lambda i: (i[1], str(i[0])), reverse=True) # key 也变降序
        if not ordered:
            return [], False
        max_score = ordered[0][1]
        # 归一化：最高分记 1.0，其余按比例。RRF 原始值都在 0.016 量级，
        # 直接给模型看没有意义，归一化后至少能比较"谁更相关"
        ranked = [
            (
                key,
                round(score / max_score, 6),
            )
            for key, score in ordered[:limit]
        ]
        return ranked, len(ordered) > limit

    def _build_metric_results(
        self,
        ranked_metrics: list[tuple[str, float]],
        context: RecallContext,
    ) -> list[SemanticMetricRecallResult]:
        """构建指标检索响应。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response 的第 2 步；
        #         每次召回一次
        # 参数：
        #   ranked_metrics: list[(指标名, 归一化分)] —— _rank_context 产出的指标排名
        #   context: RecallContext —— 查 context.catalog.metrics 把指标名换回完整 MetricInfo
        #           （name/description/alias/relevant_columns）；排名阶段只留了名字
        # 返回：list[SemanticMetricRecallResult] —— 每条带 description、alias、
        #       relevant_columns（模型写 SQL 用的字段清单）、rank_score
        # 怎么做：逐条从目录取 MetricInfo，逐字段拷进响应模型；
        #       relevant_columns 是下游 ColumnContextBuilder 补 metric_dependency 的依据
        # 例：ranked_metrics = [("商品销售额", 1.0), ("下单GMV", 0.5252)]
        #     → 两条结果，各自带 description / alias / relevant_columns / rank_score
        results: list[SemanticMetricRecallResult] = []
        for name, rank_score in ranked_metrics:
            metric_info = context.catalog.metrics[name]
            results.append(
                SemanticMetricRecallResult(
                    name=metric_info.name,
                    description=metric_info.description,
                    alias=metric_info.alias,
                    relevant_columns=metric_info.relevant_columns,
                    rank_score=rank_score,
                )
            )
        return results

    @staticmethod
    def _build_value_results(
        ranked_values: list[tuple[ValueKey, float]],
    ) -> list[SemanticValueRecallResult]:
        """构建字段值检索响应。"""
        # 被谁调：recall_handler.search → Service.recall → _build_response 的第 3 步；
        #         每次召回一次
        # 参数：
        #   ranked_values: list[((表, 字段, 取值), 归一化分)] —— _rank_context 产出的取值排名
        # 返回：list[SemanticValueRecallResult] —— 每条带 value、t_name、c_name、rank_score
        # 怎么做：一行推导式，把 (表,字段,取值) 元组解包摊平到响应模型的四个字段，
        #       不查目录（取值命中时 _collect_value_matches 已按目录过滤过）
        # 例：ranked_values = [(("dim_user_tag_info","tag_group","品类偏好"), 1.0),
        #                     (("dim_page_info","page_type","类目"), 0.9839)]
        #     → 两条 SemanticValueRecallResult，字段顺序按解包后的 (t_name, c_name, value)
        return [
            SemanticValueRecallResult(
                value=value,
                t_name=t_name,
                c_name=c_name,
                rank_score=rank_score,
            )
            for (t_name, c_name, value), rank_score in ranked_values
        ]