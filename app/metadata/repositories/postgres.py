# 文件：app/metadata/repositories/postgres.py
"""PostgreSQL 元数据仓储层
职责：封装四张元数据表（TableInfo / ColumnInfo / MetricInfo / ColumnMetric）的数据库读写逻辑；
仓储层**不自行开启事务**，事务由上层调用方控制，支持上层把多个仓储操作打包在同一个事务里提交/回滚。
提供能力：全量覆盖替换元数据目录、按主键查询表/字段/指标、更新字段ES索引同步水位、批量加载指标关联字段。
"""

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.metadata import errors as meta_error
from app.metadata.models.catalog import (
    ColumnInfo,
    ColumnMetric,
    ColumnReference,
    MetricInfo,
    TableInfo,
    column_key_reference,
)


class MetaPGRepo:
    """元数据PG仓储：统一管理表、字段、指标、指标-字段关联中间表的CRUD。"""

    def __init__(self, session: AsyncSession) -> None:
        """绑定异步会话——仓储所有读写都走它。

        作用：仓储自己不建会话、不关会话，生命周期完全归调用方管。
        参数：session —— 上层传入的 AsyncSession（SQLAlchemy 2.0 异步会话）。
        返回值：无。
        步骤：
        1. 存入 self._session，供本类全部方法共用
        """
        self._session = session

    @property
    def session(self) -> AsyncSession:
        """对外暴露会话，给调用方开事务用。

        作用：调用方 async with repo.session.begin() 包住写操作，块内同属一个事务，
        正常退出自动 commit、异常自动 rollback。
        参数：无（property）。
        返回值：AsyncSession —— 与仓储绑定的同一个会话。
        步骤：
        1. 直接返回 self._session
        """
        return self._session

    async def replace_catalog(
        self,
        tables: list[TableInfo],
        columns: list[ColumnInfo],
        metrics: list[MetricInfo],
    ) -> None:
        """全量替换整套元数据目录（先清后插，必须在调用方开启的事务内执行）。

        作用：把校验后的三份实体整体写入四张表，旧目录全部作废——全库唯一的批量写入口。
        参数：
            tables —— list[TableInfo]，全部表实体
            columns —— list[ColumnInfo]，全部字段实体（字段间可能循环引用）
            metrics —— list[MetricInfo]，全部指标实体（relevant_columns 已装配好）
        返回值：None；任何一步失败抛异常，整个事务回滚，库保持原状。
        步骤：
        1. 按"子表→主表"清空旧数据：ColumnMetric → ColumnInfo → MetricInfo → TableInfo
           （顺序反了外键拦住删不掉）
        2. add_all(tables) + flush：INSERT 下发库端，后续字段的外键才有得挂
        3. 字段循环引用挂不上外键：先暂存引用、置空插入，flush 后再回填 reference_*
        4. add_all(metrics) + flush：写指标主记录
        5. 遍历 relevant_columns 生成 ColumnMetric 关联行，批量插入
        """
        # 1. 清空旧元数据：使用Core delete语句 + execute，直接下发DELETE SQL到PG执行
        # 删除顺序：依赖子表优先删除，否则外键约束阻止删除主表
        for model in (
            ColumnMetric,
            ColumnInfo,
            MetricInfo,
            TableInfo,
        ):
            await self._session.execute(delete(model))

        # 2. 新增表主数据
        # add_all：仅把ORM对象加入会话内存变更队列，不会自动发SQL
        self._session.add_all(tables)
        # flush：把队列里的变更翻译成INSERT SQL下发数据库执行；事务不提交，外部会话不可见
        # 必须flush：后续字段依赖表的主键，要保证表记录已经在数据库事务内存在
        await self._session.flush()

        # 3. 处理字段循环外键问题：先把引用关系暂存，插入时引用字段置为空
        references = [
            (item, item.reference_t_name, item.reference_c_name) for item in columns
        ]
        for item, _, _ in references:
            item.reference_t_name = None
            item.reference_c_name = None
        self._session.add_all(columns)
        await self._session.flush()

        # 4. 回填字段的外键引用
        # 修改ORM对象属性，标记为更新，后续flush会生成UPDATE语句更新数据库记录
        for item, table_name, column_name in references:
            item.reference_t_name = table_name
            item.reference_c_name = column_name

        # 5. 新增指标主表记录
        self._session.add_all(metrics)
        await self._session.flush()

        # 6. 构建指标和字段的多对多中间表记录
        # 遍历指标的relevant_columns配置，生成ColumnMetric关联实体
        self._session.add_all(
            [
                ColumnMetric(
                    metric_name=metric.name,
                    t_name=reference["t_name"],
                    c_name=reference["c_name"],
                )
                for metric in metrics
                for reference in metric.relevant_columns
            ]
        )
        await self._session.flush()

    async def update_value_index_cursor(
        self,
        t_name: str,
        c_name: str,
        cursor_value: dict[str, object],
    ) -> None:
        """更新字段的取值索引增量水位。

        作用：ES 取值同步成功后，把"这次处理到哪了"记账，下次增量从这继续。
        参数：
            t_name —— 表名（复合主键一半）
            c_name —— 字段名（复合主键另一半）
            cursor_value —— dict，本次同步到的游标值（如 {"dw_update_time": "2026-11-10"}）
        返回值：None。
        步骤：
        1. Core update 按 (t_name, c_name) 复合主键定位 ColumnInfo 行
        2. set value_index_cursor_value = cursor_value，直接下发 UPDATE
        """
        await self._session.execute(
            update(ColumnInfo)
            .where(ColumnInfo.t_name == t_name, ColumnInfo.name == c_name)
            .values(value_index_cursor_value=cursor_value)
        )

    async def list_table_infos(self) -> list[TableInfo]:
        """读全部表元数据。

        作用：给索引侧 / 召回侧提供完整表清单。
        参数：无。
        返回值：list[TableInfo]，按表名升序——顺序稳定，多次读结果一致。
        步骤：
        1. select(TableInfo) + order_by(name)
        2. session.scalars 取 ORM 对象序列，转 list
           （scalars 专门提取单模型结果行，适合查单个实体的场景）
        """
        result = await self._session.scalars(select(TableInfo).order_by(TableInfo.name))
        return list(result.all())

    async def get_table_info(self, t_name: str) -> TableInfo:
        """按主键查单张表。

        作用：接口详情 / 召回侧需要单表完整信息时用。
        参数：t_name —— 表名（主键）。
        返回值：TableInfo；查不到抛 MetadataNotFoundError（404）。
        步骤：
        1. session.get(TableInfo, t_name) 按主键取（优先走一级缓存，命中就不走库）
        2. None → 抛 MetadataNotFoundError
        """
        result = await self._session.get(TableInfo, t_name)
        if result:
            return result
        raise meta_error.MetadataNotFoundError(detail=f"未找到表元数据: {t_name}")

    async def list_column_infos(self) -> list[ColumnInfo]:
        """读全部字段元数据。

        作用：给索引侧 / 召回侧提供完整字段清单。
        参数：无。
        返回值：list[ColumnInfo]，按 (表名, 字段名) 升序，顺序稳定。
        步骤：
        1. select(ColumnInfo) + order_by(t_name, name)
        2. session.scalars 取对象序列，转 list
        """
        result = await self._session.scalars(
            select(ColumnInfo).order_by(ColumnInfo.t_name, ColumnInfo.name)
        )
        return list(result.all())

    async def get_column_info(self, t_name: str, c_name: str) -> ColumnInfo:
        """按复合主键查单个字段。

        作用：取单字段详情（类型、描述、别名、样例值）。
        参数：t_name —— 表名；c_name —— 字段名。
        返回值：ColumnInfo；查不到抛 MetadataNotFoundError（404）。
        步骤：
        1. session.get(ColumnInfo, (t_name, c_name))——复合主键传元组
        2. None → 抛 MetadataNotFoundError
        """
        result = await self._session.get(ColumnInfo, (t_name, c_name))
        if result:
            return result
        raise meta_error.MetadataNotFoundError(
            detail=f"未找到字段元数据: {t_name}.{c_name}"
        )

    async def list_metric_infos(self) -> list[MetricInfo]:
        """读全部指标并装配 relevant_columns。

        作用：召回侧拿到"指标 → 依赖字段"的完整映射。
        参数：无。
        返回值：list[MetricInfo]，按指标名排序，relevant_columns 已回填。
        步骤：
        1. select(MetricInfo) + order_by(name)，scalars 转 list
        2. 调 _load_metric_references 批量回填关联字段（防 N+1）
        3. 返回
        """
        result = await self._session.scalars(
            select(MetricInfo).order_by(MetricInfo.name)
        )
        metric_infos = list(result.all())
        await self._load_metric_references(metric_infos)
        return metric_infos

    async def _load_metric_references(self, metric_infos: list[MetricInfo]) -> None:
        """批量回填指标的 relevant_columns（私有零件，防 N+1）。

        作用：一次 in 查询拿全所有指标的关联记录，按指标分组回填。
        参数：metric_infos —— 待回填的指标列表（就地修改，不返回新列表）。
        返回值：None（直接改每个指标的 relevant_columns 属性）。
        步骤：
        1. 初始化 {指标名: []} 分组字典
        2. in_ 一次查出全部相关 ColumnMetric，按 (指标名, 表名, 字段名) 排序
        3. 遍历结果，把 (t_name, c_name) 转 ColumnReference 追加进对应分组
        4. 遍历指标，把分组列表赋给 relevant_columns
        """
        # 初始化分组字典：key=指标名，value存放该指标对应的字段引用列表
        references_by_metric: dict[str, list[ColumnReference]] = {
            metric_info.name: [] for metric_info in metric_infos
        }
        if not references_by_metric:
            return

        # in_批量查询：一次SQL查出所有目标指标的关联记录，减少数据库交互次数
        result = await self._session.scalars(
            select(ColumnMetric)
            .where(ColumnMetric.metric_name.in_(references_by_metric))
            .order_by(
                ColumnMetric.metric_name,
                ColumnMetric.t_name,
                ColumnMetric.c_name,
            )
        )
        # 遍历查询结果，按指标名分组
        for relation in result:
            references_by_metric[relation.metric_name].append(
                column_key_reference((relation.t_name, relation.c_name))
            )
        # 把分组后的字段引用回填到指标对象的relevant_columns属性
        for metric_info in metric_infos:
            metric_info.relevant_columns = references_by_metric[metric_info.name]
