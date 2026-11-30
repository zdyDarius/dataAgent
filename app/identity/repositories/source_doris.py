# 文件：app/metadata/repositories/source_doris.py
"""Doris 业务数据访问。"""

from collections.abc import AsyncIterator
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection


class SourceDorisRepo:
    """读取 Doris 表结构、样例和字段取值：只读，不写 Doris。"""

    def __init__(self, connection: AsyncConnection) -> None:
        """绑定只用于读取业务数据的 Doris 连接。"""
        self._connection = connection

    async def table_exists(self, table_name: str) -> bool:
        """判断当前 Doris 数据库中是否存在指定表。
        实现步骤：
        1. 传入表名作为值参数，查询information_schema.tables
        2. exists 存在返回1，不存在返回0
        3. 转bool返回
        示例入参：table_name="dim_date"
        示例返回：True / False
        """
        # information_schema 是 MySQL 协议的标准元数据视图；database() 取当前连接所在库
        result = await self._connection.execute(
            text(
                """
                select exists(
                    select 1
                    from information_schema.tables
                    where table_schema = database()
                      and table_name = :table_name
                )
                """
            ),
            {"table_name": table_name},
        )
        # scalar() 拿到exists返回的0/1，转布尔判断是否存在
        return bool(result.scalar())

    async def get_primary_key_columns(self, table_name: str) -> list[str]:
        """按定义顺序获取 Doris UNIQUE KEY 字段作为逻辑主键。
        Doris 没有 InnoDB 那种主键，业务上用 UNIQUE KEY 作为唯一标识列。
        实现步骤：
        1. 根据表名查询information_schema.columns，过滤column_key='UNI'
        2. 按ordinal_position原始字段顺序排序
        3. 取出所有column_name组装列表返回
        示例入参：table_name="dwd_order_detail"
        示例返回：["order_id", "sku_id"]
        """
        result = await self._connection.execute(
            text(
                """
                select column_name
                from information_schema.columns
                where table_schema = database()
                  and table_name = :table_name
                  and column_key = 'UNI'
                order by ordinal_position
                """
            ),
            {"table_name": table_name},
        )
        # scalars() 只留每行第 1 列并拍平 → ['order_id','sku_id']
        # 用 result.fetchall() 会拿到 [('order_id',),('sku_id',)]，类型就不符了
        return list(result.scalars().fetchall())

    async def get_column_types(self, table_name: str) -> dict[str, str]:
        """获取表的字段类型，返回 {字段名:字段类型} 的字典。
        实现步骤：
        1. 查询information_schema.columns，拿到column_name、column_type
        2. 按ordinal_position保持原始顺序
        3. 字典推导组装映射
        示例入参：table_name="dim_date"
        示例返回：{"date_key":"int","full_date":"date","calendar_year":"int"}
        """
        result = await self._connection.execute(
            text(
                """
                select column_name, column_type
                from information_schema.columns
                where table_schema = database()
                  and table_name = :table_name
                order by ordinal_position
                """
            ),
            {"table_name": table_name},
        )
        # 查了两列，不能用 scalars()——它只留第 1 列，类型会丢
        # fetchall 逐行给元组 ('date_key','int(11)')，按 [0][1] 拆成字典
        return {row[0]: row[1] for row in result.fetchall()}

    async def get_table_columns_sample_values(
        self,
        table_name: str,
        column_names: list[str],
        limit: int,
    ) -> dict[str, list[Any]]:
        """读取至多 limit 行，为指定字段收集去重的非空样例。
        只取少量行做样例，避免全表扫描开销；样例给模型识别字段取值特征。
        实现步骤：
        1. 字段列表为空直接返回空字典
        2. 调用_quote_identifier安全转义表、字段标识符
        3. 拼接select语句limit限制行数
        4. 遍历所有行，按下标对齐字段，过滤None、自动去重
        示例入参：table_name="dim_date", column_names=["date_key","full_date"], limit=5
        原始查询rows：[(20240101,"2024-01-01"),(20240101,"2024-01-01"),(None,"2024-01-03")]
        示例返回：{"date_key":[20240101],"full_date":["2024-01-01","2024-01-03"]}
        """
        if not column_names:
            return {}
        # 安全转义表名、列名，防止关键字、特殊字符报错
        table_identifier = self._quote_identifier(table_name)
        quoted_cols = [self._quote_identifier(c) for c in column_names]
        sql = f"select {', '.join(quoted_cols)} from {table_identifier} limit {limit}"
        result = await self._connection.execute(text(sql))
        rows = result.fetchall()
        # 初始化每个字段对应的空列表
        column_values: dict[str, list[Any]] = {c: [] for c in column_names}
        # 遍历每一行，按下标匹配字段，去重、过滤空值
        for row in rows:
            for index, c in enumerate(column_names):
                val = row[index]
                if val is not None and val not in column_values[c]:
                    column_values[c].append(val)
        return column_values

    async def get_value_sync_upper_bound(
        self,
        table_name: str,
        cursor_column: str,
    ) -> Any | None:
        """读取表的当前最大水位，供调用方固定本次同步上界。
        同步前先锁定上界，本次同步只处理 <=上界的数据；同步期间新增数据留给下一轮，防止边界漏数、重复。
        实现步骤：
        1. 转义表名、游标字段名
        2. 查询max(游标字段)
        3. 空表max返回None，上层自行判断
        示例入参：table_name="dim_geo_region_zip", cursor_column="dw_update_time"
        示例返回：2026-11-25 10:30:00（datetime）或者 None（空表）
        """
        table_identifier = self._quote_identifier(table_name)
        cursor_identifier = self._quote_identifier(cursor_column)
        result = await self._connection.execute(
            text(f"select max({cursor_identifier}) from {table_identifier}")
        )
        # 没有数据时max返回None，上层可以判断空表
        return result.scalar()

    async def iter_column_value_batches(
        self,
        table_name: str,
        column_name: str,
        batch_size: int = 1000,
    ) -> AsyncIterator[list[Any]]:
        """全表去重后流式分批读取字段取值，空值由调用方过滤。
        stream_scalars + yield_per 流式拉取：不会一次性把全部数据加载进内存，适合大列。
        实现步骤：
        1. 转义表、字段标识符
        2. select distinct 拿到该字段全部不重复值
        3. stream_scalars流式读取，按batch_size分批
        4. 循环partitions，逐批yield列表
        示例入参：table_name="dim_geo_region_zip", column_name="region_name", batch_size=2
        迭代产出：["华东","华北"],["华南","西南"],...
        """
        table_identifier = self._quote_identifier(table_name)
        column_identifier = self._quote_identifier(column_name)
        sql = f"select distinct {column_identifier} from {table_identifier}"
        # execution_options={"yield_per": batch_size} 告诉驱动分批返回数据
        result = await self._connection.stream_scalars(
            text(sql),
            execution_options={"yield_per": batch_size},
        )
        # partitions 按批次切分结果，async for 分批产出，是流式迭代核心
        async for values in result.partitions(batch_size):
            yield list(values)

    async def iter_changed_column_value_batches(
        self,
        table_name: str,
        column_name: str,
        cursor_column: str,
        lower_bound: Any,
        upper_bound: Any,
        batch_size: int = 1000,
    ) -> AsyncIterator[list[Any]]:
        """按左开右闭水位窗口读取去重取值，无已提交水位时不限制下界。
        窗口规则：(lower_bound, upper_bound]，大于旧水位、不超过本次同步上界。
        实现步骤：
        1. 转义表、目标字段、游标字段
        2. lower_bound为None时，不带>下界条件（首次全量）；否则拼接条件
        3. 用参数绑定传入上下界值，防止注入
        4. stream_scalars流式分批返回distinct值
        示例入参：table_name="dim_geo_region_zip", column_name="region_name", cursor_column="dw_update_time", lower_bound="2026-11-24 10:30:00", upper_bound="2026-11-25 10:30:00", batch_size=2
        筛选条件：dw_update_time > '2026-11-24 10:30:00' and dw_update_time <= '2026-11-25 10:30:00'
        迭代产出：["华东","华北"],["华南"]...
        """
        table_identifier = self._quote_identifier(table_name)
        column_identifier = self._quote_identifier(column_name)
        cursor_identifier = self._quote_identifier(cursor_column)
        # lower_bound为None时，去掉大于下界的条件，首次全量同步
        sql = (
            f"select distinct {column_identifier} from {table_identifier} "
            f"where {cursor_identifier} <= :upper_bound "
            + (
                f"and {cursor_identifier} > :lower_bound"
                if lower_bound is not None
                else ""
            )
        )
        result = await self._connection.stream_scalars(
            text(sql),
            {"lower_bound": lower_bound, "upper_bound": upper_bound},
            execution_options={"yield_per": batch_size},
        )
        async for values in result.partitions(batch_size):
            yield list(values)

    def _quote_identifier(self, identifier: str) -> str:
        """使用当前数据库方言安全引用标识符：表名、列名可能含关键字或特殊字符。
        重点：表名列名标识符不能用参数绑定，只能用方言自带的quote_identifier转义，防止SQL注入。
        实现步骤：
        1. 判空，空字符串直接抛异常
        2. 检测\x00空字节截断攻击，命中抛异常
        3. 调用方言内置方法自动加反引号、转义内部反引号
        示例入参：identifier="order"
        示例返回：`order`
        示例入参：identifier="a`b"
        示例返回：`a``b`
        """
        if not identifier or "\x00" in identifier:
            raise ValueError(f"数据库标识符无效: {identifier}")
        # 用连接对应的方言自动加反引号，适配Doris(MySQL方言)
        return self._connection.dialect.identifier_preparer.quote_identifier(identifier)