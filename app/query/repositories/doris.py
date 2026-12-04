# 文件：app/query/repositories/doris.py
"""受控 Doris 分析查询访问，流式读取查询结果。
职责：只负责执行已经过 guard 校验的 SQL，分批流式返回结果；
不做SQL校验、不落地存储，校验、行数限制由上层控制。
"""
import asyncio
import re
from collections.abc import AsyncGenerator

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from app.query.errors import QueryExecutionTimeoutError, QueryPermissionDeniedError
from app.query.models.execution import (
    QueryBatch,
    QueryExecutionOptions,
)
from app.shared.clients.doris_client_manager import DorisClientManager


class DorisQueryRepository:
    def __init__(self, connection_provider: DorisClientManager) -> None:
        self._connection_provider = connection_provider

    async def stream(
        self,
        sql: str,
        options: QueryExecutionOptions,
    ) -> AsyncGenerator[QueryBatch]:
        """流式执行SQL，分批产出 QueryBatch
        要点：
        - stream_results + yield_per 开启服务端游标，防止全量加载到内存
        - 取消任务时必须 invalidate 连接，避免脏连接放回连接池
        - 即使没有数据，也要返回带表头的空批次，保证导出CSV有表头
        - 冒号转义：防止SQL里的:被识别为SQLAlchemy绑定参数
        """
        try:
            async with self._connection_provider.engine.connect() as connection:
                # 冒号转义，避免字符串内冒号被解析为参数占位符
                # 示例：原始SQL：select * from t where dt='2026-11-10 12:00:00'
                # 替换后：select * from t where dt='2026-11-10 12\:00:00'
                stmt = text(sql.replace(":", r"\:"))

                # 开启服务端流式游标，示例 batch_size=1000
                # 示例SQL：select id,name from user_info，百万行不会一次性加载进内存
                result = await connection.stream(
                    stmt,
                    execution_options={
                        "stream_results": True,
                        "yield_per": options.batch_size,
                    },
                )
                try:
                    # 拿到查询返回的列名
                    # 示例：result.keys() → ['id', 'name']，column_names = ('id','name')
                    column_names = tuple(map(str, result.keys()))
                    yielded = False

                    # 循环分批拉取，每批1000行
                    # 示例第一批：rows = [(1,"张三"), (2,"李四"), ...共1000条]
                    async for rows in result.partitions(options.batch_size):
                        yielded = True
                        yield QueryBatch(
                            column_names=column_names,
                            rows=tuple(tuple(row) for row in rows),
                        )

                    # 场景：查询执行成功，但是表里没有符合条件的数据
                    # 示例：select id,name from user_info where id=99999，0条数据
                    # 产出空批次，保证CSV导出能写入表头 id,name
                    if not yielded:
                        yield QueryBatch(column_names=column_names, rows=())
                finally:
                    # 无论正常跑完、中途报错、循环break，都关闭服务端游标
                    # 示例：100万行数据读到一半任务取消，也执行关闭，释放Doris侧游标资源
                    await result.close()

        except asyncio.CancelledError:
            # 查询被取消：流式游标在Doris侧还在推送数据，连接不能归还复用
            # invalidate 直接丢弃这条连接；连接池后续会自动新建连接补齐
            await connection.invalidate()
            raise
        except (SQLAlchemyError, TimeoutError) as exc:
            # 统一翻译异常类型
            if _is_permission_denied(exc):
                raise QueryPermissionDeniedError("当前账号没有执行该查询所需的数据访问权限") from exc
            err_msg = str(exc).lower()
            if isinstance(exc, TimeoutError) or "timeout" in err_msg or "timed out" in err_msg:
                raise QueryExecutionTimeoutError("Doris 查询执行超时") from exc
            raise


# Doris权限拒绝错误码集合
_PERMISSION_DENIED_CODES = frozenset(
    {1044, 1142, 1143, 1221, 1222, 1223, 1224, 1225, 1227, 5087}
)
# 匹配权限拒绝文本，兼容 Doris 1105 通用包裹错误
_PERMISSION_MESSAGE = re.compile(
    r"^(?:errCode\s*=\s*\d+,\s*detailMessage\s*=\s*)?"
    r"(?:SELECT command denied to user\b|"
    r"Permission denied: user .+ does not have privilege for\b|"
    r"Access denied; you need\b|"
    r"Access denied for user .+ to (?:database|catalog)\b)",
    re.IGNORECASE,
)


def _is_permission_denied(error: SQLAlchemyError | TimeoutError) -> bool:
    """判断异常是否为 Doris 权限拒绝
    两层判断：优先错误码；遇到1105通用错误，再匹配报错文本
    1045登录认证失败不属于业务权限，不在这里拦截
    示例1：args=(1142, 'SELECT command denied to user ...') → 返回True
    示例2：args=(1045, 'Access denied for user root') → 返回False
    """
    if not isinstance(error, DBAPIError) or error.orig is None:
        return False
    args = error.orig.args
    if not args:
        return False
    if args[0] in _PERMISSION_DENIED_CODES:
        return True
    # 兼容1105包裹错误，靠文本匹配
    return args[0] == 1105 and len(args) > 1 and isinstance(args[1], str) and _PERMISSION_MESSAGE.match(args[1])