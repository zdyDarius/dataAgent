# 文件：app/query/errors.py（完整）
"""查询模块业务错误。

四个异常对应四类可区分、可处理的失败：超时、无权限、被 Guard 拒绝、结果结构异常。
上层据此决定是重试、告知用户，还是让模型改 SQL。
"""

from app.query.models.validation import QueryValidationResult


class QueryExecutionTimeoutError(RuntimeError):
    """Doris 查询执行超时。"""


class QueryPermissionDeniedError(RuntimeError):
    """当前查询账号缺少访问目标数据所需的权限。"""


class QueryRejectedError(ValueError):
    """SQL 未通过确定性安全校验。"""

    def __init__(self, result: QueryValidationResult) -> None:
        """保存完整校验结果并汇总拒绝原因。"""
        # 完整的 QueryValidationResult 留在异常上：接口层要把它原样回给 Agent，
        # 让模型知道具体是哪一条不合法，而不是只收到一句“查询被拒绝”
        self.result = result
        message = "; ".join(result.issues)
        super().__init__(message or "SQL 查询已被拒绝")


class QueryResultShapeError(RuntimeError):
    """数据库返回的结果结构不稳定或不适合文件输出。

    三种来源：列名重复、流式各批次列结构不一致、驱动没返回任何元数据。
    这类错误重试无用，必须让模型改 SQL。
    """