# 文件：app/metadata/errors.py
"""元数据模块异常。

三个异常分两类：前两个是"给客户端看的"（继承 ProblemError，由全局异常处理器
转成 problem+json 响应）；最后一个是"给运维看的"（继承 RuntimeError，故意
不走 HTTP 响应通道，靠日志告警找人修数据）。
"""

from http import HTTPStatus

from app.shared.errors.base import ProblemError


class InvalidMetadataError(ProblemError):
    """元数据内容未通过校验：YAML 结构错、引用不存在的表/字段、源表不存在。

    继承 ProblemError：抛出后被全局处理器转成 422 problem+json 返回给客户端，
    extensions 里带着 pydantic 的错误明细，一次能看到所有错。
    """

    type = "invalid-metadata"
    title = "元数据校验失败"
    status = HTTPStatus.UNPROCESSABLE_ENTITY  # 422：请求能解析，但内容不合规


class MetadataNotFoundError(ProblemError):
    """按名字查不到元数据（表 / 字段 / 指标名对不上目录里的记录）。

    继承 ProblemError：转成 404 problem+json 返回给客户端。
    """

    type = "metadata-not-found"
    title = "元数据不存在"
    status = HTTPStatus.NOT_FOUND  # 404：查的元数据不存在


class CorruptedSemanticIndexDocumentError(RuntimeError):
    """在线检索读取到无法反序列化的 Elasticsearch 文档（ES 里被人工改坏等情况）。

    故意不继承 ProblemError：数据损坏不是用户请求的错，没有任何 HTTP 状态码
    能表达"库里数据坏了"——它不该变成响应返回给前端，而应该打告警日志、
    由人去修数据。继承 RuntimeError 就不进 problem+json 通道。
    """

    def __init__(
        self,
        *,
        resource_label: str,
        index_name: str,
        document_id: str,
    ) -> None:
        """强制调用方给全三个定位参数，异常一抛出就带着完整线索。

        resource_label：什么资源的文档（语义索引 / 取值索引）
        index_name / document_id：去 ES 哪个索引查哪个文档
        """
        # 保留两个结构化属性：捕获方和日志可以程序化取用，不用从消息文本里抠
        self.index_name = index_name
        self.document_id = document_id
        # 人可读的消息交给 Exception 基类，日志里 str(exc) 直接可读
        super().__init__(
            f"{resource_label}文档损坏: index={index_name}, document_id={document_id}"
        )
