# 文件：app/sandbox/errors.py
"""沙箱运行时异常。"""

from http import HTTPStatus

from app.shared.errors.base import ProblemError


class SandboxPathError(ProblemError):
    """沙箱路径非法。"""

    # ProblemError 的子类靠三个类属性生成 RFC 9457 的 problem+json 响应，
    # 不需要写 __init__，所以这里只有声明
    type = "sandbox-path-invalid"
    title = "路径非法"
    status = HTTPStatus.FORBIDDEN


class SandboxFileTooLargeError(ProblemError):
    """沙箱文件超过大小限制。"""

    type = "sandbox-file-too-large"
    title = "文件过大"
    status = HTTPStatus.CONTENT_TOO_LARGE


# 以下三个是 RuntimeError 而不是 ProblemError：它们不该变成 4xx 返回给用户，
# 而是"服务端状态不一致"，应该冒泡到全局处理器变成 500 并告警
class SandboxDeletedError(RuntimeError):
    """沙箱资源已被删除。"""


class SandboxCapacityUnavailableError(RuntimeError):
    """运行容器已满且没有可回收的空闲容器。"""


class SandboxOwnershipError(RuntimeError):
    """沙箱跨进程所有权不可用。"""