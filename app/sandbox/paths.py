# 文件：app/sandbox/paths.py
"""沙箱工作区路径模型与校验。
核心目标：隔离三层路径，防御路径穿越，统一校验规则，区分对外暴露路径和容器内部路径。
三套路径：对外给用户/Agent的相对路径、容器内绝对路径、宿主机底层挂载路径
"""

import posixpath
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from uuid import UUID

from app.sandbox.errors import SandboxPathError

# 容器内所有会话工作区的父目录；它本身是持久数据卷的挂载点
# 所有会话目录都放在这个目录下面，是容器内部路径
SANDBOX_DATA_ROOT = "/data"
# 上传暂存区：宿主机只能写这里，再由容器内脚本以正确属主搬进工作区
# 中转目录，用来修复文件uid权限，不让宿主机直接写会话目录
SANDBOX_STAGING_ROOT = "/data/.dataagent-staging"
# 路径整体最大字节上限，Linux路径总长度限制
_PATH_MAX_BYTES = 4096
# 路径里单一段（单个文件名/文件夹名）最大字节，ext4等文件系统限制
_PATH_COMPONENT_MAX_BYTES = 255


@dataclass(frozen=True, slots=True)
class SandboxReadonlyMount:
    """一个暴露给沙箱容器的宿主机只读目录。
    frozen=True：实例不可变，防止运行时被篡改挂载配置
    slots=True：节省内存，限制动态新增属性
    """
    # source：宿主机上真实目录路径
    source: Path
    # target：映射到容器内部的挂载目标路径（纯posix路径）
    # Path 是会碰本地文件系统的；PurePosixPath 只是纯文本路径解析，完全不读磁盘、不做真实文件查询，只按 Linux/POSIX 路径规则做字符串层面处理。
    """
    这个沙箱代码里特别关键：
    服务器是 CentOS（Linux），但代码要解析容器里面的路径。容器的路径是独立的一套，和宿主机真实文件系统不是一回事，不能用 Path，就用 PurePosixPath。
    """
    target: PurePosixPath

    def __post_init__(self) -> None:
        """解析代码配置的宿主目录，保持 Docker 挂载源为绝对路径。
        构造dataclass之后自动执行；strict=True：配置写错的目录启动阶段直接报错，延迟到创建容器才暴露问题
        frozen冻结对象不能直接赋值，所以用object.__setattr__修改字段
        """
        object.__setattr__(self, "source", self.source.resolve(strict=True))


def conversation_workspace_path(conversation_id: UUID) -> str:
    """生成会话在容器中的完整工作目录（容器内绝对路径）
    入参：conversation_id 会话唯一uuid
    示例：UUID("6f1d1f11-8f2a-4a5e-9d31-1c0d3b7b7a11")
    返回："/data/6f1d1f11-8f2a-4a5e-9d31-1c0d3b7b7a11"
    """
    return posixpath.join(SANDBOX_DATA_ROOT, str(conversation_id))


def conversation_relative_path(path: str, conversation_id: UUID) -> str:
    """将会话内沙箱绝对路径 转换为对外公开的相对路径
    用途：给前端、下载接口返回给用户，不暴露完整容器路径
    规则：
    1. 必须属于当前会话目录，跨会话直接抛异常，防越权读别的会话文件
    2. 隐藏以.开头的子目录（.cache、.tmp这类内部目录，不对外暴露）
    示例1：path="/data/6f1d.../reports/2026-10.csv"，会话id匹配 → 返回 "reports/2026-10.csv"
    示例2：path="/data/其他会话/x.csv"，会话id不匹配 → 抛出SandboxPathError
    示例3：path="/data/6f1d.../.cache/x.csv" → 抛出SandboxPathError，隐藏目录禁止对外
    """
    # 先统一规范化传入的沙箱路径
    normalized = normalize_sandbox_path(path)
    # 拿到当前会话在容器内的根路径
    root = PurePosixPath(conversation_workspace_path(conversation_id))
    candidate = PurePosixPath(normalized)
    # 判断该路径是否在当前会话根目录之下，不在就是跨会话访问
    if not candidate.is_relative_to(root):
        raise SandboxPathError(detail=path)
    # 剪掉会话根前缀，得到相对路径
    relative = candidate.relative_to(root).as_posix()
    # 禁止返回 "."；禁止任何以.开头的目录段（隐藏目录）
    if relative == "." or any(
        part.startswith(".") for part in PurePosixPath(relative).parts
    ):
        raise SandboxPathError(detail=path)
    return relative


def normalize_attachment_path(path: str) -> str:
    """校验并规范化会话内的附件相对路径。
    输入来源：用户、前端、Agent上传/下载时传入的路径，是对外的入口校验，规则最严
    禁止：绝对路径、~家目录、反斜杠、控制字符、..、空段、单独的.
    示例1："reports/2026/10月.csv" → 返回 "reports/2026/10月.csv"
    示例2："../etc/passwd" → 抛错
    示例3："/etc/passwd" → 抛错
    示例4："a\\b.csv" → 抛错（反斜杠，linux不用\做分隔符）
    """
    # 转utf8编码，方便判断字节长度
    encoded_path = path.encode("utf-8", errors="surrogatepass")
    # 基础黑名单：空串、以/ ~开头、包含反斜杠、包含控制字符、整体超长
    if (
        not path
        or path.startswith(("/", "~"))
        or "\\" in path
        or any(character == "\x7f" or ord(character) < 32 for character in path)
        or len(encoded_path) > _PATH_MAX_BYTES
    ):
        raise SandboxPathError(detail=path)
    # 拆分路径每一段
    parts = PurePosixPath(path).parts
    # 逐段校验：空段、.、.. 全部拒绝；单段文件名不能超长
    if not parts or any(
        part in {"", ".", ".."}
        or len(part.encode("utf-8", errors="surrogatepass")) > _PATH_COMPONENT_MAX_BYTES
        for part in parts
    ):
        raise SandboxPathError(detail=path)
    # 重新拼接成标准posix路径返回
    return PurePosixPath(*parts).as_posix()


def normalize_sandbox_path(path: str) -> str:
    """按容器Shell语义规范化路径（容器内部用，比附件宽松一点）
    会自动归一化 a/../b → b，和shell cd的逻辑一致
    禁止：~展开、反斜杠、控制字符、单段超长
    示例1："data/../out.csv" → "out.csv"
    示例2："./reports//a.csv" → "reports/a.csv"
    示例3："~/x.csv" → 抛错
    """
    encoded_path = path.encode("utf-8", errors="surrogatepass")
    # 黑名单校验
    if (
        not path
        or path.startswith("~")
        or "\\" in path
        or any(character == "\x7f" or ord(character) < 32 for character in path)
        or len(encoded_path) > _PATH_MAX_BYTES
    ):
        raise SandboxPathError(detail=path)
    # posix原生归一化，自动处理.. 和多余的/
    normalized = posixpath.normpath(path)
    parts = PurePosixPath(normalized).parts
    # 检查每一段文件名长度上限
    if any(
        len(part.encode("utf-8", errors="surrogatepass")) > _PATH_COMPONENT_MAX_BYTES
        for part in parts
    ):
        raise SandboxPathError(detail=path)
    return normalized


def resolve_sandbox_path(path: str, working_directory: str) -> str:
    """像Shell一样，基于当前工作目录解析路径；绝对路径原样保留
    用途：给沙箱内执行的python代码解析文件路径，模拟shell解析逻辑
    示例1：path="out.csv", working_directory="/data/6f1d..." → "/data/6f1d.../out.csv"
    示例2：path="../shared/x.csv", working_directory="/data/6f1d.../r" → "/data/6f1d.../shared/x.csv"
    示例3：path="/tmp/x.csv", working_directory="/data/6f1d..." → "/tmp/x.csv"
    """
    # 先做基础规范化
    normalized = normalize_sandbox_path(path)
    # 如果是绝对路径，直接返回，不拼接工作目录
    if normalized.startswith("/"):
        return normalized
    # 相对路径，拼上工作目录，再归一化
    return posixpath.normpath(posixpath.join(working_directory, normalized))