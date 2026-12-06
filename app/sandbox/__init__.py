"""沙箱模块公共入口。

约定：`app/` 下除本目录以外的模块只允许 `from app.sandbox import X`，
不允许 `from app.sandbox.backend import X` 这类子模块直引——沙箱内部怎么拆文件
属于实现细节，外部只认这两个类。`tests/sandbox/test_public_api.py` 会扫描
`app/` 的 AST 守住这条线。
"""

# constants 先导入：backend / manager 内部都要 `from app.sandbox import constants`，
# 先把它挂成包属性，后面导入子模块时就不会再回环触发
from app.sandbox import constants  # noqa: F401
from app.sandbox.backend import DockerSandboxBackend
from app.sandbox.manager import DockerSandboxManager

__all__ = ["DockerSandboxBackend", "DockerSandboxManager", "constants"]
