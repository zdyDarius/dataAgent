# 文件：main.py
import sys

import uvicorn
from fastapi import FastAPI

from app.identity.api.router import router as users_router
from app.runtime import lifespan
from app.shared.config.app_config import cfg
from app.shared.errors.exc_handlers import register_exception_handlers
from app.shared.observability.log import setup_logger


def _register_routes(app: FastAPI) -> None:
    """注册接口。"""
    # 提示：include_router(users_router, prefix="/api/v1/users")
    app.include_router(users_router, prefix="/api/v1/users")


def _create_app() -> FastAPI:
    """创建并组装 FastAPI 应用。"""
    # 提示：setup_logger → FastAPI(lifespan=lifespan) → 注册异常处理器 → 挂路由
    setup_logger()
    # lifespan 从 app.runtime 引入：资源创建与释放归 runtime.py，入口只引用
    app = FastAPI(lifespan=lifespan)
    # 全局异常处理器：ProblemError 子类按 status 映射成 problem+json
    register_exception_handlers(app)
    _register_routes(app)
    return app


app = _create_app()


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=cfg.port,
        # Windows 默认 ProactorEventLoop 与 psycopg 异步驱动不兼容，
        # 用 shared 的工厂函数造 SelectorEventLoop；其他平台交给 uvicorn 自选
        loop=(
            "app.shared.async_runtime:create_event_loop"
            if sys.platform == "win32"
            else "auto"
        ),
    )