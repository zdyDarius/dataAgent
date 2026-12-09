# 文件：main.py
import sys

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.assistant.api.attachments import router as attachment_router
from app.assistant.api.chat import router as chat_router
from app.identity.api.router import router as users_router
from app.runtime import lifespan
from app.shared.config.app_config import cfg
from app.shared.errors.exc_handlers import register_exception_handlers
from app.shared.observability import trace
from app.shared.observability.log import setup_logger


def _register_routes(app: FastAPI) -> None:
    """注册接口。"""
    # 被谁调：_create_app 装配时调用一次（进程启动时）；三个路由模块各自定义 router
    # 参数：
    #   app: FastAPI —— _create_app 里新建的应用实例
    # 返回：None —— 路由直接挂到 app.router 上
    # 怎么做（三次转发，前缀各归各）：users / chat / attachment 三个 router 原样
    #   include，URL 前缀分别 /api/v1/users、/api/v1/chat、/api/v1/chat/attachment；
    #   附件挂在 chat 之下但前缀独立一层
    #   数据流：router 模块 → include_router → OpenAPI 文档与实际路径同步生成
    # 例：POST /api/v1/chat/create 由 chat_router 里 @router.post("/create") 提供
    app.include_router(users_router, prefix="/api/v1/users")
    app.include_router(chat_router, prefix="/api/v1/chat")
    app.include_router(
        attachment_router,
        prefix="/api/v1/chat/attachment",
    )


def _register_middlewares(app: FastAPI) -> None:
    """注册中间件。"""
    # 被谁调：_create_app 装配时调用一次，且必须在 register_exception_handlers
    #         和 _register_routes 之前（顺序由 _create_app 固定）
    # 参数：
    #   app: FastAPI —— _create_app 里新建的应用实例
    # 返回：None —— 中间件注册进 app 的中间件栈
    # 怎么做（两种写法同一条路，顺序即嵌套）：
    #   1. app.middleware("http")(trace.middleware)：登记 trace——每个请求进出
    #      写 6 个日志 ContextVar（request_id/path/method…）、回 X-Request-ID
    #   2. 再 add_middleware(CORSMiddleware, ...)：白名单取 cfg.cors_origins，
    #      带凭证、方法与头全放行
    #   3. 两种写法最终都走 add_middleware（内部 insert(0)）：后注册的在外层，
    #      实际结构是 CORS(trace(router))——预检请求被 CORS 拦下，不进 trace
    #   数据流：请求 → CORS → trace → 路由；异常 → trace 看得到 → CORS 看不到
    # 例：浏览器发的 OPTIONS 预检不会在日志里留下一条 trace
    app.middleware("http")(trace.middleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )


def _create_app() -> FastAPI:
    """创建并组装 FastAPI 应用。"""
    # 被谁调：模块底部的 app = _create_app() 在导入时调用一次——
    #         uvicorn main:app 拿到的就是装配完的实例
    # 参数：无
    # 返回：
    #   FastAPI —— 已挂 lifespan、中间件、异常处理器、三组路由的完整应用
    # 怎么做（四步装配，顺序决定依赖就位）：
    #   1. setup_logger()——日志先就位，装配期间的报错才看得见
    #   2. FastAPI(lifespan=lifespan)：生命周期交给 app.runtime.lifespan
    #   3. _register_middlewares → register_exception_handlers → _register_routes
    #      按固定顺序调用——异常处理器要在路由之前注册
    #   4. 返回 app
    #   数据流：lifespan → 运行时资源；中间件 / 处理器 / 路由 → app.router
    # 例：422 参数校验失败时，异常处理器回 problem+json，前端只用一套解析
    setup_logger()
    app = FastAPI(lifespan=lifespan)
    _register_middlewares(app)
    register_exception_handlers(app)
    _register_routes(app)
    return app


app = _create_app()


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=cfg.port,
        loop=(
            "app.shared.async_runtime:create_event_loop"
            if sys.platform == "win32"
            else "auto"
        ),
    )