# 文件：app/dependencies.py
"""HTTP 入口读取当前应用资源；业务服务不依赖此模块。"""

from typing import Annotated, cast

from fastapi import Depends, Request

from app.runtime import WebResources


def get_web_resources(request: Request) -> WebResources:
    """只返回当前应用 lifespan 已初始化的资源。"""
    # state 是自由容器，运行时类型是 Any，cast 只给类型检查器看
    return cast(WebResources, request.app.state.resources)


# 依赖注入别名：接口签名写 resources: WebResourcesDep 即可自动注入
WebResourcesDep = Annotated[WebResources, Depends(get_web_resources)]