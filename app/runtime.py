# 文件：app/runtime.py
"""Web 进程资源所有权与启动装配；每次 lifespan 创建独立实例。"""

from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass

from fastapi import FastAPI
from loguru import logger

from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg
from app.shared.database.base import AuthBase


@dataclass(frozen=True, slots=True)
class WebResources:
    """仅供启动入口和 HTTP 依赖组装使用，不传入业务服务。"""

    # 字段只是声明，值在 _create_resources 里 WebResources(auth=auth) 传入
    auth: PostgresClientManager


def _create_resources(stack: AsyncExitStack) -> WebResources:
    """构造资源后立即注册清理，联网初始化由 lifespan 执行。"""
    # 提示：构造 PostgresClientManager → push_async_callback 登记 close → 返回 WebResources
    auth = PostgresClientManager(cfg.auth_postgresql, AuthBase)
    stack.push_async_callback(auth.close)
    return WebResources(auth=auth)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """启动时创建资源，失败及退出时逆序清理，避免应用实例之间共享连接。"""
    # 提示：AsyncExitStack 里造资源 → init_tables 建表 → 挂 app.state.resources
    #       → yield → finally 里删除；退出清理由栈负责
    async with AsyncExitStack() as stack:
        resources = _create_resources(stack)
        logger.info("开始初始化应用资源")
        # 按模型定义建表，表已存在则跳过
        await resources.auth.init_tables()
        logger.info("应用资源初始化完成")
        # 挂到 app.state，供 app/dependencies.py 取出
        app.state.resources = resources
        try:
            yield
        finally:
            # 退出时摘掉，避免应用实例之间复用旧对象
            del app.state.resources