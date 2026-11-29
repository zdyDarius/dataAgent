# 文件：app/identity/api/dependencies.py
"""身份模块的 FastAPI 依赖：组装业务服务、通过 X-User-ID 选择当前用户。

模块职责：从全局资源组装 IdentityService 并管理会话生命周期，把请求头
变成 User 对象。仅 api 路由层使用，services、repositories 不引入本文件。
"""

from typing import Annotated, AsyncIterator

from fastapi import Depends, Header

from app.dependencies import WebResourcesDep
from app.identity.errors import UserSelectionRequiredError
from app.identity.models.account import User
from app.identity.repositories.identity import IdentityPGRepo
from app.identity.services.identity import IdentityService


async def get_identity_service(
    resources: WebResourcesDep,
) -> AsyncIterator[IdentityService]:
    """开会话并组装 IdentityService，请求结束由 FastAPI 自动关会话。

    同一请求内 FastAPI 会缓存依赖结果：路由和 _get_current_user 注入的
    是同一个 service 实例，一个请求只开一次会话。
    """
    async with resources.auth.session() as session:
        yield IdentityService(IdentityPGRepo(session))


# 依赖别名：接口签名写 service: IdentityServiceDep 即可拿到装配好的业务服务
IdentityServiceDep = Annotated[IdentityService, Depends(get_identity_service)]


async def _get_current_user(
    service: IdentityServiceDep,
    # 没带请求头时为 None，交给函数体抛 401；gt=0 把 0 和负数拦在参数校验层（422）
    user_id: Annotated[int | None, Header(alias="X-User-ID", gt=0)] = None,
) -> User:
    """根据 X-User-ID 读取用户，缺少 ID 或用户不存在时抛出异常。"""
    if user_id is None:
        raise UserSelectionRequiredError
    # 存在性校验（不存在抛 401）收在 service 里，依赖层只管缺头这一种失败
    return await service.get_user_or_raise(user_id)


# 依赖别名，接口直接声明 user: CurrentUserDep 即可自动完成身份读取+校验
CurrentUserDep = Annotated[User, Depends(_get_current_user)]