# 文件：app/identity/api/router.py
"""提供预定义用户列表。"""

from fastapi import APIRouter

from app.identity.api.dependencies import IdentityServiceDep
from app.identity.api.schemas import UserResponse

router = APIRouter(tags=["用户"])  # tags 只影响 /docs 分组，路径前缀由 main.py 挂载时给


@router.get("", response_model=list[UserResponse])
async def list_users(service: IdentityServiceDep) -> list[UserResponse]:
    """返回已初始化用户的 ID、用户名和角色名。"""
    users = await service.list_users()
    # ORM 对象逐个转成响应模型，出去哪些字段由 UserResponse 决定
    return [UserResponse.model_validate(user) for user in users]