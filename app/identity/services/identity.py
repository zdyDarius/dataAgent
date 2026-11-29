# 文件：app/identity/services/identity.py
"""读取用户的 Doris 查询凭据。"""

from app.identity import errors
from app.identity.models.account import User
from app.identity.models.doris import DorisQueryIdentity, ResolvedQueryPrincipal
from app.identity.repositories.identity import IdentityPGRepo
from app.identity.services.credential import DorisCredentialCipher



class IdentityService:
    """按用户读取查询身份和凭据。"""

    def __init__(self, repo: IdentityPGRepo) -> None:
        """绑定用户和查询身份仓库。"""
        self._repo = repo

    async def list_users(self) -> list[User]:
        """返回全部已初始化用户。"""
        # 提示：一行透传给仓储——严格分层后路由不再直调 repo，纯读也经业务层
        return await self._repo.list_users()

    async def get_user_or_raise(self, user_id: int) -> User:
        """按 ID 读取用户，不存在时抛业务异常。"""
        # 提示：查仓储 → 查不到抛 UserSelectionRequiredError（401）→ 查到返回
        #       认人统一入口：路由依赖（X-User-ID 选人）和查询凭据共用这一个校验
        user = await self._repo.get_user_by_id(user_id)
        if user is None:
            raise errors.UserSelectionRequiredError(detail="所选用户不存在，请重新选择")
        return user

    async def get_query_principal(
        self, user_id: int, cipher: DorisCredentialCipher
    ) -> ResolvedQueryPrincipal:
        """读取查询身份并解密凭据。"""
        # 提示：先取查询身份，再用 cipher 解密，拼成 ResolvedQueryPrincipal
        identity = await self._get_query_identity(user_id)
        return ResolvedQueryPrincipal(
            role_name=identity.role_name,
            query_user=identity.query_user,
            password=cipher.decrypt(identity.encrypted_password),
        )


    async def _get_query_identity(self, user_id: int) -> DorisQueryIdentity:
        """按用户绑定的角色读取查询身份。"""
        # 提示：先用 get_user_or_raise 拿用户（401 校验收在它里面）；
        #       角色没配查询身份抛 QueryPrincipalNotConfiguredError（500）
        user = await self._repo.get_user_or_raise(user_id)
        identity = await self._repo.get_query_identity(user.doris_role_name)
        if identity is None:
            # 服务端问题：角色没配查询身份 → 500，属于数据不完整
            raise errors.QueryPrincipalNotConfiguredError("角色查询身份不存在")
        return identity
