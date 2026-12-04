# 文件：app/query/services/execution_handler.py
"""解析查询身份、校验 SQL 并执行只读查询。"""

from uuid import UUID

from app.identity.repositories.identity import IdentityPGRepo
from app.identity.services.credential import DorisCredentialCipher
from app.identity.services.identity import IdentityService
from app.query.errors import QueryRejectedError
from app.query.models.execution import AnalysisQueryResult, QueryExecutionOptions
from app.query.repositories.doris import DorisQueryRepository
from app.query.services.executor import AnalysisQueryService
from app.query.services.guard import QueryGuardService
from app.sandbox.manager import DockerSandboxManager
from app.shared.clients.doris_client_manager import DorisQueryClientRegistry
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg


class QueryExecutionHandler:
    """编排只读查询流水线。
    流程分为三段：短事务读取身份凭据 → 内存校验SQL → 使用角色专属Doris连接执行查询。
    事务边界刻意拆分：PG事务只负责拿身份，避免慢查询长时间占用PG连接。
    """

    def __init__(
            self,
            artifact_store: DockerSandboxManager,
            auth: PostgresClientManager,
            query_clients: DorisQueryClientRegistry,
    ) -> None:
        """注入依赖，初始化解密器。
        参数：
            artifact_store: 沙箱工件存储，用于保存查询产出的CSV文件
            auth: Postgres连接池，读取用户身份、Doris账号凭据
            query_clients: Doris连接池注册表，按角色隔离、复用连接池
        """
        self._artifact_store = artifact_store
        self._auth = auth
        self._query_clients = query_clients
        # 密钥是进程全局常量，只在初始化时读取一次，避免每次查询重复读取配置
        self._credential_cipher = DorisCredentialCipher(
            cfg.doris_credentials.encryption_key.get_secret_value()
        )

    async def execute(
            self,
            user_id: int,
            conversation_id: UUID,
            sql: str,
            *,
            purpose: str,
    ) -> AnalysisQueryResult:
        """
        校验并执行只读查询，返回沙箱产物摘要。
        参数：
            user_id: 查询用户ID
            conversation_id: 会话ID，标记产物归属
            sql: 模型生成的原始SQL
            purpose: 查询业务描述，用于生成CSV文件名
        返回：
            AnalysisQueryResult：沙箱文件路径、列信息、总行数、预览样例
        流程：
            1. PG事务：读取并解密该用户对应的Doris身份凭据
            2. SQL校验：使用QueryGuard做语法、风险校验，输出归一化后的SQL
            3. 按角色获取Doris连接池，组装查询服务，流式执行并写入沙箱
        异常：
            SQL非法、风险语句抛出 QueryRejectedError
        """
        # 第一段：PG事务，只用来拉取身份凭据，事务结束立刻释放PG连接
        async with self._auth.session() as session, session.begin():
            principal = await IdentityService(
                IdentityPGRepo(session)
            ).get_query_principal(user_id, self._credential_cipher)

        # 第二段：纯内存校验，先拦非法SQL，不消耗Doris连接
        validation = QueryGuardService().check(sql)
        if not validation.valid or validation.normalized_sql is None:
            raise QueryRejectedError(validation)

        # 第三段：根据角色拿到专属Doris连接池，不同角色账号隔离
        client = self._query_clients.get_or_create(
            principal.role_name, principal.query_user, principal.password
        )
        # 组装查询执行服务，传入归一化后的SQL（不是原始SQL）
        service = AnalysisQueryService(
            DorisQueryRepository(client), self._artifact_store, QueryExecutionOptions()
        )
        return await service.execute(
            user_id, conversation_id, validation.normalized_sql, purpose=purpose
        )
