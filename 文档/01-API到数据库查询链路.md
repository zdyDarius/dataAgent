# 01 · API 接口到返回数据模型、数据库查询链路

> 本文只讲**当前代码已经真实跑通的链路**，以及正在建设的第二条数据链路。
> 阅读顺序建议：先看第 1 节全景，再跟第 3 节逐步读源码，最后看第 6、7 节。
>
> 当前唯一实现完整的 HTTP 接口：`GET /api/v1/users`。
> 当前正在开发的数据库链路：`meta_config.yaml → Doris → PostgreSQL(meta)`。
> 未来真正的“查数”链路（用户 → Doris 查询身份 → 执行 SQL）已有零件，但尚未接线。
>
> 下一篇：[02 · 分层开发流程](02-分层开发流程.md)

---

## 1. 一句话结论

一条请求在本项目里经过固定的五层：

```
HTTP 请求
  → FastAPI 路由（api/router.py）
  → 依赖注入装配（api/dependencies.py + app/dependencies.py）
  → 业务服务（services/）
  → 仓储（repositories/）
  → SQLAlchemy ORM / Core → 数据库驱动 → 数据库
  → ORM 实体
  → 响应模型 Pydantic（api/schemas.py）
  → JSON
```

每层只做一件事：

| 层 | 负责 | 不负责 |
| --- | --- | --- |
| 路由 `api/router.py` | 声明 URL、HTTP 方法、响应模型 | 不写 SQL、不组装服务 |
| 依赖 `api/dependencies.py` | 从全局资源组装服务、解析 `X-User-ID` | 不写业务判断 |
| 服务 `services/` | 业务流程、抛业务异常、事务边界（未来） | 不拼 SQL、不碰 FastAPI |
| 仓储 `repositories/` | 拼接 ORM 查询、执行 SQL | 不管理会话生命周期、不决定事务提交 |
| 模型 `models/` | 表结构映射；响应模型定义对外字段 | 不查询数据库 |

---

## 2. 全景图

以 `GET /api/v1/users` 为例：

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant F as FastAPI
    participant R as router.list_users
    participant D as get_identity_service
    participant S as IdentityService
    participant P as IdentityPGRepo
    participant DB as PostgreSQL(auth)

    C->>F: GET /api/v1/users
    F->>D: 解析依赖 IdentityServiceDep
    D->>D: WebResourcesDep → app.state.resources
    D->>D: resources.auth.session() 开会话
    D->>S: IdentityService(IdentityPGRepo(session))
    F->>R: 调用路由函数，注入 service
    R->>S: await service.list_users()
    S->>P: await repo.list_users()
    P->>DB: SELECT users.id, username, doris_role_name FROM users ORDER BY id ASC
    DB-->>P: 行集合
    P-->>S: list[User]（ORM 对象）
    S-->>R: list[User]
    R->>R: UserResponse.model_validate(user)
    R-->>F: list[UserResponse]
    F->>F: response_model 再校验/过滤字段
    F-->>C: 200 application/json
    F->>D: 请求结束，关闭会话
```

---

## 3. 启动阶段：数据库资源从哪里来

### 3.0 启动顺序（`main.py`）

`main.py:20` 的 `_create_app()` 做了四件事，顺序不能乱：

```python
setup_logger()                          # 1. 日志先就位
app = FastAPI(lifespan=lifespan)        # 2. 挂生命周期
register_exception_handlers(app)        # 3. 全局异常处理器
_register_routes(app)                   # 4. 挂路由
```

- **日志先于一切**：启动失败时也要有日志可查。
- **`lifespan` 从 `app/runtime.py` 引入**：入口只负责“引用”，资源的创建与释放全部归 `runtime.py`。
- **异常处理器早于路由**：路由处理过程中抛出的任何异常都能被兜住。
- **路由**：`app.include_router(users_router, prefix="/api/v1/users")`（`main.py:17`）。
  - 路由文件里写的是 `@router.get("")`，所以最终路径是 **前缀 + 空路径** = `/api/v1/users`。
  - 如果写成 `@router.get("/")`，最终是 `/api/v1/users/`，会导致不带斜杠的请求被 307 重定向。这是一个常见坑。

### 3.1 `lifespan` 做了什么（`app/runtime.py:32`）

```python
async with AsyncExitStack() as stack:
    resources = _create_resources(stack)
    await resources.auth.init_tables()
    await resources.meta.init_tables()
    app.state.resources = resources
    try:
        yield
    finally:
        del app.state.resources
```

1. **`_create_resources(stack)`**（`runtime.py`）
   - `PostgresClientManager(cfg.auth_postgresql, AuthBase)`：身份库连接池。
   - `PostgresClientManager(cfg.meta_postgresql, MetaBase)`：元数据库连接池。
   - `EmbeddingClient(cfg.embedding)`：向量模型客户端。
   - `create_elasticsearch_client(cfg.elasticsearch)`：ES 异步客户端。
   - `SemanticRecallHandler(meta, embedding, es)`：语义召回处理器，只持有三个客户端引用，不持有会话。
   - 每个资源创建后立即 `stack.push_async_callback(close)`，退出时按登记逆序关闭。
2. **`init_tables()`**（`postgres_client_manager.py:50`）
   - 执行 `AuthBase.metadata.create_all` / `MetaBase.metadata.create_all`：表不存在就建，存在就跳过。
   - 数据库不可达会在这里抛异常 → **应用启动失败**。这是有意为之：依赖不可用时不要带病启动。
   - 注意：`create_all` 只认识 **已经被 import 过的 ORM 类**。身份路由的导入链负责 `User` / `DorisQueryIdentity`；`runtime.py → recall_handler → providers → MetaPGRepo` 的导入链负责加载 `catalog.py` 的四张表。
3. **挂到 `app.state.resources`**：请求处理阶段再取。
4. **退出时 `del`**：防止同一进程内多个 app 实例复用到旧资源。

### 3.2 为什么资源放 `app.state`，不放进业务服务

- 连接池是**进程级资源**，生命周期由应用决定，不能由某个请求或某个 service 自己 new。
- 业务层只接收一个 `AsyncSession` 或仓储，它不需要知道连接池怎么来、怎么关。
- `app/dependencies.py` 是唯一的“取资源”入口：

```python
def get_web_resources(request: Request) -> WebResources:
    return cast(WebResources, request.app.state.resources)

WebResourcesDep = Annotated[WebResources, Depends(get_web_resources)]
```

---

## 4. 请求阶段：`GET /api/v1/users` 逐层拆解

### 4.1 路由层

`app/identity/api/router.py:12`

```python
@router.get("", response_model=list[UserResponse])
async def list_users(service: IdentityServiceDep) -> list[UserResponse]:
    users = await service.list_users()
    return [UserResponse.model_validate(user) for user in users]
```

要点：

- **接口不直接依赖数据库、不直接依赖会话**，只依赖一个装配好的 `IdentityService`。
- **`response_model` 是第二道契约**：即使路由函数返回了别的对象，FastAPI 也会按 `list[UserResponse]` 校验、序列化、过滤字段。
- 路由函数里又手动 `model_validate` 了一次，属于“显式转换 + 框架兜底”的双保险；学习时要知道两处都存在。
- `GET /api/v1/users` **不需要 `X-User-ID`**：它的职责就是给前端返回“可选的用户列表”。需要识别用户的业务接口才用 `CurrentUserDep`。

### 4.2 依赖注入：服务是怎么被组装出来的

`app/identity/api/dependencies.py:19`

```python
async def get_identity_service(resources: WebResourcesDep) -> AsyncIterator[IdentityService]:
    async with resources.auth.session() as session:
        yield IdentityService(IdentityPGRepo(session))

IdentityServiceDep = Annotated[IdentityService, Depends(get_identity_service)]
```

这是一条 **generator 依赖**，生命周期与请求绑定：

1. FastAPI 发现 `service: IdentityServiceDep`，转去执行 `get_identity_service`。
2. 它先解析 `resources: WebResourcesDep` → `get_web_resources` → `request.app.state.resources`。
3. `async with resources.auth.session() as session:` 打开一个 `AsyncSession`。
4. 组装 `IdentityService(IdentityPGRepo(session))` 并 `yield` 给路由。
5. **请求处理结束、进入清理阶段后**，回到 `async with` 的退出路径，关闭会话；清理发生在请求作用域结束时，之后不要再使用这个 `service` 或它的会话。

两个容易忽略的机制：

- **依赖结果按请求缓存**：同一个请求内，路由注入的 `service` 和 `_get_current_user` 注入的 `service` 是**同一个实例**，所以一个请求只开一次会话。这是 FastAPI `Depends` 默认 `use_cache=True` 的效果。
- **ORM 对象不要跨请求缓存**：会话一关，对象就与数据库脱钩；本项目 `expire_on_commit=False`，读取过的属性仍可访问，但延迟加载会失败。响应模型在会话关闭前就已经转换完成，所以没问题。

#### 4.2.1 `service` 到底是谁传进来的

先说结论：**没有任何业务代码调用 `list_users()`，`service` 是 FastAPI 在请求进来时注入的。**

全项目搜索 `list_users(` 只能看到定义和 service 内部调用，看不到路由调用点：

```text
app/identity/api/router.py:13      async def list_users(service: IdentityServiceDep)   # 定义
app/identity/api/router.py:15          users = await service.list_users()              # 调方法
app/identity/services/identity.py:19   async def list_users(self)                       # 定义
```

**第一步：把别名展开**

`IdentityServiceDep` 不是类，是类型别名（`app/identity/api/dependencies.py:32`）：

```python
IdentityServiceDep = Annotated[IdentityService, Depends(get_identity_service)]
```

所以：

```python
async def list_users(service: IdentityServiceDep):
```

等价于：

```python
async def list_users(
    service: Annotated[IdentityService, Depends(get_identity_service)],
):
```

| 部分 | 作用 |
| --- | --- |
| `IdentityService` | 只给编辑器和 Pyright 看，说明 `service` 上有哪些方法；不参与运行时注入 |
| `Depends(get_identity_service)` | 给 FastAPI 看的运行时指令：这个参数去调 `get_identity_service()` 拿 |
| 参数名 `service` | 局部变量名，叫什么都可以 |

**第二步：启动时记录依赖，请求时求解并调用**

- 启动阶段：`app.include_router(...)` 扫描路由签名，发现 `service` 依赖 `get_identity_service`，把关系记进依赖树。
- 请求阶段：FastAPI 自底向上求解，最后在内部执行 `await list_users(service=<求解结果>)`。

项目的依赖树：

```text
list_users
└── service: IdentityServiceDep
    └── get_identity_service(resources)
        └── resources: WebResourcesDep
            └── get_web_resources(request)
                └── request.app.state.resources   ← lifespan 挂上去的连接池
```

**第三步：把框架做的事翻译成手写代码**

如果没有依赖注入，这个路由等价于：

```python
@app.get("/api/v1/users", response_model=list[UserResponse])
async def list_users(request: Request) -> list[UserResponse]:
    resources: WebResources = request.app.state.resources
    async with resources.auth.session() as session:
        service = IdentityService(IdentityPGRepo(session))
        users = await service.list_users()
        return [UserResponse.model_validate(user) for user in users]
```

依赖注入只是把“取资源、开会话、组装服务”抽成 `get_identity_service`，由 FastAPI 在请求时调用它、拿到 `yield` 的值，再作为实参传给路由。

**第四步：`yield` 把依赖函数切成两段**

```python
async def get_identity_service(resources):
    async with resources.auth.session() as session:      # 请求开始：开会话
        yield IdentityService(IdentityPGRepo(session))   # 把服务交给路由
    # 请求结束：async with 退出，自动关会话
```

```text
请求开始 → 执行到 yield，返回 service
请求结束 → 从 yield 之后继续，关闭 session
```

如果只写 `return`，会话就没人关闭。用 `yield` 还能保证路由抛异常时也会走清理。

一个最小实验（独立于本项目运行）可以直观看到顺序：

```text
① get_service 开始执行：创建 Service 和数据库会话
② 路由函数被调用，FastAPI 传进来 service=<Service 对象>
③ 路由函数返回
⑤ 请求结束：关闭数据库会话
④ 客户端收到响应
```

**为什么这样设计**

| 手写的问题 | 依赖注入的解决 |
| --- | --- |
| 每个路由重复写会话生命周期 | 统一收在 `get_identity_service` |
| 路由知道连接池、会话、仓储 | 路由只声明“我要一个 IdentityService” |
| 测试必须连真库 | `app.dependency_overrides` 换成假服务 |
| 换实现要改所有路由 | 只改依赖函数 |
| 身份校验与业务各开一个会话 | 同请求缓存，共用实例 |

测试替换：

```python
app.dependency_overrides[get_identity_service] = lambda: FakeIdentityService()
```

**几个容易混淆的点**

1. `IdentityServiceDep` 不是类，是 `Annotated[...]` 别名。
2. `service` 不是 import 进来的单例，是每个请求现场构造的。
3. `get_identity_service` 不是路由调用的，是 FastAPI 调用的。
4. 参数名不影响注入，`Depends(...)` 才是指令。
5. 直接执行 `list_users()` 会报 `TypeError`（缺参数）；它只能由 FastAPI 调用。
6. `yield` 后面的清理代码不会立即执行，而是等请求作用域结束。

一句话：

> 路由声明“我需要什么”，依赖函数说明“怎么造出来”，FastAPI 在请求到来时按依赖树自底向上造好再注入，请求结束时逆序清理。

### 4.3 业务服务层

`app/identity/services/identity.py:19`

```python
async def list_users(self) -> list[User]:
    return await self._repo.list_users()
```

这一层看起来只做“透传”，但它是分层规约的一部分：

- 路由 **不允许** 直接调仓储；哪怕只是纯读，也要经过业务层。这样以后加缓存、加过滤、加审计时，只改服务层。
- 服务层负责把“查不到”翻译成业务异常：

```python
async def get_user_or_raise(self, user_id: int) -> User:
    user = await self._repo.get_user_by_id(user_id)
    if user is None:
        raise errors.UserSelectionRequiredError(detail="所选用户不存在，请重新选择")
    return user
```

- 服务层**不引入 FastAPI**（不 import `HTTPException`、`Request`、`Depends`），保证可以被脚本、Agent、测试直接调用。

### 4.4 仓储层与真正下发的 SQL

`app/identity/repositories/identity.py:19`

```python
async def list_users(self) -> list[User]:
    return (await self._session.scalars(
        select(User).order_by(User.id.asc())
    )).all()
```

执行细节：

1. `select(User)` 生成 ORM 查询：选中 `users` 映射的全部列。
2. `.order_by(User.id.asc())` 生成 `ORDER BY users.id ASC`，保证每次返回顺序稳定。
3. `session.scalars(...)` 执行 SQL，并只取“每行第一列对应的 ORM 实体”；返回的是 `ScalarResult[User]`。
4. `.all()` 把结果**物化**成 `list[User]`，此时 SQL 已经执行完。

实际下发的 SQL 近似为：

```sql
SELECT users.id,
       users.username,
       users.doris_role_name
FROM users
ORDER BY users.id ASC;
```

单条查询（`get_user_by_id`）用的则是：

```python
await self._session.scalar(select(User).where(User.id == user_id))
```

- `Where` 条件通过 ORM 表达式构造，参数由 SQLAlchemy 以绑定参数方式下发，**不做字符串拼接**。
- 查不到返回 `None`，由服务层决定抛什么异常。

> 注意一处“注释与实现不一致”：`get_user_by_id` 的注释提到 `execution_options(populate_existing=True)`，但代码里没有。当前会话每条请求新建、读取后又没有并发修改同一实体的场景，所以不影响结果；如果以后出现“同一会话内需要强制刷新缓存对象”的需求，再补上。学习时以代码为准。

### 4.5 数据模型：数据库实体 vs 响应模型

**数据库实体**（`app/identity/models/account.py:12`）：

```python
class User(AuthBase):
    __tablename__ = "users"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    username: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    doris_role_name: Mapped[str] = mapped_column(
        ForeignKey("doris_query_identities.role_name", ondelete="RESTRICT"),
        nullable=False,
    )
```

- `id` 故意 `autoincrement=False`：由初始化脚本写死 1/2/3，重跑脚本 ID 不变。
- `doris_role_name` 外键指向 `doris_query_identities.role_name`：**角色表是主表，用户表是子表**。删角色时如果还有用户引用，会被 `RESTRICT` 拦住。
- 实体上还挂着 Doris 查询凭据的关联角色，但 `list_users()` **不 join**，因为列表接口只需要三个字段。

**响应模型**（`app/identity/api/schemas.py:7`）：

```python
class UserResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    username: str
    doris_role_name: str
```

- `from_attributes=True`：允许 `model_validate(orm_object)` 直接读取对象属性，而不要求先转成 `dict`。
- 响应模型是**对外契约**：只暴露 `id / username / doris_role_name`。以后 `users` 表加手机号、密码哈希等字段，只要不改 `UserResponse`，就不会泄露到接口。
- 实际返回：

```json
[
  { "id": 1, "username": "张三", "doris_role_name": "dataagent_growth" },
  { "id": 2, "username": "李四", "doris_role_name": "dataagent_operation" }
]
```

**完整的数据形态变化**：

```
PG 行 (1, '张三', 'dataagent_growth')
  → ORM User(id=1, username='张三', doris_role_name='dataagent_growth')
  → UserResponse(...)，Pydantic 校验 3 个字段
  → JSON 对象
```

### 4.6 会话、事务与只读

- `PostgresClientManager` 的 session 工厂配置了 `expire_on_commit=False`。
- 当前 `GET /api/v1/users` 只读，没有显式 `commit`。SQLAlchemy 在第一次查询时自动开启事务，退出 `async with session` 时回滚/关闭；对只读查询没有影响。
- **事务归调用方**：仓储自己不 `commit`、不 `rollback`。写操作的正确姿势见第 6.5 节的元数据导入：

```python
async with session.begin():          # 调用方开启事务
    await repo.replace_catalog(...)  # 仓储只执行语句
# 正常退出自动 commit，异常自动 rollback
```

---

## 5. 错误链路：异常如何变成 problem+json

### 5.1 三层异常处理器

`app/shared/errors/exc_handlers.py` 注册了四个处理器（按异常类型匹配，Starlette 会沿异常类的 MRO 查找最匹配的处理函数）：

| 异常 | 处理器 | 输出 |
| --- | --- | --- |
| `ProblemError` 及其子类 | `_problem_error_handler` | 按类上声明的 `status` 输出 problem+json |
| `RequestValidationError` | `_validation_error_handler` | 422，`extensions.errors` 带明细 |
| 原生 `HTTPException` | `_http_exception_handler` | 包装成同格式 |
| 其它 `Exception` | `_unhandled_exception_handler` | 500，对外隐藏细节，服务端记完整堆栈 |

### 5.2 `GET /api/v1/users` 相关的失败场景

| 场景 | 发生位置 | 结果 |
| --- | --- | --- |
| 数据库连不上 | 启动 `init_tables()` | 应用启动失败，不进请求阶段 |
| 查询执行报错 | 仓储 `session.scalars` | 兜底 500，日志含堆栈 |
| 头部 `X-User-ID` 缺失（未来接口） | `_get_current_user` | 401 `user-selection-required` |
| `X-User-ID` 为 `0` / 负数 / 非整数 | 参数校验（`gt=0`） | 422 `validation-error` |
| 用户 ID 不存在 | `IdentityService.get_user_or_raise` | 401 `user-selection-required`，detail 为“所选用户不存在，请重新选择” |

401 响应示例：

```json
{
  "type": "user-selection-required",
  "title": "未选择有效用户",
  "status": 401,
  "detail": "所选用户不存在，请重新选择",
  "instance": "/api/v1/chat/stream"
}
```

422 响应示例：

```json
{
  "type": "validation-error",
  "title": "参数校验失败",
  "status": 422,
  "detail": "请求参数不符合接口要求",
  "instance": "/api/v1/chat/stream",
  "errors": [
    { "type": "greater_than", "location": ["header", "X-User-ID"], "message": "Input should be greater than 0" }
  ]
}
```

500 响应只返回通用文案，**不会**把连接串、SQL、密码带出去；排查看 `logs/YYYY-MM-DD.jsonl`。

### 5.3 为什么有些异常故意不继承 `ProblemError`

`QueryPrincipalNotConfiguredError`、`DorisCredentialError` 继承的是 `RuntimeError`：

- 它们表示“服务端数据没配全 / 密钥不对”，不是用户请求的错。
- 继承 `RuntimeError` → 走兜底 500 → 对外统一“服务器内部错误”，对内记录堆栈告警。
- 业务代码可以 `except` 它们做转译，但默认不会把内部细节变成响应。

---

## 6. 第二条链路：元数据从 Doris 导入 PostgreSQL（离线批处理）

这条链路**不是 HTTP 接口**，而是元数据建设主线。正式入口：

```bash
uv run python -m scripts.import_metadata --full --config conf/meta_config.yaml
uv run python -m scripts.import_metadata --incremental
```

自检脚本：

```bash
uv run python -m app.metadata.check_metadata_source
uv run python -m app.metadata.check_metadata_index
uv run python -m app.metadata.check_metadata_recall
```

> 新服务 `MetaIndexService` 使用 `_build_metadata()`；下文出现的 `_build_catalog()` 是旧自检脚本 `check_metadata_source` 的路径。

### 6.1 总流程

```mermaid
flowchart LR
    Y[conf/meta_config.yaml] --> V[MetaConfig 校验]
    V --> B[_build_catalog]
    D[(Doris ecommerce)] -->|information_schema / 样例| B
    B --> E[TableInfo / ColumnInfo / MetricInfo]
    E -->|replace_catalog 事务| P[(PostgreSQL meta)]
    P --> R[回读校验 list/get]
```

### 6.2 第一步：YAML 契约校验

`app/metadata/config.py` 用 Pydantic 定义 `MetaConfig`，并开启 `extra="forbid"`：

- YAML 里多一个没定义的 key，启动/导入直接报错，避免拼写错误被静默忽略。
- `TableConfig.role` 只允许 `fact` / `dim`。
- `ColumnConfig` 有 `model_validator`：`reference_t_name` 和 `reference_c_name` **必须同时有或同时无**。
- 指标通过 `relevant_columns: [{t_name, c_name}]` 声明依赖字段。

`conf/meta_config.yaml` 是生成产物（文件头注明由脚本根据 Doris DDL 生成），**不要手改**。

### 6.3 第二步：Doris 读取层 `SourceDorisRepo`

`app/metadata/repositories/source_doris.py` 只读 Doris，构造时接收一个 `AsyncConnection`：

```python
async with doris.engine.connect() as connection:
    source = SourceDorisRepo(connection)
```

提供的能力：

| 方法 | 作用 | 关键 SQL |
| --- | --- | --- |
| `table_exists` | 表是否存在 | `select exists(select 1 from information_schema.tables where table_schema = database() and table_name = :table_name)` |
| `get_primary_key_columns` | 取 Doris `UNIQUE KEY` 作为逻辑主键 | `column_key = 'UNI'`，按 `ordinal_position` 保序 |
| `get_column_types` | 字段名 → 字段类型 | 查 `information_schema.columns` |
| `get_table_columns_sample_values` | 每列取至多 N 条非空去重样例 | `select ... from table limit N` |
| `get_value_sync_upper_bound` | 取游标列当前最大水位 | `select max(cursor) from table` |
| `iter_column_value_batches` | 全量流式读 distinct 取值 | `select distinct col ...` + `stream_scalars` + `partitions` |
| `iter_changed_column_value_batches` | 按 `(lower, upper]` 增量流式读 | 参数绑定上下界 |

两个安全细节：

- **值用参数绑定**（`:table_name`、`:upper_bound`），防止 SQL 注入。
- **标识符（表名、列名）不能参数绑定**，所以用 `_quote_identifier()` 走数据库方言的 `quote_identifier`，自动加反引号并转义内部反引号；同时拒绝空字符串和 `\x00`。

样例 SQL 形如：

```sql
SELECT `date_key`, `calendar_year` FROM `dim_date` LIMIT 10;
```

### 6.4 第三步：内存实体装配 `_build_catalog`

`app/metadata/check_metadata_source.py:28`：

1. 遍历 `config.tables`。
2. `table_exists` 校验源表；不存在直接 `SystemExit`。
3. `get_column_types` 取字段类型。
4. `get_table_columns_sample_values` 取样例；`serialize_column_examples` 把 `date/datetime → isoformat`、`Decimal → float`，再按 `str` 排序，保证多次导入落库结果稳定。
5. 为每张表构造 `TableInfo`（含 `UNI` 主键、角色、描述、增量游标列）。
6. 为每个字段构造 `ColumnInfo`（类型、描述、样例、别名、取值索引开关、外键引用）。
7. 为每个指标构造 `MetricInfo`，把 `relevant_columns` 转成 `ColumnReference`。

产物是三个列表：`list[TableInfo]`、`list[ColumnInfo]`、`list[MetricInfo]`。

### 6.5 第四步：写入 PG 与事务边界

```python
async with meta.session() as session:
    repo = MetaPGRepo(session)
    async with session.begin():
        await repo.replace_catalog(tables, columns, metrics)
```

`MetaPGRepo.replace_catalog()`（`postgres.py:49`）是唯一的批量写入口：

1. **按“子表 → 主表”清空旧目录**：
   `ColumnMetric → ColumnInfo → MetricInfo → TableInfo`。
   顺序反了会被外键拦住。
2. `add_all(tables)` + `flush()`：先让表主记录在事务内存在，字段外键才有得挂。
3. **处理字段的循环引用**：
   - 先把每个字段的 `reference_t_name / reference_c_name` 暂存并置空；
   - `add_all(columns)` + `flush()` 插入；
   - 再回填引用属性，后续 `flush()` 生成 `UPDATE`。
4. `add_all(metrics)` + `flush()`。
5. 遍历 `metric.relevant_columns` 生成 `ColumnMetric` 关联行，批量插入。
6. 调用方 `session.begin()` 退出时统一 `commit`；任何一步异常整个事务回滚，旧目录保持原状。

> 这就是“仓储不自己开事务”的意义：`replace_catalog` 内部的多次 `flush` 必须处于**同一个事务**，否则删一半、插一半会留下坏数据。

### 6.6 第五步：回读校验

导入完成后脚本立刻用同一仓储回读：

- `list_table_infos()` / `list_column_infos()` / `list_metric_infos()`
- `get_table_info("dim_date")` / `get_column_info("dim_date", "date_key")`
- `list_metric_infos()` 内部调用 `_load_metric_references()`：用一次 `IN` 查询把全部指标的关联字段取回，再按指标名分组回填，**避免 N+1 查询**。
- 最后直接 `select count(*) from column_metric` 核对关联行数。

### 6.7 这条链路与 HTTP 链路的关系

```
身份链路（HTTP，已实现）       GET /api/v1/users → auth.users
元数据链路（离线，进行中）     YAML + Doris → meta.*   ← 当前开发重点
查询链路（未实现）             用户 → Doris 查询身份 → 执行 SQL → 结果
```

元数据链路为未来的 Agent 提供“表、字段、指标、样例、关联关系”的语义目录；查询链路才会真正拿用户身份去 Doris 执行 `SELECT`。

---

## 7. 未来查询链路：身份 → Doris 查询凭据（零件已就位，尚未接线）

### 7.1 设计中的完整链路

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant API as FastAPI 业务接口
    participant DEP as _get_current_user
    participant S as IdentityService
    participant REPO as IdentityPGRepo
    participant CIPHER as DorisCredentialCipher
    participant REG as DorisQueryClientRegistry
    participant D as Doris

    C->>API: POST /api/v1/chat/stream (X-User-ID: 1)
    API->>DEP: CurrentUserDep
    DEP->>S: get_user_or_raise(1)
    S->>REPO: get_user_by_id(1)
    REPO-->>S: User(doris_role_name='dataagent_growth')
    S-->>DEP: User
    API->>S: get_query_principal(1, cipher)
    S->>REPO: get_query_identity('dataagent_growth')
    REPO-->>S: DorisQueryIdentity(密文)
    S->>CIPHER: decrypt(密文)
    CIPHER-->>S: 明文密码（只在内存）
    S-->>API: ResolvedQueryPrincipal(role_name, query_user, password)
    API->>REG: get_or_create(role_name, query_user, password)
    REG-->>API: 角色专属 Doris 连接池
    API->>D: 执行只读 SQL
    D-->>API: 结果行
```

### 7.2 已实现的零件

| 零件 | 位置 | 状态 |
| --- | --- | --- |
| `CurrentUserDep`：把 `X-User-ID` 变成 `User` | `identity/api/dependencies.py:48` | 已定义，尚无路由使用 |
| `IdentityService.get_query_principal()` | `identity/services/identity.py:33` | 已实现 |
| `DorisCredentialCipher`：Fernet 加解密 | `identity/services/credential.py` | 已实现，但 runtime 未实例化 |
| `ResolvedQueryPrincipal`：解密后的内存凭据 | `identity/models/doris.py:30` | 已实现，`password` 的 `repr=False` |
| `DorisQueryClientRegistry`：按角色缓存查询连接池 | `shared/clients/doris_client_manager.py` | 已实现，未接入 runtime |

### 7.3 当前已知缺口（学习时请留意）

1. **`_get_query_identity` 调用了不存在的方法**

   `identity/services/identity.py:49`：

   ```python
   user = await self._repo.get_user_or_raise(user_id)
   ```

   `IdentityPGRepo` 只有 `get_user_by_id()`，没有 `get_user_or_raise()`；服务层自己才有 `get_user_or_raise()`。
   因为 `get_query_principal()` 还没有路由调用，这个错误目前不会在运行中暴露。正确写法应是：

   ```python
   user = await self.get_user_or_raise(user_id)
   ```

   或者显式 `get_user_by_id` + 判空。

2. **`DorisCredentialCipher` 没有在 `runtime.py` 中创建**

   `cfg.doris_credentials.encryption_key` 已配置；`WebResources` 现在有 `auth` / `meta` / `embedding` / `es` / `recall`，但仍没有 cipher、没有 Doris 查询连接池注册表。

3. **`DorisQueryClientRegistry` 没有持有者**

   未来应放到 `WebResources` 里，随应用启动创建、退出关闭；角色连接池的凭据变更需要重启应用。

4. **还没有任何业务路由**

   `chat/*`、`query/*` 文件目前只有 `__init__.py`。README 里的接口契约是前端已经按它开发的**目标契约**，不是现状。

---

## 8. 现状检查清单与容易踩的坑

### 8.1 已定义但未注册的能力

- **追踪中间件未挂载**：`app/shared/observability/trace.py` 定义了 `middleware()`，会生成/透传 `X-Request-ID`、`X-Trace-ID` 并写入 `ContextVar`，但 `main.py` **没有** `app.middleware("http")(middleware)`。当前请求日志里的 `request_id/trace_id` 会是空值。接线方式：

  ```python
  from app.shared.observability.trace import middleware
  app.middleware("http")(middleware)
  ```

- **CORS 未启用**：`conf/app_config.yaml` 有 `cors_origins`，但 `main.py` 没有 `CORSMiddleware`。前后端联调如果走同源代理没问题；分开部署时需要补。

### 8.2 数据库相关

- `create_all` 只建表、不改表；字段变更要靠脚本或迁移工具。
- 仓储不管理会话、不提交事务；会话必须由请求依赖或脚本的 `async with` 管理。
- 不要在路由里直接 `session.commit()`；事务边界应放在服务层或调用方。
- `PostgresClientManager` 是进程单例；不要在每个请求里新建 engine，否则连接池会爆炸。
- 敏感信息：`ResolvedQueryPrincipal.password` 的 `repr=False`，但仍不要在日志里手动格式化整个对象；`ProblemError` 的 detail 也不要带密码。

### 8.3 响应模型相关

- `response_model` 会过滤掉模型未声明的字段——这是防泄露的关键，不要为了省事直接返回 ORM 对象。
- `from_attributes=True` 只影响“怎么读”，不改变“读哪些”；字段白名单仍由模型定义决定。
- 路径尾斜杠：`@router.get("")` + prefix 才是 `/api/v1/users`；写成 `"/"` 会多一个斜杠。

### 8.4 测试现状

`tests/` 目前只有 `__init__.py`，没有实际用例。建议先补三类最小测试：

1. **仓储层**：用事务回滚的测试库，验证 `list_users` 顺序、`replace_catalog` 的循环引用回填。
2. **服务层**：验证用户不存在时抛 `UserSelectionRequiredError`。
3. **接口层**：`TestClient` 验证 200 响应字段、401/422 的 problem+json 结构。

---

## 9. 源码索引

| 关注点 | 文件 | 入口 |
| --- | --- | --- |
| 应用创建、路由挂载 | `main.py` | `_create_app()` / `_register_routes()` |
| 启动资源、会话生命周期 | `app/runtime.py` | `lifespan()` / `_create_resources()` |
| 资源注入 | `app/dependencies.py` | `get_web_resources()` / `WebResourcesDep` |
| 用户列表接口 | `app/identity/api/router.py` | `list_users()` |
| 响应模型 | `app/identity/api/schemas.py` | `UserResponse` |
| 服务组装、`X-User-ID` | `app/identity/api/dependencies.py` | `get_identity_service()` / `_get_current_user()` |
| 身份业务逻辑 | `app/identity/services/identity.py` | `list_users()` / `get_user_or_raise()` / `get_query_principal()` |
| 凭据加解密 | `app/identity/services/credential.py` | `DorisCredentialCipher` |
| 用户/身份仓储 | `app/identity/repositories/identity.py` | `IdentityPGRepo` |
| 用户/凭据 ORM | `app/identity/models/account.py`、`doris.py` | `User` / `DorisQueryIdentity` / `ResolvedQueryPrincipal` |
| PG 连接池与建表 | `app/shared/clients/postgres_client_manager.py` | `PostgresClientManager` |
| 异常与响应格式 | `app/shared/errors/base.py`、`exc_handlers.py` | `ProblemError` / `register_exception_handlers()` |
| 元数据 YAML 契约 | `app/metadata/config.py` | `MetaConfig` |
| 元数据 ORM | `app/metadata/models/catalog.py` | `TableInfo` / `ColumnInfo` / `MetricInfo` / `ColumnMetric` |
| 元数据 PG 仓储 | `app/metadata/repositories/postgres.py` | `MetaPGRepo.replace_catalog()` / `list_*()` |
| Doris 读取仓储 | `app/metadata/repositories/source_doris.py` | `SourceDorisRepo` |
| 元数据导入自检 | `app/metadata/check_metadata_source.py` | `_build_catalog()` / `main()` |
| 元数据索引同步 | `app/metadata/services/index.py` | `MetaIndexService.import_full()` / `import_incremental_values()` |
| 元数据导入脚本 | `scripts/import_metadata.py`、`app/metadata/runtime.py` | `--full` / `--incremental` + Redis 锁 |
| 语义召回服务 | `app/metadata/services/search.py` | `SemanticResourceRecallService.recall()` |
| 召回 handler/provider | `app/metadata/services/recall_handler.py`、`app/metadata/providers.py` | `SemanticRecallHandler` / `build_semantic_resource_recall_service()` |
| 召回/索引自检 | `app/metadata/check_metadata_index.py`、`check_metadata_recall.py` | 局部索引 / 召回自检 |
| Doris 连接池/角色注册表 | `app/shared/clients/doris_client_manager.py` | `DorisClientManager` / `DorisQueryClientRegistry` |

---

## 10. 自测命令

```bash
# 启动（需要 conf/.env 和可达的 PG；启动时会建缺失表）
uv run main.py

# 用户列表
curl -s http://localhost:7001/api/v1/users | python -m json.tool

# 未来需要身份的接口示例（当前 404，因为路由还没实现）
curl -s -H 'X-User-ID: 1' http://localhost:7001/api/v1/chat/ls

# 缺少/非法 X-User-ID 的校验行为（未来接口上验证）
curl -s -H 'X-User-ID: 0' http://localhost:7001/api/v1/users

# 元数据正式导入（带 Redis 互斥锁）
uv run python -m scripts.import_metadata --full --config conf/meta_config.yaml
uv run python -m scripts.import_metadata --incremental

# 元数据自检
uv run python -m app.metadata.check_metadata_source
uv run python -m app.metadata.check_metadata_index
uv run python -m app.metadata.check_metadata_recall

# 质量检查
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run pytest
```

---

## 11. 记住这一条主线

> **路由只认依赖，服务只认仓储，仓储只认会话，会话归请求/调用方。**
>
> 数据方向是：
> `HTTP → dependency → service → repository → session → SQL → ORM → response_model → JSON`
>
> 排查问题时按这个顺序定位：
> 路径 404 → 看 `include_router` 和装饰器；
> 422 → 看参数类型与 `gt/alias`；
> 401 → 看 `_get_current_user` 与 `get_user_or_raise`；
> 500 → 看 JSONL 日志里的 `exc_type` 和堆栈；
> 数据不对 → 看仓储 SQL 与响应模型字段白名单。
