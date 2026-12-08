# DataAgent

面向电商数仓的智能数据查询与分析 Agent。用户用自然语言提问，系统自动完成**元数据理解 → SQL 取数 → 统计分析 → 结果审查 → 报告交付**。

后端基于 FastAPI + LangGraph/DeepAgents，数据侧对接 Apache Doris、PostgreSQL、Redis 与 Elasticsearch；分析产物落在按用户隔离的 Docker 沙箱中；前端为 React 单页应用，提供会话、流式输出、文件与图表展示。

---

## 当前进度

项目按章节迭代，公共底座、身份、元数据、只读取数与沙箱模块已落地，会话与 Agent 编排的服务层已完成，HTTP 路由正在接入：

| 模块 | 状态 | 说明 |
| --- | --- | --- |
| `app/shared` | ✅ 已完成 | 配置、客户端、错误体系、可观测性、契约、数据库基类 |
| `app/identity` | ✅ 已完成 | 用户模型、PG 仓储、Fernet 凭据加解密、`GET /api/v1/users`；预置数据待补齐 |
| `app/metadata` | ✅ 已完成 | `meta_config.yaml` 校验、表/字段/指标 ORM 与 PG 仓储、Doris 源读取、ES 三类索引、全量/增量导入、RRF 语义召回与自检脚本 |
| `app/query` | ✅ 已完成 | `sqlglot` 只读校验、Doris 流式执行、CSV 产物写入沙箱、按角色凭据执行；Guard 单测 |
| `app/sandbox` | ✅ 已完成 | 每用户 Docker 沙箱、容器池与空闲回收、Redis 归属租约、tar 归档、资源配额 |
| `app/assistant` | 🚧 服务层完成 | 四角色 Agent 装配、召回/SQL/Shell 工具、会话生命周期、Run 注册表与事件重放、标题与清理任务、`check_run` 自检；HTTP 路由与 runtime 装配待接入 |
| `main.py` / `app/runtime.py` | 🚧 部分接入 | FastAPI 入口、统一异常与日志、资源生命周期；当前资源包含身份库、元数据库、Embedding、ES 与召回处理器，沙箱/Agent/查询尚未挂载 |
| `web/` | ✅ 可直接使用 | 前端工程（当前为本地目录，未纳入版本库） |
| `dbmock/` | ✅ 可直接使用 | 45 表电商模拟数仓生成器（当前为本地目录，未纳入版本库） |

> 后端已可启动，可访问 `/docs` 与 `GET /api/v1/users`。对话、取数、沙箱等能力已在服务层实现，但除用户列表外的 HTTP 路由尚未注册；`app/identity` 的预置用户与 Doris 凭据初始化脚本仍在完善，数据写入 `auth` 库后用户列表才会有内容。

---

## 架构概览

```mermaid
flowchart TD
    U[用户] --> W[Web 前端<br/>React + Vite]
    W -->|REST + SSE<br/>X-User-ID| API[FastAPI 后端]
    API --> ID[Identity<br/>用户与 Doris 凭据]
    ID --> PGA[(PostgreSQL<br/>auth)]
    API -.->|对话路由待接入| P[Planner]
    P -->|task| E[Explorer]
    P -->|task| A[Analyst]
    P -->|task| R[Reviewer]
    E -->|recall_context| M[元数据语义召回]
    M --> PGM[(PostgreSQL<br/>meta)]
    M --> ES[(Elasticsearch)]
    E -->|execute_sql 只读| D[(Apache Doris)]
    A --> SB[Docker 分析沙箱]
    R --> SB
    P --> LGC[(PostgreSQL<br/>langgraph checkpoint)]
    API --> RD[(Redis)]
    API --> LLM[LLM / Embedding 服务]
```

- **Identity**：根据请求头 `X-User-ID` 解析预定义用户，读取并解密其 Doris 查询账号。
- **Planner**：理解目标、拆解任务、委派专业 Agent 并汇总交付，不直接写或执行 SQL。
- **Explorer**：语义召回确认口径，通过 `execute_sql` 执行只读 SQL，交付完整 CSV 与结构说明。
- **Analyst**：在沙箱内统计分析、归因下钻、绘图与生成自包含 HTML 报告。
- **Reviewer**：独立复核数据、SQL、计算过程与产物一致性。
- 专业 Agent 的提示词位于 `resources/assistant/`，分析技能位于 `resources/assistant/analyst/skills/`。
- 虚线表示调用链已实现但 FastAPI 路由尚未接入；当前仅 `GET /api/v1/users` 对外提供。

---

## 技术栈

| 层次 | 选型 |
| --- | --- |
| 运行时 | Python 3.13、uv |
| Web / Agent | FastAPI、Uvicorn、LangGraph、DeepAgents、LangChain、`langgraph-checkpoint-postgres` |
| 数据访问 | SQLAlchemy 2（async）、asyncmy、psycopg 3、`sqlglot` |
| 配置与校验 | Pydantic 2、OmegaConf、python-dotenv |
| 存储 | Apache Doris、PostgreSQL、Redis、Elasticsearch |
| 沙箱 | Docker SDK for Python、Docker 数据卷与 tar 归档 |
| 安全 | cryptography（Fernet 凭据加密）、SQL 只读语法校验 |
| 模型 | DeepSeek（OpenAI 兼容接口）、BGE-M3 Embedding（SiliconFlow） |
| 可观测性 | Loguru（控制台 + JSONL）、请求/链路 ID 上下文 |
| 前端 | React 19、TypeScript、Vite 7、Tailwind CSS、Zustand |
| 工程工具 | Ruff、Pyright、pytest、Biome、Vitest |

---

## 目录结构

```text
.
├── app/
│   ├── shared/                    # 公共底座（已完成）
│   │   ├── config/app_config.py   # app_config.yaml + .env 加载与校验
│   │   ├── clients/               # Doris / PostgreSQL / ES / Embedding 客户端
│   │   ├── errors/                # ProblemError + 全局异常处理器
│   │   ├── observability/         # 日志、链路上下文、请求追踪中间件
│   │   ├── contracts/             # 跨模块共享契约（AgentType 等）
│   │   ├── database/base.py       # AuthBase / MetaBase / AssistantBase 声明基类
│   │   └── async_runtime.py       # 事件循环与异步运行辅助
│   ├── dependencies.py            # WebResources 依赖注入
│   ├── identity/                  # 用户身份与 Doris 查询凭据
│   │   ├── api/                   # GET /api/v1/users、X-User-ID 依赖
│   │   ├── models/                # users、doris_query_identities
│   │   ├── repositories/          # 身份与 Doris 源仓储
│   │   └── services/              # 身份解析、Fernet 加解密
│   ├── metadata/                  # 元数据目录与语义召回
│   │   ├── config.py              # meta_config.yaml 结构校验
│   │   ├── models/                # 目录 ORM（catalog）与索引/召回 DTO（search）
│   │   ├── repositories/          # PG 目录、Doris 源、ES 字段/指标/取值索引
│   │   ├── services/              # 全量/增量导入、5 路召回与 RRF
│   │   ├── providers.py           # 目录快照与召回服务装配
│   │   ├── runtime.py             # 导入脚本资源生命周期与 Redis 锁
│   │   └── check_metadata_*.py    # 元数据链路自检脚本
│   ├── query/                     # 受控只读查询
│   │   ├── services/              # 语法 Guard、流式执行、凭据编排
│   │   ├── repositories/doris.py  # 服务端游标流式读取
│   │   ├── models/                # 校验结果、执行选项与结果摘要
│   │   └── errors.py              # 超时/无权限/被拒/结果结构异常
│   ├── sandbox/                   # Docker 分析沙箱
│   │   ├── manager.py             # 容器池、产物读写、会话目录删除
│   │   ├── backend.py             # Agent 文件系统与 Shell 后端
│   │   ├── archive.py             # 目录打包、UID 映射与安全解包
│   │   ├── ownership.py           # Redis 归属租约与短锁
│   │   └── scripts.py             # 沙箱内命令脚本
│   ├── assistant/                 # 会话、Run 与 Agent 编排
│   │   ├── agents/                # Planner/Specialist 装配、提示词、工具
│   │   ├── middleware/            # 消息上下文、任务活动事件
│   │   ├── models/                # chat 事件/消息、会话目录
│   │   ├── repositories/          # 会话目录 PG 仓储
│   │   ├── services/              # 会话生命周期、Run、后台任务、标题
│   │   ├── messages.py            # 消息投影、产物标记、流式分片
│   │   ├── errors.py              # 会话/Run 业务错误
│   │   └── check_run.py           # Run 与生命周期自检
│   └── runtime.py                 # 应用资源装配与 lifespan
├── conf/
│   ├── app_config.yaml            # 应用配置（端口、连接、模型、沙箱等）
│   ├── meta_config.yaml           # 元数据目录定义（由 Doris DDL 生成，勿手改）
│   └── .env.example               # 环境变量模板
├── resources/assistant/           # 四角色提示词与分析师技能
├── scripts/
│   ├── import_metadata.py         # 元数据全量/增量导入
│   ├── recall_debug.py            # 手动跑一次语义召回并打印各通道命中
│   └── init_db.py                 # 数据库初始化脚本（完善中）
├── 文档/                          # API 链路、分层、元数据与 ES 设计文档
├── dbmock/                        # 模拟数仓生成器（本地目录）
├── web/                           # 前端工程（本地目录）
├── tests/                         # 后端测试（当前覆盖 Query Guard）
├── main.py                        # FastAPI 入口
├── pyproject.toml
└── uv.lock
```

---

## 快速开始

### 1. 环境要求

- Python **3.13** 与 [uv](https://docs.astral.sh/uv/)
- Node.js **20.19+ / 22.12+**（Vite 7 要求）与 npm
- 可访问的 Doris、PostgreSQL（`auth` / `meta` / `langgraph` 三个库）、Redis、Elasticsearch
- 使用沙箱前需要 Docker（本机或远程 Docker 宿主），并预置镜像 `dataagent-sandbox:latest`（镜像名见 `app/sandbox/constants.py`；仓库当前不包含镜像构建文件）

### 2. 安装后端依赖

```bash
uv sync
```

### 3. 配置环境变量

```bash
cp conf/.env.example conf/.env
```

在 `conf/.env` 中补齐密钥：

| 变量 | 用途 |
| --- | --- |
| `POSTGRES_PASSWORD` | PostgreSQL 密码（`auth` / `meta` / `langgraph` 共用） |
| `REDIS_PASSWORD` | Redis 密码（元数据导入锁、沙箱归属锁） |
| `ELASTIC_PASSWORD` | Elasticsearch 内置用户 `elastic` 的密码 |
| `DORIS_ADMIN_PASSWORD` | Doris 管理账号密码（元数据读取） |
| `DORIS_CREDENTIAL_ENCRYPTION_KEY` | Doris 查询凭据的 Fernet 加密密钥 |
| `DEEPSEEK_API_KEY` | 语言模型 API Key |
| `SILICONFLOW_API_KEY` | Embedding 服务 API Key |

生成 Fernet 密钥：

```bash
uv run python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())'
```

可选覆盖项：`SANDBOX_REDIS_URL`、`SANDBOX_DOCKER_HOST`（留空连接本机 Docker）。

连接地址、模型名、CORS 等非密钥配置在 `conf/app_config.yaml` 中统一维护；`.env` 只负责注入密钥。配置采用 `extra="forbid"` 校验，出现未知字段会直接启动失败。

### 4. 初始化元数据

启动前需要把元数据目录写入 PostgreSQL、并构建 Elasticsearch 索引：

```bash
# 全量：校验 conf/meta_config.yaml → Doris 读取 → PG 目录替换 → 重建三类 ES 索引
uv run python -m scripts.import_metadata --full

# 增量：按字段取值水位只更新取值索引（适合定时任务）
uv run python -m scripts.import_metadata --incremental
```

全量模式可用 `--config path/to/meta_config.yaml` 指定其它 YAML。导入过程通过 Redis 租约锁串行执行，第二个进程会直接报错退出。

### 5. 准备模拟数据（可选）

`dbmock/` 是一个独立的数仓数据生成器，可在 Doris 中创建 `ecommerce` 库的 **45 张业务表**并生成连续月份数据。

```bash
cd dbmock
uv sync

# 按 dbmock/README.md 创建 dbmock/.env，至少包含：
# DB_HOST / DB_PORT / DB_USER / DB_PASSWORD / DB_NAME

uv run scripts/init_db.py                                  # 重建库表
uv run main.py --start-month 2026-01 --end-month 2026-08   # 首次生成
uv run main.py --end-month 2026-09                         # 追加月份
uv run main.py --start-month 2026-01 --end-month 2026-08 --smoke  # 5% 规模验证
```

也可使用 `make init-db`、`make generate start=... end=...`、`make smoke ...`。`data/` 中的数据文件通过 Git LFS 管理，首次使用前需执行 `git lfs install && git lfs pull`。完整说明见 [`dbmock/README.md`](dbmock/README.md)。

### 6. 启动前端

```bash
cd web
npm install
npm run dev
```

前端开发服务器端口与后端联调代理：

- 前端端口：`web/src/config/settings.ts` 中的 `VITE_SERVER_PORT`（默认 `7001`）。
- 代理目标：环境变量 `VITE_APP_PROXY`（默认 `http://localhost:70001`）。
- 后端端口：`conf/app_config.yaml` 的 `port`（默认 `7001`）。

默认前后端端口相同，联调前请调整其中一个端口，并确保代理指向实际后端，例如在 `web/.env.local` 中写入：

```dotenv
VITE_APP_PROXY=http://localhost:7001
```

### 7. 启动后端

```bash
uv run main.py
```

启动后会连接 `auth` / `meta` 两个库并自动创建缺失的表，同时构造 Embedding、Elasticsearch 与语义召回资源；数据库不可达会直接启动失败。启动后可访问：

- API 文档：<http://localhost:7001/docs>
- 用户列表：<http://localhost:7001/api/v1/users>

开发时可用热重载：

```bash
uv run uvicorn main:app --host 0.0.0.0 --port 7001 --reload
```

> 预置用户与 Doris 查询凭据需要写入 `auth` 库；初始化脚本尚在完善，未写入数据时 `/api/v1/users` 返回空列表。

### 8. 自检脚本

以下脚本会连接真实服务，建议在配置完成后按需运行：

```bash
# 元数据：YAML → Doris 读取 → PG 目录落库
uv run python -m app.metadata.check_metadata_source

# 元数据：字段/指标向量索引 + 取值索引 + 两种检索
uv run python -m app.metadata.check_metadata_index

# 元数据：一次召回打通全文、向量、取值三条通道（需先全量导入）
uv run python -m app.metadata.check_metadata_recall

# 助手：Run 注册表、事件流、会话生命周期与后台任务
# 生命周期部分连真 PG，在临时 schema 中建表，跑完自动 DROP
uv run python -m app.assistant.check_run

# 手动跑一次语义召回，打印每一路命中与最终上下文
uv run python -m scripts.recall_debug
```

静态检查与测试：

```bash
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run pytest
```

---

## 配置说明

`conf/app_config.yaml` 覆盖以下配置组：

- **服务**：监听端口、CORS Origin、日志级别与滚动策略。
- **连接**：Doris 管理连接、三个 PostgreSQL 库（`auth` / `meta` / `langgraph`）、Elasticsearch、Embedding、Redis。
- **元数据**：`metadata.redis_url` 用作全量/增量导入的租约锁。
- **安全**：Doris 查询凭据的加密密钥、沙箱 Docker 宿主与沙箱 Redis（`sandbox.redis_url` / `sandbox.docker_host`）。
- **模型**：`lm_config.models` 声明可用模型，`lm_config.use` 指定默认模型，`agent.specialists` 为各专业 Agent 选择模型（`default` 表示跟随默认模型）。

PostgreSQL 按职责分库：

- `auth`：预定义用户 `users` 与 Doris 查询身份 `doris_query_identities`；
- `meta`：元数据目录 `table_info`、`column_info`、`metric_info`、`column_metric`；
- `langgraph`：会话目录 `conversations` 与 LangGraph checkpoint（服务层已实现，HTTP 接入后生效）。

`conf/meta_config.yaml` 由 Doris DDL 与语义规则生成，描述表角色、字段说明、别名及是否索引取值，**请勿手工编辑**；导入后写入 `meta` 库，并用于构建 Elasticsearch 语义索引。

---

## 核心设计

### 错误处理

所有异常统一输出 RFC 9457 Problem Details（`application/problem+json`）：

```json
{
  "type": "validation-error",
  "title": "参数校验失败",
  "status": 422,
  "detail": "请求参数不符合接口要求",
  "instance": "/api/v1/chat/create",
  "errors": [{ "type": "missing", "location": ["body", "query"], "message": "Field required" }]
}
```

业务代码抛出 `ProblemError` 即可；参数校验、原生 `HTTPException` 与未捕获异常由 `register_exception_handlers()` 兜底。5xx 记录完整堆栈并对外隐藏细节，4xx 仅记 warning。

### 可观测性

- 请求进入时生成/透传 `X-Request-ID`、`X-Trace-ID`，写入 `ContextVar` 并在响应头返回。
- 日志同时输出到控制台与 `logs/YYYY-MM-DD.jsonl`，自动附带请求方法、路径、用户、客户端 IP、链路 ID。
- 请求结束后恢复上下文，避免异步任务复用导致身份信息串请求。

### 身份选择与查询凭据

- 前端选择预定义用户后，后续请求通过请求头 `X-User-ID` 指定当前用户；缺失或用户不存在时返回 `401`，错误类型为 `user-selection-required`。
- 用户通过 `doris_role_name` 关联 `doris_query_identities`，其中保存 Doris 查询账号、资源组和 Fernet 加密的密码。
- 执行查询前由 `DorisCredentialCipher` 解密凭据；明文密码只存在于内存，`ResolvedQueryPrincipal` 的 `repr` 不会输出密码。
- 查询连接池按角色隔离复用；角色未配置查询身份或密文无法解密属于服务端配置问题，以 500 处理。

### 元数据目录与语义召回

- `MetaConfig` 对 `meta_config.yaml` 做严格校验（`extra="forbid"`），覆盖表、字段、指标、别名、外键引用与取值索引开关。
- 元数据落在 `meta` 库的四张表中；`MetaPGRepo.replace_catalog()` 在调用方事务内全量替换目录，并按“子表 → 主表”顺序清理，避免外键阻塞；字段循环引用通过先置空、`flush` 后回填解决。
- Elasticsearch 维护三个索引：`data-agents-column`、`data-agents-metric`、`data-agents-value`；字段/指标带向量，取值索引为纯全文。
- 全量导入重建目录与三类索引；增量导入通过 `value_index_cursor_value` 水位只同步字段取值。导入过程由 Redis 租约锁串行化（TTL 60s、20s 续租）。
- 召回共 5 路：字段与指标各走全文 BM25 + 向量 kNN，取值走全文；结果用 RRF（k=60）融合并按目录白名单过滤，字段/指标会补全相关字段与样例值。向量服务失败时降级为全文通道，响应中带 `failures` / `partial` 状态。

### 只读查询链路

- `QueryGuardService` 用 `sqlglot` 做静态校验：仅允许单条 `SELECT` / `WITH`（含 UNION）查询，额外放行 `SHOW TABLES`；拦截 DDL/DML、`INTO`、锁、Hint、参数占位符等节点，以及 `sleep`、`benchmark`、`load_file`、`get_lock` 等有副作用的函数；通过后输出 Doris 方言归一化 SQL。
- `QueryExecutionHandler` 先在短事务中读取并解密查询身份，避免慢查询占用 PG 连接；随后使用角色专属 Doris 连接池执行。
- `AnalysisQueryService` 通过服务端游标分批读取（默认 100 行/批），边读边写 CSV 临时文件，内存只保留少量预览样例；完成后把 CSV 写入会话沙箱，返回 `path`、`columns`、`row_count` 与预览样例（默认 5 行，可配置上限 100）。
- 可区分的失败：执行超时、账号无权限、Guard 拒绝（附带完整校验问题）、结果结构异常（重复列名/批次结构不一致）。

### Docker 分析沙箱

- 每个用户独占一个容器与数据卷，容器名、卷与 Redis 键带部署命名空间；归属通过 Redis 租约协调，进程崩溃后租约到期可回收。
- 容器默认 `network_mode=none`、2 GB 内存、2 CPU、256 个 PID；单个文件上限 50 MB，单用户存储上限 1 GB；最多 8 个运行中容器。
- 空闲 10 分钟停容器（保留卷），空闲 1 小时删容器；每 60 秒扫描一次。
- 会话工作区持久化在用户数据卷上；文件上传/下载与容器恢复通过 tar 归档完成，并对会话分配独立 UID 防止归档内文件越权；分析技能目录以只读挂载暴露给 Analyst。
- 沙箱后端同时提供文件系统与 Shell，Agent 的读写都限定在当前会话工作区内。

### Agent 协作与运行

- Planner 与 Explorer / Analyst / Reviewer 由 DeepAgents 装配：Planner 只读文件并负责拆解与汇总；Explorer 持有 `recall_context`、`execute_sql`、`shell`；Analyst 持有 `shell` 与只读技能目录；Reviewer 持有 `shell`。
- 只有 Analyst 挂载 `resources/assistant/analyst/skills/`；三个 Specialist 不写 checkpoint，只有 Planner 使用 PostgreSQL checkpoint，支持中断恢复。
- `ConversationRunService` 在同一进程内保证每个 `(user, conversation)` 同时只有一个 Run；重复启动返回 409。事件包含 `thinking`、`message_delta`、`message`、`subagent_status`、`error`、`done`，并提供 512 条 / 2 MB 的断线重放窗口与 `stop`。
- 会话采用“先标记删除、后异步清理”：删除时先写 `deletion_requested_at` 并停止 Run，后台每 5 分钟清理 checkpoint、沙箱目录与数据库行；未发消息的草稿保留 24 小时后回收。
- 标题在首条消息后由后台任务生成，失败不影响主流程；所有后台任务随应用关闭统一取消。
- 消息投影统一处理文本、思考、工具调用/结果与 `[[DATAAGENT_ARTIFACT:/path]]` 产物标记，历史接口与流式路径共用同一结构。

### Agent 协作约束

- 数据库访问只能通过 Explorer 的 `execute_sql`，且仅允许单条 `SELECT` / `WITH`；不执行 DDL、DML、多语句 SQL。
- 取数结果同时返回 `path`、`columns`、`row_count`、`sample`，完整数据以 CSV 文件交付，`sample` 不作为分析依据。
- 收到 `permission_denied` 时立即终止当前任务，不换表、不换账号、不绕过；由 Planner 告知用户联系管理员开通权限。
- 结论须区分观察结果、统计推断与待验证假设；综合分析报告必须交付自包含 HTML。

### 前端接口契约

前端已按以下后端接口开发（`web/src/config/settings.ts`）。服务层大多已具备，HTTP 路由尚待注册：

| 能力 | 路径 | 服务层 | HTTP |
| --- | --- | --- | --- |
| 用户列表 | `GET /api/v1/users` | ✅ IdentityService | ✅ 已实现 |
| 创建会话 | `POST /api/v1/chat/create` | 🚧 待实现 | 🚧 待实现 |
| 会话列表 | `GET /api/v1/chat/ls` | 仓储支持 `list_by_user` | 🚧 待实现 |
| 删除会话 | `POST /api/v1/chat/delete` | ✅ ConversationLifecycleService | 🚧 待实现 |
| 会话消息 | `GET /api/v1/chat/ls/{conversationId}` | ✅ `list_messages` | 🚧 待实现 |
| 附件下载 | `GET /api/v1/chat/attachment/get` | ✅ AttachmentService | 🚧 待实现 |
| 流式对话 / 恢复 | `POST /api/v1/chat/stream`、`POST /api/v1/chat/{id}/resume` | ✅ ConversationRunService / lifecycle resume | 🚧 待实现 |
| Run 状态 / 事件 / 停止 | `GET /api/v1/chat/{id}/run`、`GET /api/v1/chat/{id}/events`、`POST /api/v1/chat/{id}/stop` | ✅ ConversationRunService | 🚧 待实现 |

除用户列表外，业务接口将随 `app/runtime.py` 的装配逐步接入；需要识别当前用户的接口统一读取 `X-User-ID`。

---

## 开发命令

| 范围 | 命令 | 说明 |
| --- | --- | --- |
| 后端 | `uv run main.py` | 启动 HTTP 服务（默认 7001） |
| 后端 | `uv run uvicorn main:app --reload --port 7001` | 开发模式热重载 |
| 后端 | `uv run python -m scripts.import_metadata --full` | 全量导入元数据并重建 ES 索引 |
| 后端 | `uv run python -m scripts.import_metadata --incremental` | 按水位增量同步字段取值 |
| 后端 | `uv run ruff check .` | 代码检查 |
| 后端 | `uv run ruff format --check .` | 格式检查 |
| 后端 | `uv run pyright` | 类型检查 |
| 后端 | `uv run pytest` | 运行测试 |
| 前端 | `npm run test` | Vitest |
| 前端 | `npm run lint` / `npm run lint:fix` | Biome 检查 / 修复 |
| 前端 | `npm run format` | Biome 格式化 |
| 前端 | `npm run build` | 类型检查 + 生产构建 |
| dbmock | `make help` | 查看数据生成命令 |

---

## 注意事项

- `conf/.env` 包含真实密钥，已被 `.gitignore` 忽略，请勿提交。
- `web/` 与 `dbmock/` 当前也在 `.gitignore` 中，作为本地子项目维护。
- `conf/meta_config.yaml` 为生成产物，修改应回到上游 DDL 或生成脚本。
- 沙箱依赖 `dataagent-sandbox:latest` 镜像；缺少镜像时首次调用沙箱会给出明确的修复提示。
- 仓库当前处于开发阶段，HTTP 路由、runtime 装配与 `scripts/init_db.py` 仍在完善，接口与目录结构可能随章节推进调整。
