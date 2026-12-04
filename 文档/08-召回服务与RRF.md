# 08 · 召回服务与 RRF（7.1–7.4）

> 系列文档：[01 · API 请求链路](01-API到数据库查询链路.md) · [02 · 分层开发流程](02-分层开发流程.md) · [03 · 元数据分类存储](03-元数据分类存储与存储格式.md) · [04 · 元数据全景与 ES 设计](04-元数据全景与ES存储设计.md) · [05 · ES 索引与召回总览](05-ES索引持久层与召回流程.md) · [06 · ES 索引持久层](06-ES索引持久层.md) · [07 · 元数据同步与导入](07-元数据同步服务与导入.md) · [08 · 召回服务与 RRF](08-召回服务与RRF.md)
>
> 本文覆盖课程 **7.1–7.4**：多路召回、RRF 融合、并发限制、`services/search.py` 全流程、provider/handler 装配。
> 索引读写见 [06](06-ES索引持久层.md)；同步与导入见 [07](07-元数据同步服务与导入.md)。

---

## 7.1 召回模块目标

7.x 的目标不是“再写一个 ES 查询”，而是：

1. **多路查询与融合**：BM25 + 向量，多关键词并发；
2. **补全上下文**：命中一个列后，补同表其他列、外键表信息；
3. **封装工具和服务**：给 Agent 一个 `recall` 入口，而不是让 Agent 直接拼 ES DSL。

当前状态：

- `models/search.py` 已定义召回请求/响应 DTO；
- `ColumnESRepo` / `MetricESRepo` / `ValueESRepo` 已有单路检索方法；
- `services/search.py` 已实现完整召回链路：入口、向量化、字段/指标/值收集、RRF 融合、排名、字段/表补全、响应组装；
- provider / handler / runtime 已装配（`WebResources.recall`）；**尚未接入 HTTP 工具/路由**。

---

## 7.2 SQL 上下文检索过程

### 7.2.1 九个步骤

```text
步骤 1：分词
  自然语言问题 → 关键词列表

步骤 2：决定触发哪些记录查询和分发

步骤 3：多路查询
  一个关键词 = 2（列）+ 2（口径）+ 1（值）= 5 路

步骤 4：并发控制
  多关键词会产生大量协程，用信号量限制并发

步骤 5：融合
  列：BM25 + kNN → RRF → Top-K
  口径：BM25 + kNN → RRF → Top-K
  值：BM25 → Top-K

步骤 6：换实体
  SearchHit → ColumnInfo / MetricInfo / ValueInfo
  → SemanticColumnRecallResult / SemanticMetricRecallResult / SemanticValueRecallResult

步骤 7：走关系
  查列所属表的完整信息、同表其他列、外键表信息

步骤 8：找原因
  给列补充 inclusion_reasons（六种原因由后续章节定义）

步骤 9：汇总
  拼装成模型可用的上下文
```

### 7.2.2 5 路的含义

| 路 | 资源 | 检索方式 |
| --- | --- | --- |
| 1 | 列 | BM25 |
| 2 | 列 | kNN |
| 3 | 口径 | BM25 |
| 4 | 口径 | kNN |
| 5 | 值 | BM25 |

一个关键词 5 路；多个关键词会产生 `5 × N` 个查询任务。

### 7.2.3 融合前先按资源去重

因为一个列/口径拆成了名称/描述/别名多条文档，融合前要先：

```text
同一 resource_key 的多条命中
  → 取最高分（或按设计聚合）
  → 每个资源只保留一条
  → 再进 RRF
```

否则一个别名多的列会因为文档多而占便宜。

### 7.2.4 六种 inclusion_reasons

`SemanticColumnRecallResult` 已预留：

```python
inclusion_reasons: list[str]
```

示例值：

```python
["direct_match"]
```

六种原因的完整定义在后续章节；当前不要假设已有实现。

---

## 7.3 并发限制

### 7.3.1 为什么不能直接 `gather` 全部

```python
await asyncio.gather(*tasks)
```

`gather` 会尽量同时启动所有协程。关键词一多，可能瞬间产生几十上百个 ES/Embedding 请求：

- ES 连接池打满；
- Embedding 服务限流；
- 局部超时拖垮整体。

### 7.3.2 方案一：分批

```python
options = [任务1, 任务2, ..., 任务N]
batch_size = 8

for index in range(0, len(options), batch_size):
    current = options[index:index + batch_size]
    await asyncio.gather(*current)
```

简单，但每批必须等最慢的任务结束，存在空转。

### 7.3.3 方案二：信号量

```python
self._index_query_semaphore = asyncio.Semaphore(8)

async def _run_index_query(operation):
    async with self._index_query_semaphore:
        return await operation
```

效果：

```text
即使创建了 32 个查询任务
最多也只有 8 个协程同时在跑
其余任务等待令牌
```

`async with` 退出时自动归还令牌，不需要手动 release。

### 7.3.4 选择

| 方案 | 优点 | 缺点 |
| --- | --- | --- |
| 分批 | 实现简单 | 批间空转，尾批利用率低 |
| 信号量 | 并发利用率高 | 需要统一的包装函数 |

当前设计建议用**信号量 8**，与“多路检索、单路超时隔离”的目标匹配。

---

## 7.4 recall 调用链与 `services/search.py` 现状

```text
recall(request)
  ↓
_retrieve(context)
  ├─ _collect_column_matches(context, embeddings)
  ├─ _collect_metric_matches(context, embeddings)
  │     └─ _collect_semantic_matches(...)
  │           └─ _run_index_query(operation)   ← 信号量在这里
  └─ _collect_value_matches(context)
  ↓
RRF 融合 / 去重 / Top-K
  ↓
转 RecallResult DTO
  ↓
补表上下文 / 外键关系
  ↓
补 inclusion_reasons
  ↓
拼模型上下文
```

对应 `models/search.py` 的 DTO：

| DTO | 作用 |
| --- | --- |
| `SemanticResourceRecallRequest` | 入参：terms / resource_types / limit_per_type |
| `SemanticResourceRecallResponse` | 出参：status / metrics / columns / values / tables / failures / warnings / truncated |
| `SemanticColumnRecallResult` | 列结果，含 `inclusion_reasons` / `rank_score` |
| `SemanticMetricRecallResult` | 口径结果，含 `relevant_columns` / `rank_score` |
| `SemanticValueRecallResult` | 值结果 |
| `SemanticTableContext` | 命中列所属表信息 |
| `SemanticRecallFailure` | 单通道失败：resource_type / channel / term |

> 这些 DTO 已定义，`services/search.py` 已实现完整召回链路；provider/handler/runtime 已装配；当前尚未接入 HTTP 工具/路由。

### 7.4.1 recall 全流程：每一步的方法与产出

> 读图方式：每个节点三行——**方法名 / 中文作用 / 产出**。

```mermaid
flowchart TB
    A["recall(request)<br/>入口：创建本次召回的共享上下文<br/>→ RecallContext"] --> B["_retrieve(context)<br/>判断要查 column / metric / value<br/>→ 检索分支"]
    B --> C["aembed_documents(terms)<br/>检索词批量转成 1024 维向量<br/>→ embeddings"]
    C --> D["_collect_column_matches<br/>字段检索适配：索引 + 白名单 + key 取法<br/>→ column_scores"]
    C --> I["_collect_metric_matches<br/>指标检索适配：索引 + 白名单 + key 取法<br/>→ metric_scores"]
    D --> E["_collect_semantic_matches<br/>字段/指标共用：全文 BM25 + 向量 kNN 双通道<br/>→ 每词每通道命中列表"]
    I --> E
    E --> F["search_text_hits / search_vector_hits<br/>每词每通道向 ES 扩召回 3 倍<br/>→ list[SearchHit]"]
    F --> G["_merge_hits<br/>目录过滤 + 词内按资源去重<br/>→ 每个 key 只留最好名次"]
    G --> H["_add_candidate_score<br/>按名次累加 RRF 分<br/>→ scores[key] += 1/(60+rank)"]
    B --> J["_collect_value_matches<br/>枚举值检索：只查开启 index_values 的字段<br/>→ value_scores"]
    J --> K["value_repo.search_hits<br/>BM25 匹配 value 字段<br/>→ list[SearchHit[ValueInfo]]"]
    K --> L["目录 + index_values 过滤<br/>字段必须存在且允许取值检索<br/>→ 有效值命中"]
    L --> H
    H --> M["_build_response(context)<br/>汇总：先排名，再组装三类结果 + 字段上下文<br/>→ 准备最终响应"]
    M --> N["_rank_context(context)<br/>三类分数各自排序 / 归一化 / 截断<br/>→ RankedCandidates"]
    N --> O["_rank_candidates(scores, limit)<br/>分数降序 + 同分按 key 稳定排序<br/>→ Top-K（最高分归一化为 1.0）"]
    O --> P["_build_metric_results / _build_value_results<br/>排名 key → 完整指标/取值 DTO<br/>→ metric/value 结果"]
    O --> Q["ColumnContextBuilder.build(ranked)<br/>字段上下文总入口：命中 → 外键 → 主键<br/>→ _contexts"]
    Q --> R["_add_ranked_resources<br/>写入三类命中原因<br/>→ direct_match / metric_dependency / value_owner"]
    R --> S["_add_foreign_key_context<br/>补参与表外键和引用目标，只补一层<br/>→ foreign_key / reference_target"]
    S --> T["_add_primary_keys<br/>给参与表补主键<br/>→ primary_key"]
    T --> U["_build_column_results / _build_table_contexts<br/>字段/表 DTO，样例只留前 3 条<br/>→ column/table 结果"]
    P --> V["SemanticResourceRecallResponse<br/>最终响应：status / terms / metrics / columns /<br/>values / tables / failures / warnings / truncated"]
    U --> V
```

| # | 步骤 | 方法 | 产出 |
| --- | --- | --- | --- |
| 1 | 入口 | `recall(request)` | `RecallContext`：request + catalog + 空 scores/failures/warnings |
| 2 | 资源判断 | `_retrieve(context)` | 是否检索 column / metric / value |
| 3 | 向量化 | `EmbeddingClient.aembed_documents(terms)` | `embeddings: list[list[float]]`（词数 × 1024）；失败只记 failure |
| 4 | 列收集 | `_collect_column_matches(...)` | `context.column_scores: dict[(t_name, c_name), float]` |
| 5 | 指标收集 | `_collect_metric_matches(...)` | `context.metric_scores: dict[metric_name, float]` |
| 6 | 通用双通道 | `_collect_semantic_matches(...)` | 每词、每通道的 `list[SearchHit]`；`fulltext` + `vector` |
| 7 | 单路查询 | `search_text_hits` / `search_vector_hits` | `SearchHit(item, score)` 列表；`limit = limit_per_type × 3` |
| 8 | 合并去重 | `_merge_hits(...)` | 目录过滤 + 词内去重；同一个 key 只按最好名次计分 |
| 9 | RRF 计分 | `_add_candidate_score(...)` | `scores[key] += 1 / (60 + rank)` |
| 10 | 值收集 | `_collect_value_matches(...)` | `context.value_scores: dict[(t_name, c_name, value), float]`；只保留 `index_values=true` 的字段 |
| 11 | 排名 | `_rank_context` → `_rank_candidates` | `RankedCandidates`：三类 `(key, 归一化分)` 列表 + `truncated` |
| 12 | 指标响应 | `_build_metric_results(...)` | `list[SemanticMetricRecallResult]` |
| 13 | 值响应 | `_build_value_results(...)` | `list[SemanticValueRecallResult]` |
| 14 | 字段补全 | `ColumnContextBuilder.build` + `_add_ranked_resources` / `_add_foreign_key_context` / `_add_primary_keys` | `_contexts: dict[ColumnKey, ColumnContext]`，带 6 类 `inclusion_reasons` |
| 15 | 字段/表响应 | `_build_column_results` / `_build_table_contexts` | `list[SemanticColumnRecallResult]` + `list[SemanticTableContext]` |
| 16 | 最终响应 | `_build_response(context)` | `SemanticResourceRecallResponse`：status / terms / metrics / columns / values / tables / failures / warnings / truncated |

**关键中间结果：**

```text
RecallContext
  column_scores   {(t_name, c_name): RRF 累加分}
  metric_scores   {metric_name: RRF 累加分}
  value_scores    {(t_name, c_name, value): RRF 累加分}
  failures        [SemanticRecallFailure]
  warnings        [str]

RankedCandidates
  columns         [((t_name, c_name), 0~1 的归一化分)]
  metrics         [(metric_name, 0~1 的归一化分)]
  values          [((t_name, c_name, value), 0~1 的归一化分)]
  truncated       bool

SemanticResourceRecallResponse
  status          success / partial
  terms / metrics / columns / values / tables
  failures / warnings / truncated
```

**实现状态：**

| 能力 | 状态 |
| --- | --- |
| `recall` / `_retrieve` / `_collect_*` / `_merge_hits` / `_rank_candidates` | ✅ 已实现 |
| `ColumnContextBuilder.build` / `_add_*` / `_build_*_results` | ✅ 已实现 |
| `InclusionReason` 六种原因 | ✅ `models/search.py` 已定义 |
| RRF 计分 | ✅ `1/(60+rank)` |
| 并发信号量 | ✅ `Semaphore(8)` |
| 召回 provider / handler / runtime | ✅ `providers.py` / `recall_handler.py` / `WebResources.recall` |
| HTTP 工具 / 路由 | 🚧 尚未接入 |

### 7.4.2 装配链路：HTTP 工具 → Handler → Provider → Service

```mermaid
flowchart LR
    T["HTTP 工具 / 路由<br/>（未实现）"] --> H["SemanticRecallHandler.search(request)"]
    H --> P["build_semantic_resource_recall_service(meta, es, embedding)"]
    P --> PG["PG 短会话：list_table_infos / list_column_infos / list_metric_infos"]
    PG --> C["SemanticCatalog<br/>tables 45 / columns 958 / metrics 114"]
    P --> S["SemanticResourceRecallService(...)"]
    C --> S
    S --> R["service.recall(request)"]
    R --> O["SemanticResourceRecallResponse"]
```

调用说明：

1. `SemanticRecallHandler` 只持有 `meta` / `embedding` / `es` 三个客户端，不持有数据库会话。
2. 每次 `search()` 都调用 `build_semantic_resource_recall_service()` 重新读一遍目录。
3. Provider 在 `async with postgres.session()` 内读三张表，退出即归还连接。
4. 三个 list 摊成三个 dict：`tables` / `columns` / `metrics`，作为 `SemanticCatalog`。
5. 之后 `service.recall()` 只访问 ES 和 Embedding，不再占用 PG 连接。
6. `app/runtime.py` 的 `WebResources` 已包含 `meta` / `embedding` / `es` / `recall`。
7. 当前没有 HTTP 路由/工具调用 handler；`check_metadata_recall.py` 是自检入口。


---

## 召回与检索流程图

### 召回总流程

> `services/search.py` 已实现下图链路；provider/handler/runtime 已装配；当前未接入 HTTP 工具/路由。

```mermaid
flowchart TB
    Q[用户问题] --> T[分词/提取关键词]
    T --> D[按关键词分发<br/>每个关键词 2+2+1 路]

    D --> CB[列 BM25]
    D --> CV[列 kNN]
    D --> MB[口径 BM25]
    D --> MV[口径 kNN]
    D --> VB[值 BM25]

    CB --> RC[按 resource_key 去重<br/>RRF 融合]
    CV --> RC
    MB --> RM[按资源去重<br/>RRF 融合]
    MV --> RM

    RC --> TK[Top-K 列]
    RM --> TM[Top-K 口径]
    VB --> TV[Top-K 值]

    TK --> E[转实体<br/>ColumnInfo / MetricInfo / ValueInfo]
    TM --> E
    TV --> E

    E --> REL[补关系<br/>同表其他列 / 外键表]
    REL --> WHY[补 inclusion_reasons]
    WHY --> CTX[拼装模型上下文]
```

### 单次全文检索

```mermaid
flowchart LR
    A[query] --> B[3 个精确匹配分支<br/>name / alias / description]
    A --> C[match_phrase 短语匹配]
    A --> D[match 分词匹配]
    B --> E[dis_max 取最高分]
    C --> E
    D --> E
    E --> F{传了白名单?}
    F -->|是| G[bool.filter terms resource_key]
    F -->|否| H[直接搜索]
    G --> I[ES search size=limit]
    H --> I
    I --> J[_parse_hits<br/>payload -> ColumnInfo/MetricInfo]
```

### 值索引检索

```mermaid
flowchart LR
    A[keyword] --> B[match value]
    B --> C{传了字段白名单?}
    C -->|是| D[bool.filter terms resource_key]
    C -->|否| E[直接搜索]
    D --> F[min_score 阈值 + size=limit]
    E --> F
    F --> G[解析 ValueInfo + score]
```

## 7.x 常见坑

| 点 | 说明 |
| --- | --- |
| 文档拆面 | 一个列/口径 2+N 条文档；融合前必须按 `resource_key` 去重 |
| 多词多通道 | 一个关键词 5 路；RRF 只在同一资源类型内融合 |
| 并发控制 | `asyncio.Semaphore(8)`，防止一次压满 ES/Embedding |
| 目录读取 | 每次召回 provider 在短会话读三张表，退出即归还连接；`recall` 阶段不占 PG |
| 召回装配 | `WebResources.recall`（`SemanticRecallHandler`）；HTTP 工具未接入 |

## 一页速查

```text
7.x 召回（服务 + handler 已实现，HTTP 未接）
  一个关键词 = 2列 + 2口径 + 1值 = 5 路
  列/口径: BM25 + kNN -> 按 resource_key 去重 -> RRF 1/(60+rank) -> Top-K
  值: BM25 -> Top-K
  ✅ recall / _retrieve / _collect_semantic_matches / _collect_value_matches
  ✅ _merge_hits / _rank_candidates / build / _add_ranked_resources / _add_column
  ✅ InclusionReason 六种原因
  ✅ asyncio.Semaphore(8) + RRF 1/(60+rank)
  ✅ provider / handler / WebResources.recall
  🚧 HTTP 工具 / 路由
```
