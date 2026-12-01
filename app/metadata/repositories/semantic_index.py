# 文件：app/metadata/repositories/semantic_index.py
"""语义索引写入与检索仓储层：封装ES操作，给字段、指标索引提供统一能力。
取值索引单独一套逻辑，不走这个Repo。
"""

from abc import ABC, abstractmethod
from typing import Any, ClassVar, cast

from elasticsearch import AsyncElasticsearch
from loguru import logger

from app.metadata.errors import CorruptedSemanticIndexDocumentError
from app.metadata.models.search import (
    SearchHit,
    SemanticIndexDocument,
    SemanticTextType,
)
from app.shared.config.app_config import cfg
from app.shared.database.base import MetaBase

# 精确命中加权系数：名称 > 别名 > 描述
# 含义：用户输入和资源原名完全匹配时，得分乘数更高，优先排前面
_EXACT_TEXT_BOOSTS: dict[SemanticTextType, float] = {
    "name": 8.0,
    "alias": 6.0,
    "description": 4.0,
}


class SemanticIndexRepo[ItemT: MetaBase, KeyT](ABC):
    """
    抽象仓储基类：字段索引、指标索引共用这套ES读写逻辑
    取值索引data-agent-value结构不一样，不继承这个类
    子类只需要实现：指定索引名、payload实体类型、实现资源过滤方法
    能力：重建索引、批量写入、全文BM25检索、向量knn检索、结果解析
    """

    _index_name: ClassVar[
        str]  # 索引名称，子类赋值 ClassVar 标记：这个变量属于类本身，不属于实例对象。 ColumnIndexRepo → _index_name = "data-agent-column"  MetricIndexRepo → _index_name = "data-agent-metric"
    _payload_type: type[ItemT]  # payload对应的pydantic模型类型，用来反序列化

    # ES索引映射定义
    _index_mappings: ClassVar[dict[str, Any]] = {
        "dynamic": False,  # 关闭动态映射，未知字段不会自动创建索引，防止脏字段膨胀mapping
        "properties": {
            "resource_key": {"type": "keyword"},  # 资源唯一标识，keyword类型，用于过滤、分组去重
            "text": {
                "type": "text",  # text类型，支持分词，用于BM25全文检索
                "analyzer": "ik_max_word",  # 写入时分词器：ik细粒度分词
                "search_analyzer": "ik_max_word",  # 查询时分词器，和写入保持一致，避免分词不一致问题
                "fields": {
                    "raw": {
                        "type": "keyword",  # 子字段，保存原始完整文本，用于不分词精确匹配
                        "ignore_above": 1024,  # 超过该长度，该字段不再建立索引
                    }
                },
            },
            "text_type": {"type": "keyword"},  # 标记文本类型：name / alias / description，用于boost加权
            "embedding": {
                "type": "dense_vector",  # 稠密向量字段，用于KNN向量检索
                "dims": cfg.elasticsearch.embedding_size,  # 向量维度，和embedding模型输出对齐
                "index": True,  # 开启向量索引，关闭则只能暴力比对
                "similarity": "cosine",  # 使用余弦相似度计算向量距离
                "index_options": {"type": "hnsw"},  # HNSW向量图索引，加速KNN近邻检索
            },
            "payload": {"type": "object", "enabled": False},  # 纯存储快照，enabled=false：不建索引、不参与检索
        },
    }

    def __init__(self, client: AsyncElasticsearch) -> None:
        """注入异步ES客户端，索引名由子类静态变量提供"""
        self._client = client  # 保存异步ES客户端实例，后续所有ES操作复用这个连接

    async def reset_index(self) -> None:
        """
        步骤1：删除旧索引（不存在也不报错）
        步骤2：用上面固定的mapping重建全新索引
        使用场景：字段/指标元数据全量刷新的时候调用
        """
        # ignore_status=404：索引不存在时删除报404，直接忽略
        """
        # options()：给本次请求附加参数，ignore_status=404 代表遇到404状态码不抛异常（索引不存在时删除不报错）
        # indices 是ES客户端的索引管理命名空间，专门用来执行建索引、删索引、查看索引这类索引元数据操作
        """
        await self._client.options(ignore_status=404).indices.delete(
            index=self._index_name
        )
        # 按预定义mapping创建空索引
        await self._client.indices.create(
            index=self._index_name, mappings=self._index_mappings
        )

    async def write_documents(
            self, documents: list[SemanticIndexDocument], *, batch_size: int = 100
    ) -> None:
        """
        批量写入语义文档，使用ES bulk API
        执行步骤：
        1. 按batch_size把文档切分成多批
        2. 每一批组装bulk扁平指令：index指令行 + 文档内容行交替
        3. 批量提交，关闭单次刷新，减少IO开销
        4. 如果任意一条写入报错，直接抛出异常终止
        5. 全部批次写完之后，统一执行一次索引refresh，新数据可被检索
        注意：文档_id是uuid5确定性id，重复写入等价upsert覆盖，不会新增重复文档
        """
        # 按批次循环，切片分批处理文档
        for offset in range(0, len(documents), batch_size):
            operations: list[dict[str, Any]] = []  # 存放bulk扁平指令数组
            # 取出当前批次文档
            for document in documents[offset: offset + batch_size]:
                # bulk格式：操作行 + 数据行成对追加
                operations.extend(
                    [
                        # index指令：指定索引和文档固定_id，存在则覆盖
                        {"index": {"_index": self._index_name, "_id": document.id}},
                        # 文档源数据
                        {
                            "resource_key": document.resource_key,
                            "text": document.text,
                            "text_type": document.text_type,
                            "embedding": document.embedding,
                            "payload": document.payload,
                        },
                    ]
                )
            # 提交bulk批量写入，refresh=False，写完暂不刷新，提升写入吞吐
            result = await self._client.bulk(operations=operations, refresh=False)
            payload = cast(dict[str, Any], result.body)  # 类型强转，消除类型检查告警
            # 判断bulk里面有没有写入错误
            if payload.get("errors"):
                # 收集出错条目
                failures = [
                    item
                    for item in payload.get("items", [])
                    if item["index"].get("error")
                ]
                raise RuntimeError(
                    f"Elasticsearch 语义索引写入失败: index={self._index_name}, errors={failures[:3]}"
                )
        # 文档非空才统一刷新索引，让新数据可检索
        if documents:
            await self._client.indices.refresh(index=self._index_name)

        """
        result 是 ObjectApiResponse 这个包装对象（es 官方异步客户端的响应封装）
        result.body 才是我们真正关心的、ES 返回的原生 JSON 字典。
        cast 只是给类型检查器（mypy/pylance）做标记，运行时不改变数据。
        1. result（响应包装对象）
        它不是字典，是一个包装类，主要属性：
        .body：ES 返回的原始 json 数据（dict），我们业务都读这个
        .status_code：HTTP 状态码，比如 200
        .headers：http 响应头
        .raw：原始 http 报文
        不能直接写 result["items"]，会报错；必须 result.body["items"]
        2. result.body 固定结构（bulk 返回）
        python
        {
          "took": 42,                # 耗时ms
          "errors": True | False,    # 【重点】整批有没有失败项，我们代码就是判断这个
          "items": [
            # 每一条bulk操作，对应这里一个对象，key就是动作名 index / delete / update
            {
              "index": {
                "_index": "data-agent-column",
                "_id": "xxxx-uuid",
                "_version": 1,
                "result": "created",  # created / updated / noop
                "status": 201,
                # 如果失败，这里会多出 "error" 字段
                "error": {
                  "type": "xxx",
                  "reason": "xxx"
                }
              }
            },
            {
              "index": {
                "_index": "data-agent-column",
                "_id": "yyyy-uuid",
                "status": 200,
                "result": "updated"
              }
            }
          ]
        }
        "errors": false：全部成功
        "errors": true：这批里面至少一条失败，去遍历 items，里面单个 item 的 index.error 就是失败详情
        注意：bulk 是部分成功模型！不是原子事务。一部分成功、一部分失败是允许发生的。我们代码检测到 errors 就直接抛异常，属于业务上选择 “只要有一条失败，整批导入失败”。
        3. 对应你代码里这两行的注释，可以直接替换
        python
        # bulk返回ObjectApiResponse包装对象，.body 才是ES原生响应字典
        result = await self._client.bulk(operations=operations, refresh=False)
        # cast：仅类型提示，告诉类型检查器 body 是dict，运行时无任何操作
        payload = cast(dict[str, Any], result.body)
        """

    async def search_text_hits(
            self,
            query: str,
            *,
            catalog_keys: frozenset[KeyT] | None,
            limit: int = 5,
    ) -> list[SearchHit[ItemT]]:
        """
        BM25全文检索，dis_max多子句加权检索
        分词器负责把文本切成词；BM25 是一套打分公式，拿切好的词来算相关性。
        分词器是原料加工，BM25 是打分算法。
        query: str：用户输入的搜索词，比如 "下单GMV"
        catalog_keys：权限白名单，是允许访问的资源 key；None= 不做权限过滤；空集合没有任何权限
            举例子：
                字段场景，白名单里的元素：
                ("dim_date", "date_key")、("dim_sales", "sale_gmv")
                指标场景，白名单里的元素：
                "下单GMV"、"退款金额"
        limit：最多返回几条结果，对应 ES 的size
        返回：包装好的命中结果列表，里面包含 payload 原始元数据

        层级梳理（带白名单完整版，从上到下）
            最外层：bool（用来拼接【打分逻辑】+【权限过滤】）
            ├─ must：[  里面放dis_max（核心检索打分逻辑） ]
            │       └─ dis_max
            │           └─ queries：[5个分支]
            │               ├─分支1：bool（内部filter+must，name精确匹配，boost8）
            │               ├─分支2：bool（内部filter+must，alias精确匹配，boost6）
            │               ├─分支3：bool（内部filter+must，description精确匹配，boost4）
            │               ├─分支4：match_phrase
            │               └─分支5：match
            └─ filter：[白名单terms权限过滤]
        无白名单版本层级（少了最外层 bool）
            最外层：dis_max   全称：disjunction max query，**分离最大值查询**
            └─ queries：[5个分支]
                ├─分支1：bool（内部filter+must，name精确匹配，boost8）
                ├─分支2：bool（内部filter+must，alias精确匹配，boost6）
                ├─分支3：bool（内部filter+must，description精确匹配，boost4）
                ├─分支4：match_phrase
                └─分支5：match


            {
              "bool": {
                "must": [
                  {
                    "dis_max": {
                      "queries": [分支1,分支2,分支3,分支4,分支5]
                    }
                  }
                ],
                "filter": [权限过滤条件]
              }
            }


        执行步骤：
        1. 构造3路精确匹配子句：分别匹配name/alias/description，带上各自boost权重
        2. 额外增加短语匹配、普通分词匹配两路兜底
        3. 使用dis_max：只取多个子句里面最高分，分数不累加，避免多子句叠加虚高
        4. 如果传入白名单，包一层bool filter，只检索权限范围内的资源
        5. 调用ES search，拿到结果后交给_parse_hits反序列化
        """
        # 白名单是空集合，直接返回空，不查ES，减少无效请求
        # 字段索引（data-agent-column）里的 resource_key 是数组：["dim_date", "date_key"]
        # 指标索引（data-agent-metric）里的 resource_key 是字符串：页面浏览量
        # catalog_keys 就是一堆 resource_key 的集合，也就是权限白名单。
        if catalog_keys is not None and not catalog_keys:
            return []
        # 循环生成三组精确匹配查询，分别对应name/alias/description，带boost
        exact_queries = [
            {
                "bool": {
                    "filter": [{"term": {"text_type": text_type}}],  # filter：过滤，不参与算分
                    "must": [
                        {
                            "term": {
                                "text.raw": {
                                    "value": query,
                                    "case_insensitive": True,  # 不区分大小写精确匹配
                                }
                            }
                        }
                    ],
                    "boost": boost,  # 当前子句权重，放大命中得分
                }
            }
            for text_type, boost in _EXACT_TEXT_BOOSTS.items()
        ]
        # dis_max 查询，多路查询取最高分，防止分数叠加虚高
        text_query: dict[str, Any] = {
            "dis_max": {
                "queries": [
                    *exact_queries,
                    {"match_phrase": {"text": {"query": query, "boost": 2.0}}},  # 短语匹配，连续词语优先
                    {"match": {"text": query}},  # 普通分词匹配兜底
                    # match_phrase：词连续、顺序一致才命中，要求更严，匹配到说明相关性更强
                    # match：只要有重合的词就命中，宽松，不要求连续，用来兜底，防止漏数据
                ]
            }
        }
        # 如果配置了白名单，外层包bool，增加filter权限过滤
        if catalog_keys is not None:
            text_query = {
                "bool": {
                    "must": [text_query],
                    "filter": [self._resource_filter(catalog_keys)],  # filter不影响打分，只做权限拦截
                }
            }
        # 发起ES检索，size控制返回条数
        result = await self._client.search(
            index=self._index_name,
            query=text_query,
            size=limit,
        )
        # 解析命中结果返回
        return self._parse_hits(cast(dict[str, Any], result.body))

    async def search_vector_hits(
            self,
            embedding: list[float],
            *,
            catalog_keys: frozenset[KeyT] | None,
            score_threshold: float = 0.6,
            limit: int = 5,
    ) -> list[SearchHit[ItemT]]:
        """
        KNN向量相似度检索
        执行步骤：
        1. 传入embedding向量，配置k、候选池num_candidates、相似度阈值
        2. 如果有白名单，给knn加上filter，在权限范围内检索向量
        3. ES内部HNSW图检索，返回相似度最高的文档
        4. 命中结果交给_parse_hits解析成业务对象
        """
        # 白名单是空集合，直接返回空，不查ES
        # None 没有关注白名单,所以可以执行!  [] 传入了白名单,但是没有任何白名单(都是黑,直接返回)
        if catalog_keys is not None and not catalog_keys:
            return []
        # 组装knn向量检索参数
        knn: dict[str, Any] = {
            "field": "embedding",  # 向量字段名
            "query_vector": embedding,  # 待检索的输入向量
            "k": limit,  # 期望返回多少条结果
            "num_candidates": min(10_000, max(100, limit * 10)),  # 内部候选池大小，候选越多精度越高、速度越慢
            "similarity": score_threshold,  # 相似度最低阈值，低于该值直接过滤
        }

        """
        mapping
        "embedding": {
          "type": "dense_vector",
          "dims": 1024,
          "index": true,
          "similarity": "cosine"   // 这里！是【相似度算法】：cosine / dot_product / l2_norm
        }
        knn
        {
          "knn": {
            "field": "embedding",
            "query_vector": [...],
            "k": limit,
            "num_candidates": min(10_000, max(100, limit * 10)),
            "similarity": score_threshold,  // 这里！是【相似度数值门槛，浮点数】，比如0.7
          }
        }
        """

        # 带上权限过滤条件，先过滤再算向量相似度
        if catalog_keys is not None:
            knn["filter"] = self._resource_filter(catalog_keys)
        # 执行向量检索
        result = await self._client.search(
            index=self._index_name,
            knn=knn,
            size=limit,
        )
        return self._parse_hits(cast(dict[str, Any], result.body))

    @staticmethod
    @abstractmethod
    def _resource_filter(catalog_keys: frozenset[KeyT]) -> dict[str, Any]:
        """
        抽象方法：子类实现，构造对应资源类型的白名单过滤DSL
        字段索引、指标索引各自的过滤逻辑不一样，分开实现
        """

    def _parse_hits(
            self,
            result: dict[str, Any],
    ) -> list[SearchHit[ItemT]]:
        """
        检索结果解析公共方法
        执行步骤：
        1. 遍历ES返回的hits数组
        2. 取出_source里的payload，用payload模型反序列化成业务对象
        3. 包装成SearchHit（业务对象 + 原始分数）
        4. 捕获payload解析失败，抛出自定义异常 CorruptedSemanticIndexDocumentError
           不静默吞掉坏数据，方便定位ES里被篡改、损坏的文档

           {
              "took": 12,                 # 查询耗时，毫秒
              "timed_out": False,         # 是否超时
              "_shards": { ... },         # 分片信息，一般解析结果不用管
              "hits": {                   # 重点：所有命中结果都在 hits 里面
                "total": {                # 满足条件的文档总数
                  "value": 24,
                  "relation": "eq"
                },
                "max_score": 0.92,        # 这批结果里最高的分数
                "hits": [                 # 数组，就是我们循环遍历的 search_hits
                  {
                    "_id": "eaafb075-cc79-5701-aaca-3289f2b3040c", # 文档id
                    "_index": "data-agent-column",
                    "_score": 0.87,        # 打分；knn向量检索、bm25全文检索都在这里
                    "_source": {           # 我们写入文档的原始内容
                      "resource_key": "dim_date#date_key",
                      "text": "日期键",
                      "text_type": "name",
                      "embedding": [0.1,0.2,...],
                      "payload": {         # 业务快照，就是我们要反序列化的东西
                        "table_name": "dim_date",
                        "column_name": "date_key",
                        "desc": "日期主键"
                      }
                    }
                  },
                  {...}, # 第二条命中
                  {...}
                ]
              }
            }
        """
        # 获取ES命中列表
        search_hits = result["hits"]["hits"]
        converted: list[SearchHit[ItemT]] = []
        # 遍历每一条命中文档
        for hit in search_hits:
            document_id = "<missing>"
            try:
                document_id = str(hit["_id"])  # 取出文档id，用于异常定位
                payload = hit["_source"]["payload"]  # 取出存储的payload快照
                converted.append(
                    SearchHit(
                        item=self._payload_type(**payload),  # payload反序列化为业务模型
                        score=float(hit.get("_score") or 0.0),  # ES打分，无分数默认0
                    )
                )
            except (TypeError, ValueError, KeyError) as exc:
                # 解析异常，打日志，抛出损坏文档异常
                logger.bind(
                    index_name=self._index_name,
                    document_id=document_id,
                    stage="read-corrupted-document",
                ).warning("语义索引读取到损坏文档")
                raise CorruptedSemanticIndexDocumentError(
                    resource_label="语义索引",
                    index_name=self._index_name,
                    document_id=document_id,
                ) from exc
        return converted