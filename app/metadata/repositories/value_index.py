# 文件：app/metadata/repositories/value_index.py
"""字段取值索引访问。
取值索引（data-agents-value）和字段/指标索引分开，不使用向量，只做文本倒排检索，用来匹配枚举值。
"""

import json
import uuid
from typing import Any, ClassVar

from elasticsearch import AsyncElasticsearch

from app.metadata.models.catalog import ColumnKey, ValueInfo, column_resource_key
from app.metadata.models.search import SearchHit


def _value_document_id(value_info: ValueInfo) -> str:
    """作用：由 (表, 字段, 取值) 算出稳定文档 id，重复同步覆盖同一条文档。"""
    # 组装四元组标识：固定前缀value + 表名 + 字段名 + 字段取值，用来唯一标识一条取值记录
    identity = json.dumps(
        ["value", value_info.t_name, value_info.c_name, value_info.value],
        ensure_ascii=False,          # 保留中文，不转unicode编码
        separators=(",", ":"),       # 去掉多余空格，保证序列化结果稳定，避免uuid5结果漂移
    )
    # 使用uuid5：基于命名空间+字符串哈希生成确定性uuid；相同输入永远输出同一个id
    # 自己预先定义一个固定的命名空间UUID（一次性生成，之后永远不变）
    # MY_BIZ_NS = uuid.UUID("88888888-1234-5678-1234-567812345678")
    # res = uuid.uuid5(MY_BIZ_NS, identity)
    return str(uuid.uuid5(uuid.NAMESPACE_URL, identity))


class ValueESRepo:
    """字段取值索引存储。
    专门维护 data-agents-value 取值索引，只做BM25文本检索，不带embedding向量，和SemanticIndexRepo分开。
    """

    # 固定ES索引名称
    _index_name = "data-agents-value"
    # 索引mapping配置，ClassVar代表这是类级别静态变量，不属于实例
    _index_mappings: ClassVar[dict[str, Any]] = {
        "dynamic": False,   # 关闭动态映射，未知字段不会自动加入索引，防止mapping膨胀、脏字段
        "properties": {
            "resource_key": {"type": "keyword"}, # 资源唯一标识，格式：表名#字段名，用于权限过滤
            "value": {                           # 枚举取值文本，支持分词检索
                "type": "text",
                "analyzer": "ik_max_word",        # 索引阶段：ik细粒度分词
                "search_analyzer": "ik_max_word", # 查询阶段：ik细粒度分词
            },
            "t_name": {"type": "keyword"},       # 表名，精确匹配过滤用
            "c_name": {"type": "keyword"},       # 字段名，精确匹配过滤用
        },
    }

    def __init__(self, client: AsyncElasticsearch) -> None:
        """作用：保存 ES 异步客户端，后续所有读写都通过它发出。"""
        self._client = client  # 保存异步ES客户端实例，复用连接


    async def reset_index(self) -> None:
        """作用：删掉整份取值索引再按映射重建，全量导入前清场。"""
        # ignore_status=404：索引不存在时，删除请求不报异常
        await self._client.options(ignore_status=404).indices.delete(
            index=self._index_name
        )
        # 按上面预定义的mapping，新建空索引
        await self._client.indices.create(
            index=self._index_name, mappings=self._index_mappings
        )


    async def ensure_index(self) -> None:
        """作用：索引不存在才创建，增量同步用，绝不动已有数据。"""
        # 判断索引是否存在
        if not await self._client.indices.exists(index=self._index_name):
            # 不存在才新建，增量同步场景安全，不会清空旧数据
            await self._client.indices.create(
                index=self._index_name, mappings=self._index_mappings
            )


    async def upsert(
        self,
        value_infos: list[ValueInfo],
        batch_size: int = 500,
    ) -> None:
        """作用：按稳定 id 分批写入取值文档，存在则覆盖、不存在则新增。
        bulk index + 指定_id 天然就是upsert语义：_id已存在就覆盖，不存在就新增
        """
        # 按batch_size切片，分批bulk，防止单次bulk数据量过大
        for i in range(0, len(value_infos), batch_size):
            batch = value_infos[i : i + batch_size]
            operations = []  # 存放bulk指令数组，格式：操作行、数据行交替
            """
            # 操作行（动作描述）
            {"index": {"_index": "data-agents-value", "_id": "固定uuid5的id"}}
            # 数据行（文档内容，存入_source）
            {"value":"朝阳区","t_name":"ods_order","c_name":"region","resource_key":"ods_order#region"}
            """

            for value_info in batch:
                # bulk第一行：index操作指令，指定索引和确定性文档_id
                operations.append(
                    {
                        "index": {
                            "_index": self._index_name,
                            "_id": _value_document_id(value_info),
                        }
                    }
                )
                # bulk第二行：文档原始数据，写入ES的_source
                operations.append(
                    {
                        "value": value_info.value,
                        "t_name": value_info.t_name,
                        "c_name": value_info.c_name,
                        "resource_key": column_resource_key(
                            value_info.t_name,
                            value_info.c_name,
                        ),
                    }
                )
            # 提交bulk批量写入，refresh=False：写完不立刻刷新，提升写入性能
            result = await self._client.bulk(operations=operations, refresh=False)
            # bulk返回体errors标记是否有任意一条写入失败
            if result.body.get("errors"):
                raise RuntimeError("Elasticsearch 批量写入存在失败项")


    async def refresh(self) -> None:
        """作用：把写入缓冲区刷成可检索分段，让刚写的取值立刻能搜到。
        增量同步完成后调用，保证新数据立即可查，默认ES后台定时自动refresh
        """
        await self._client.indices.refresh(index=self._index_name)


    async def search_hits(
        self,
        keyword: str,
        *,
        catalog_columns: frozenset[ColumnKey] | None,
        score_threshold: float = 0.6,
        limit: int = 5,
    ) -> list[SearchHit[ValueInfo]]:
        """作用：在白名单字段范围内按关键词字面匹配取值，返回命中项和分数。
        执行步骤：空白名单短路 → match 查value → 有白名单包 bool+terms → min_score 过滤低分 → 还原 ValueInfo
        min_score：低于阈值的命中直接丢，取值检索只认高置信匹配
        """
        # 白名单不为空、但是是空集合，直接返回空列表，没有可检索的字段权限
        if catalog_columns is not None and not catalog_columns:
            return []

        # 基础查询：match对value字段做BM25分词检索
        query: dict[str, Any] = {"match": {"value": keyword}}

        # 如果传入了字段白名单，包装bool查询，增加filter权限过滤
        if catalog_columns is not None:
            query = {
                "bool": {
                    "must": [query],  # must：必须满足关键词匹配，参与打分
                    "filter": [       # filter：权限过滤，不参与打分，只做硬性拦截
                        {
                            "terms": {
                                "resource_key": [
                                    # 生成resource_key，和字段索引保持统一规则
                                    column_resource_key(t_name, c_name)
                                    for t_name, c_name in sorted(catalog_columns)
                                ]
                            }
                        }
                    ],
                }
            }

        # 发起ES检索
        result = await self._client.search(
            index=self._index_name,
            query=query,
            min_score=score_threshold, # 全局最低分过滤，低于这个分数的文档直接丢弃
            size=limit,                # 返回结果条数
        )
        # 取出ES返回原始json体
        payload = result.body

        # 遍历命中列表，把_source里的数据组装成ValueInfo业务对象，包装成SearchHit返回
        return [
            SearchHit(
                item=ValueInfo(
                    value=hit["_source"]["value"],
                    t_name=hit["_source"]["t_name"],
                    c_name=hit["_source"]["c_name"],
                ),
                score=float(hit.get("_score") or 0.0), # 取出BM25打分，无分数默认0
            )
            for hit in payload["hits"]["hits"]
        ]