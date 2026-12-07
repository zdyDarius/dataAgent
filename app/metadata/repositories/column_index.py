# 文件：app/metadata/repositories/column_index.py
"""字段语义索引访问。"""

from typing import Any

from app.metadata.models.catalog import ColumnInfo, ColumnKey, column_resource_key
from app.metadata.repositories.semantic_index import SemanticIndexRepo


class ColumnESRepo(SemanticIndexRepo[ColumnInfo, ColumnKey]):
    """字段全文与向量索引存储。"""

    _index_name = "data-agents-column"
    _payload_type = ColumnInfo

    @staticmethod
    def _resource_filter(catalog_keys: frozenset[ColumnKey]) -> dict[str, Any]:
        """作用：把 (表, 字段) 坐标集合转成 terms 白名单 DSL。"""
        # 参数：catalog_keys —— 允许召回的字段坐标，如 {("dim_date", "date_key")}
        # 返回：{"terms": {"resource_key": ['["dim_date","date_key"]']}}
        # 实现步骤：
        # 1. 每个坐标调 column_resource_key，拼成与文档一致的字符串
        # 2. 对结果排序，保证同一集合每次生成的 DSL 完全相同
        # 3. 包成 terms 查询，只匹配白名单内的 resource_key
        return {
            "terms": {
                "resource_key": [
                    # 与写文档同一个函数：拼法不一致会 0 命中，还不报错
                    column_resource_key(t_name, c_name)
                    # 集合无序，排序后同一白名单每次生成同一串 DSL
                    for t_name, c_name in sorted(catalog_keys)
                ]
            }
        }