# 文件：app/metadata/repositories/metric_index.py
"""指标语义索引访问。"""

from typing import Any

from app.metadata.models.catalog import MetricInfo
from app.metadata.repositories.semantic_index import SemanticIndexRepo


class MetricESRepo(SemanticIndexRepo[MetricInfo, str]):
    """指标全文与向量索引存储。"""

    _index_name = "data-agents-metric"
    _payload_type = MetricInfo

    @staticmethod
    def _resource_filter(catalog_keys: frozenset[str]) -> dict[str, Any]:
        """作用：把指标名集合转成 terms 白名单 DSL。"""
        # 指标名就是 resource_key，不用转换；排序同样是为了 DSL 稳定
        return {"terms": {"resource_key": sorted(catalog_keys)}}