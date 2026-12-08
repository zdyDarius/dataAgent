# 文件：app/assistant/agents/tools/semantic_recall.py
"""Explorer 语义召回工具定义。"""

from typing import Any

from langchain.tools import tool
from langchain_core.tools import BaseTool
from loguru import logger

from app.metadata.models.search import (
    SemanticResourceRecallRequest,
    SemanticResourceRecallResponse,
    SemanticResourceType,
)
from app.metadata.services.recall_handler import SemanticRecallHandler


def create_semantic_recall_tool(recall: SemanticRecallHandler) -> BaseTool:
    """创建只负责协议转换的 Explorer 语义召回工具。

    工具不做检索，真正的工作在 SemanticRecallHandler（03_04）；
    异常收成错误字典，不让它穿过工具边界
    """

    @tool(args_schema=SemanticResourceRecallRequest)
    async def recall_context(
        resource_types: list[SemanticResourceType],
        terms: list[str],
        limit_per_type: int = 5,
    ) -> dict[str, Any]:
        """检索字段、指标和字段取值，直接返回本次元数据结果。"""
        # 入参已被 args_schema 校验过：model_construct 跳过二次校验，也不会触发默认值覆盖
        request = SemanticResourceRecallRequest.model_construct(
            terms=terms, resource_types=resource_types, limit_per_type=limit_per_type
        )
        try:
            response = await recall.search(request)
        except Exception as exc:  # noqa: BLE001
            # 堆栈留给日志，给模型的只有错误字典：它可以换词重试而不是直接失败
            logger.exception("语义资源召回失败")
            return {
                "status": "error",
                "message": "语义资源召回失败",
                "details": [
                    {
                        "type": type(exc).__name__,
                        "msg": str(exc).strip() or "异常未提供详情",
                    }
                ],
            }
        return _semantic_recall_payload(response)

    return recall_context


def _semantic_recall_payload(
    response: SemanticResourceRecallResponse,
) -> dict[str, Any]:
    """投影模型执行 SQL 所需的元数据。

    三份平铺结果组装成 表 -> 列 -> 取值 的嵌套结构：
    模型看嵌套才能理解"这个值属于这一列"，平铺 JSON 它会当成并列关系
    """
    # 先按 (表名, 列名) 分组取值：组装列时 O(1) 命中，不分组每列都要扫一遍 values
    values_by_column: dict[tuple[str, str], list[str]] = {}
    for item in response.values:
        values_by_column.setdefault((item.t_name, item.c_name), []).append(item.value)

    tables: dict[str, dict[str, Any]] = {
        item.name: {
            **item.model_dump(include={"role", "description", "primary_key_columns"}),
            "columns": {},
        }
        for item in response.tables
    }
    for item in response.columns:
        table = tables.get(item.t_name)
        # 列可能指向没召回到的表：跳过——凭空建表没有描述和主键，比不出现更误导
        if table is None:
            continue
        column = item.model_dump(
            include={
                "type",
                "description",
                "alias",
                "examples",
                "reference_t_name",
                "reference_c_name",
            }
        )
        values = values_by_column.get((item.t_name, item.name))
        if values:
            column["values"] = values
        table["columns"][item.name] = column

    return {
        "tables": tables,
        "metrics": {
            item.name: item.model_dump(
                include={"description", "alias", "relevant_columns"}
            )
            for item in response.metrics
        },
    }