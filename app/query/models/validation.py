# 文件：app/query/models/validation.py（完整）
"""查询引用与 SQL 校验模型。"""

from pydantic import BaseModel, ConfigDict, Field


class QueryValidationResult(BaseModel):
    """SQL 安全检查结果。

    valid 与 normalized_sql 是配对的：只有 valid 为真时才有归一化后的 SQL。
    issues 是给模型看的拒绝原因列表，可能不止一条，一次全部告诉它便于一次改对。
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    valid: bool
    normalized_sql: str | None
    issues: list[str] = Field(default_factory=list)