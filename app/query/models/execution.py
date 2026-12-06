# 文件：app/query/models/execution.py（完整）
"""查询执行配置与结果模型。"""

from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class QueryExecutionOptions(BaseModel):
    """Doris 查询流式处理与结果摘要选项。"""

    # 两个数分别控制“怎么流”和“给模型看多少”：
    # batch_size 是服务端游标每次取的批大小；sample_rows 是摘要里保留的样例行数。
    # 上限都在这里卡死，调用方不能传一个 10 万的 sample_rows 把结果全拉进内存
    model_config = ConfigDict(frozen=True, extra="forbid")

    batch_size: int = Field(default=100, gt=0)
    sample_rows: int = Field(default=5, ge=0, le=100)


@dataclass(frozen=True, slots=True)
class QueryBatch:
    """Doris 服务端游标返回的一批结果。

    除了列名和行，不带任何状态：分批的边界、进度、是否最后一页都由读的一方自己管。
    frozen 保证它不会被下游改写，也就能安全地跨批次比对列结构。
    """
    column_names: tuple[str, ...]
    rows: tuple[tuple[Any, ...], ...]


# 两个类定位分清：
# QueryExecutionOptions(BaseModel)：外部传入的配置入参，来自调用方，需要做参数校验、边界检查，所以用 Pydantic BaseModel。
# QueryBatch：程序内部产生的数据载体，是我们代码内部stream生成出来的对象，不是接收外部输入，不需要解析字典、不需要校验外部传来的数据，所以用原生 @dataclass。

class AnalysisQueryResult(BaseModel):
    """写入会话沙箱后的查询结果摘要。

    给模型看的只有四样：文件路径、列名、总行数、少量样例。    完整数据在 CSV 里，模型需要细节时再按路径去读，不占对话上下文。

    {      "path": "/data/<会话ID>/monthly_gmv_20261120.csv",
      "columns": ["biz_date", "gmv"],      "row_count": 18432,      "sample": [        {"biz_date": "2026-11-01", "gmv": 1234567.89},        {"biz_date": "2026-11-02", "gmv": 1345678.90}      ]    }    """
    model_config = ConfigDict(frozen=True, extra="forbid")

    path: str
    columns: list[str]
    row_count: int
    sample: list[dict[str, Any]]