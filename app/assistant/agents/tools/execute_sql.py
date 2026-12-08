# 文件：app/assistant/agents/tools/execute_sql.py
"""Explorer 受控只读 SQL 执行工具。"""

from typing import Annotated, Any
from uuid import UUID

from langchain.tools import ToolRuntime, tool
from langchain_core.tools import BaseTool

from app.query.errors import QueryPermissionDeniedError, QueryRejectedError
from app.query.services.execution_handler import QueryExecutionHandler


def create_execute_sql_tool(handler: QueryExecutionHandler) -> BaseTool:
    """使用查询用例处理器构建只读 SQL 工具。

    工厂 + 闭包而不是全局单例：handler 要能按需替换（测试、多租户），
    依赖藏在工具内部，模型看不到也不需要知道
    """

    @tool("execute_sql")
    async def execute_sql_tool(
        runtime: ToolRuntime,
        sql: Annotated[str, "需要执行的单条 Doris 只读 SQL"],
        purpose: Annotated[str, "本次 SQL 的具体查询目的"],
    ) -> dict[str, Any]:
        """安全执行只读 SQL 并写入会话产物。"""
        try:
            # 身份只能从 config 取：工具参数是模型填的，模型可以填别人的 user_id
            configurable = runtime.config.get("configurable", {})
            result = await handler.execute(
                configurable["user_id"],
                UUID(configurable["conversation_id"]),
                sql,
                purpose=purpose.strip(),
            )
        except QueryPermissionDeniedError:
            # 唯一重试无意义的错误：hint 明说别重试，能省掉好几轮无效调用
            return {
                "status": "error",
                "code": "permission_denied",
                "message": "当前账号没有执行该查询所需的数据访问权限",
                "hint": "停止当前任务，将权限不足的原因告知用户，不重试或尝试绕过权限",
            }
        except QueryRejectedError as exc:
            # 把完整校验结果给模型：只说"被拒绝"它会瞎猜着改
            return {
                "status": "error",
                "message": "SQL 在提交 Doris 执行前未通过校验",
                "hint": "请根据 validation.issues 修正 SQL，然后再次调用 execute_sql",
                "validation": exc.result.model_dump(mode="json"),
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "status": "error",
                "message": str(exc).strip() or "只读查询执行失败",
                "details": [
                    {
                        "type": type(exc).__name__,
                        "msg": str(exc).strip() or "异常未提供详情",
                    }
                ],
            }
        return {"status": "success", **result.model_dump(mode="json")}

    return execute_sql_tool