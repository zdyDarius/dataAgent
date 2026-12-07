# 文件：app/assistant/agents/middleware/task_activity.py
"""发布内置 task 的开始、完成、失败和取消状态。"""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ToolCallRequest
from langchain_core.messages import ToolMessage
from langgraph.types import Command

from app.assistant.agents.context import (
    SubagentStatusActivity,
)
from app.shared.contracts.analysis import AGENT_TYPES


class TaskActivityMiddleware(AgentMiddleware):
    """不实现委派，只报状态：task 调用前后各发一条事件，前端据此显示"Explorer 正在跑"。"""

    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command[Any]]],
    ) -> ToolMessage | Command[Any]:
        # 三道判断放行非目标调用：不是 task / 无 call_id（前端没法配对事件）/ 角色名是模型编的
        if request.tool_call["name"] != "task":
            return await handler(request)
        call_id = request.tool_call["id"]
        if call_id is None:
            return await handler(request)
        agent_type = request.tool_call["args"].get("subagent_type")
        if agent_type not in AGENT_TYPES:
            return await handler(request)
        # writer 只进 LangGraph 内存流；run.py 的 astream 消费端读出后转成 SSE 的 subagent_status
        writer = request.runtime.stream_writer
        writer(SubagentStatusActivity(call_id, agent_type, "running"))
        try:
            result = await handler(request)
        except asyncio.CancelledError:
            writer(SubagentStatusActivity(call_id, agent_type, "cancelled"))
            raise
        except Exception:
            writer(SubagentStatusActivity(call_id, agent_type, "failed"))
            raise
        else:
            # task 失败不抛异常、返回 status="error" 的 ToolMessage：不判这行，失败会被报成 completed
            failed = isinstance(result, ToolMessage) and result.status == "error"
            writer(
                SubagentStatusActivity(
                    call_id, agent_type, "failed" if failed else "completed"
                )
            )
            return result