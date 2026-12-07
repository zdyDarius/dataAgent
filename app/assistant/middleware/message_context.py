# 文件：app/assistant/agents/middleware/message_context.py
"""将用户消息接收时间投影到模型请求。"""

from collections.abc import Awaitable, Callable
from typing import Any

from langchain.agents.middleware.types import (
    AgentMiddleware,
    ModelRequest,
    ModelResponse,
)
from langchain_core.messages import AnyMessage, HumanMessage


class MessageContextMiddleware(AgentMiddleware[Any, Any, Any]):
    """向模型提供用户消息时间，不影响前端展示。

    在模型调用前改 messages，而不是在落库时改：
    落库的那份要保持原样（前端要看到用户原话），只有发给模型的那份带时间
    """

    def wrap_model_call(
        self,
        request: ModelRequest[Any],
        handler: Callable[[ModelRequest[Any]], ModelResponse[Any]],
    ) -> ModelResponse[Any]:
        """同步投影用户消息时间。"""
        # 被谁调：langchain 中间件机制在同步模型调用前自动触发（每次调模型一次）；
        #         实际上 Planner 跑在异步路径，走的是下面的 awrap_model_call
        # 参数：
        #   request: ModelRequest[Any] —— 本次模型请求上下文，.messages 是发给模型的
        #   全部历史消息；.override(...) 生成改写后的新请求
        #   handler: Callable —— 下游（下一个中间件或真正的模型调用），
        #   收改写后的 request 并返回 ModelResponse
        # 返回：
        #   ModelResponse[Any] —— 原样透传 handler 的结果，不做任何加工
        # 怎么做（一行装配）：request.override(messages=_project_messages(request.messages))
        #   ——投影逻辑在 _project_messages，本方法只负责把产出塞回请求再转发
        #   数据流：request.messages → _project_messages（用户消息前置时间块）
        #   → override 生成新 request → handler 继续往下
        # 例：历史里 3 条用户消息 → 3 条都被换成了带"当前时间：…"前缀的副本
        return handler(request.override(messages=_project_messages(request.messages)))

    async def awrap_model_call(
        self,
        request: ModelRequest[Any],
        handler: Callable[[ModelRequest[Any]], Awaitable[ModelResponse[Any]]],
    ) -> ModelResponse[Any]:
        """异步投影用户消息时间。"""
        # 被谁调：langchain 中间件机制在异步模型调用前自动触发——Planner 和三个
        #         Specialist 每次调模型各一次，一轮对话里就是多次
        # 参数：
        #   request: ModelRequest[Any] —— 同步版相同；.messages 为待发模型的历史消息
        #   handler: Callable —— 下游异步调用，返回 Awaitable[ModelResponse]
        # 返回：
        #   ModelResponse[Any] —— await handler 的结果原样返回
        # 怎么做（一行装配）：与 wrap_model_call 相同的投影，只是 await 转发；
        #   投影逻辑集中在 _project_messages，两个包装方法不各写一份
        #   数据流：request.messages → _project_messages → override → await handler
        # 例：用户消息带 received_at="2026-11-06 10:00" → 模型看到的第一块内容是
        #     "当前时间：2026-11-06 10:00"
        return await handler(
            request.override(messages=_project_messages(request.messages))
        )


def _project_messages(messages: list[AnyMessage]) -> list[AnyMessage]:
    """向用户消息添加时间提示，不改写持久化消息。"""
    # 被谁调：wrap_model_call / awrap_model_call 各调一次（每次模型调用必经）；
    #         两个包装方法共享这一份投影实现
    # 参数：
    #   messages: list[AnyMessage] —— 将发给模型的全部历史消息，来自 request.messages；
    #   其中用户消息的 additional_kwargs["received_at"] 是落库时记的接收时间（str）
    # 返回：
    #   list[AnyMessage] —— 新列表：用户消息换成带时间块的浅拷贝，
    #   其余消息原对象原样放回；原列表与原对象都不被修改
    # 怎么做（逐条判断，只改用户消息）：
    #   1. 遍历 messages，读 additional_kwargs.get("received_at")
    #   2. 是 HumanMessage 且 received_at 是 str 才处理：content 统一转成 block 列表
    #      （str 包成 [{"type":"text","text":…}]），再前置时间块
    #      {"type":"text","text":"当前时间：…"}
    #   3. model_copy(update={"content":…}) 浅拷贝改字段——checkpoint 里存的还是原文
    #   4. 其余消息直接 append 原对象
    #   数据流：request.messages → 本函数产新列表 → override → 只影响模型可见的那份
    # 例：用户消息 content="查一下销量" → 模型看到
    #     [{"当前时间：…"}, {"查一下销量"}]，前端与库里仍是原文
    projected: list[AnyMessage] = []
    for message in messages:
        received_at = message.additional_kwargs.get("received_at")
        if isinstance(message, HumanMessage) and isinstance(received_at, str):
            # content 可能是 str，也可能是 block 列表。统一转成列表再前置时间块，
            # 两种形状最终都变成同一种结构，模型侧不用分支
            content = (
                [{"type": "text", "text": message.content}]
                if isinstance(message.content, str)
                else list(message.content)
            )
            timestamp = {
                "type": "text",
                "text": f"当前时间：{received_at}",
            }
            # model_copy 是浅拷贝改字段：原消息对象不动，checkpoint 里存的还是原文。
            # 时间块放在最前面，模型先读到“现在是什么时候”，再读用户问题
            projected.append(
                message.model_copy(update={"content": [timestamp, *content]})
            )
            continue
        projected.append(message)
    return projected