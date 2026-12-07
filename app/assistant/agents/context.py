# 文件：app/assistant/agents/context.py
"""Agent 执行与实时活动协议。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from langchain_core.runnables import RunnableConfig

from app.shared.contracts.analysis import AgentType


@dataclass(frozen=True, slots=True)
class PlannerTurnContext:
    """一次新回合或检查点恢复所用的用户与会话身份。

    frozen + slots：它在请求里被四处传递，任何一层都不该改它。
    恢复一个被中断的 Run 时，这两个值必须和第一次完全相同，否则 thread_id 就变了
    """

    user_id: int
    conversation_id: UUID


@dataclass(frozen=True, slots=True)
class SubagentStatusActivity:
    """一次 Specialist 执行的状态变化。

    delegation_id 就是 Planner 那次 task 工具调用的 id：前端靠它把
    “开始 / 完成”两条事件配对，中间不允许重新生成
    """

    delegation_id: str
    agent_type: AgentType
    status: Literal["running", "completed", "failed", "cancelled"]


def get_thread_id(user_id: int, conversation_id: UUID) -> str:
    """构造全局唯一的 LangGraph 会话线程 ID。

    带上 user_id 是为了让“同一个 conversation_id 属于不同用户”这种脏数据
    也无法串到同一条 checkpoint 线上——隔离靠前缀，不靠上游保证
    """
    # 被谁调：build_planner_config 拼 thread_id 时调用（每次执行 / 读快照各一次）；
    #         manager.delete_conversation_state 清理 Checkpoint 时也用它反查线程键
    # 参数：
    #   user_id: int —— 用户 ID，来自登录态
    #   conversation_id: UUID —— 会话 ID，来自路由或请求体
    # 返回：
    #   str —— 全局唯一的 LangGraph 线程 ID，形如
    #   "user_7:conversation_2b3c…-d4"，同时作为 checkpoint 的 thread_id
    # 怎么做：一个 f-string 把两个身份拼进前缀；隔离逻辑全在"带上 user_id"
    #         这一件事上，不做任何校验或查询
    # 例：user_id=7, conversation_id=2b3c…-d4 → "user_7:conversation_2b3c…-d4"；
    #     另一个用户传入相同的 conversation_id 也得到不同的线程键
    return f"user_{user_id}:conversation_{conversation_id}"


def build_planner_config(user_id: int, conversation_id: UUID) -> RunnableConfig:
    """构造 Planner 根图的 LangGraph 运行配置。
    用途：run_agent_turn 把它传给 planner.astream 做执行配置；
    read_planner_state 用它调 aget_state 读快照。三个子 Agent 不用这份配置。
    """
    # configurable：LangGraph 透传给图、工具、中间件的自定义上下文，会存入 checkpoint
    return RunnableConfig(
        configurable={
            # thread_id：checkpointer 的主线标识，用来读写当前会话的状态快照
            "thread_id": get_thread_id(user_id, conversation_id),
            # checkpoint_ns："" = 根图；子 Agent 不落 checkpoint
            "checkpoint_ns": "",
            # user_id：登录用户标识，工具/中间件深层链路用来鉴权、隔离数据
            "user_id": user_id,
            # conversation_id：会话 ID，转 str 保证 JSON 可序列化；沙箱/日志用它标记
            "conversation_id": str(conversation_id),
        }
    )