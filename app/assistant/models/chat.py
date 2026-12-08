# 文件：app/assistant/models/chat.py
"""Assistant 对话、消息与流事件契约。

本文件是前后端唯一的约定，没有逻辑、全是结构。
每个 HTTP 接口上方有一段注释块，写明路径、请求方式、作用，
以及请求/响应的原始 JSON 长什么样；该接口用到的实体类紧跟在注释块下面。
类定义顺序 = 接口出场顺序，从头读一遍就是一遍前端的调用流程。
"""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    RootModel,
)

from app.shared.contracts.analysis import AgentType

# =====================================================================
# 接口 1：POST /chat/create —— 新建会话
#
# 请求体：
#   {"is_draft": false, "initial_message": "查一下上周GMV"}
#   is_draft 省略时默认 false；initial_message 可不传
#
# 响应体（200）：
#   {"conversation_id": "9c2f8e1a-...", "title": "查一下上周GMV",
#    "update_at": "2026-11-10T15:00:00Z", "running": false}
#   running 永远是 false：会话刚建，还没有后台执行
# =====================================================================


class CreateConversationRequest(BaseModel):
    """创建对话请求。"""

    model_config = ConfigDict(extra="forbid")

    is_draft: bool = Field(default=False, description="是否创建草稿对话")
    initial_message: str | None = Field(
        default=None,
        description="用于初始化标题的首条用户文本",
    )


class ConversationResponse(BaseModel):
    """对话响应。"""

    conversation_id: UUID
    title: str
    update_at: datetime
    running: bool


# =====================================================================
# 接口 2：POST /chat/delete —— 删除会话（支持批量）
#
# 请求体：
#   {"conversation_ids": ["9c2f8e1a-...", "d4a1b2c3-..."]}
#
# 响应体：无（204 No Content）
#   删除是异步的：这里只隐藏会话并登记删除标记，物理资源由后台任务清理
# =====================================================================


class DeleteConversationRequest(BaseModel):
    """删除对话请求。"""

    model_config = ConfigDict(extra="forbid")

    conversation_ids: list[UUID] = Field(
        ...,
        min_length=1,
        description="对话ID列表",
    )


# =====================================================================
# 接口 3：GET /chat/ls —— 当前用户的会话列表
#
# 请求体：无
#
# 响应体（200）：
#   {"conversations": [
#     {"conversation_id": "9c2f8e1a-...", "title": "查一下上周GMV",
#      "update_at": "2026-11-10T15:00:00Z", "running": true},
#     ...]}
#   running 标记哪些会话有后台回合正在执行，前端拿它显示"生成中"
# =====================================================================


class ConversationListResponse(BaseModel):
    """对话列表响应。"""

    conversations: list[ConversationResponse]


# =====================================================================
# 接口 4：GET /chat/ls/{conversation_id} —— 拉一个会话的全部历史消息
#
# 请求体：无
#
# 响应体（200）：每条消息统一投影成 role + parts 结构，
#   parts 是四种 part 的数组，前端按每个 part 的 type 分支渲染：
#   {"messages": [
#     {"message_id": "msg-1", "role": "user",
#      "parts": [{"type": "text", "text": "查一下上周GMV"}],
#      "attachments": null, "finish_reason": null},
#     {"message_id": "msg-2", "role": "assistant",
#      "parts": [
#        {"type": "thinking", "text": "用户想看GMV…", "status": "complete"},
#        {"type": "tool_call", "tool_call_id": "call-1",
#         "name": "execute_sql", "args": {"sql": "SELECT …"}},
#        {"type": "text", "text": "上周GMV是…"}],
#      "attachments": [{"f_path": "output/明细.csv", "media_type": "text/csv"}],
#      "finish_reason": "stop"}]}
#
# —— 下面九个定义就是上面响应体里的积木 ——
# =====================================================================


class TextContent(BaseModel):
    """消息中的文本内容。

    四种 part 共用 type 这个判别字段，下游用 discriminated union 一次解析成具体类型。
    前端按 type 分支渲染，不需要猜字段
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["text"]
    text: str = Field(..., description="文本内容")


class ThinkingContent(BaseModel):
    """模型生成回答前的思考内容。

    status 三态只在流式过程中有用：流到一半断线时停在 streaming，
    历史回放时统一是 complete，被打断的那种标 interrupted
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["thinking"]
    text: str = Field(..., description="思考内容")
    status: Literal["streaming", "complete", "interrupted"] = Field(
        default="complete",
        description="思考生成状态",
    )


class ToolCallPart(BaseModel):
    """消息中的工具调用内容。

    args 是模型给出的原始参数，不做校验也不做裁剪——校验发生在工具内部，
    投影层只负责把“它要调什么、带了什么参数”如实告诉前端
    """

    type: Literal["tool_call"]
    tool_call_id: str = Field(..., description="工具调用ID")
    name: str = Field(..., description="工具名称")
    args: dict = Field(default_factory=dict, description="工具参数")


class ToolResultPart(BaseModel):
    """消息中的工具结果内容。

    content 一定是字符串：工具可能返回结构化数据，但到了对话里就是一段文本，
    结构化由工具自己负责序列化，投影层不再二次解释
    """

    type: Literal["tool_result"]
    tool_call_id: str = Field(..., description="工具调用ID")
    name: str = Field(..., description="工具名称")
    content: str = Field(..., description="工具执行结果")


# 四个角色与 LangChain 的 Human/AI/System/Tool 一一对应，
# 投影时由 isinstance 判断，不由模型自报
MessageRole = Literal["user", "assistant", "tool", "system"]
# 判别联合：解析时先读 type，再决定用哪个模型，避免把 tool_result 解析成 TextContent
MessagePart = Annotated[
    TextContent | ThinkingContent | ToolCallPart | ToolResultPart,
    Field(discriminator="type"),
]


class Attachment(BaseModel):
    """附件。

    f_path 是会话内的相对路径，不是沙箱绝对路径：绝对路径带 conversation_id，
    泄露给前端等于泄露存储布局，下载时由接口层再拼
    """

    f_path: str = Field(..., description="工作区内的文件路径")
    media_type: str | None = Field(default=None, description="附件媒体类型")
    description: str | None = Field(default=None, description="附件说明")


class MessageResponse(BaseModel):
    """返回给客户端的消息。

    message_id 允许为空：有些消息（比如客户端本地乐观插入的）没有服务端 ID。
    finish_reason 直接透传 Provider 给的值，不做归一化——不同 Provider 的取值
    集合不同，强行统一会丢信息
    """

    message_id: str | None = Field(default=None, description="LangGraph 消息ID")
    role: MessageRole = Field(..., description="发送者")
    parts: list[MessagePart] = Field(..., description="消息片段")
    attachments: list[Attachment] | None = Field(default=None, description="附件列表")
    finish_reason: str | None = Field(default=None, description="完成原因")


class MessageListResponse(BaseModel):
    """消息列表响应。"""

    messages: list[MessageResponse]


# =====================================================================
# 接口 5：POST /chat/stream —— 发一条用户消息，启动后台回合并订阅事件流
#
# 请求体：
#   {"conversation_id": "9c2f8e1a-...",
#    "message": {"parts": [{"type": "text", "text": "查一下上周GMV"}]}}
#
# 响应体：不是 JSON，是 SSE 事件流（Content-Type: text/event-stream）。
#   每帧一行 data: 开头的 JSON，type 字段六种取值，依次定义在下面：
#   data: {"type": "thinking",        "message_id": "msg-2", "delta": "用户想看…", "reset": true}
#   data: {"type": "message_delta",   "message_id": "msg-2", "delta": "上周GMV", "reset": true}
#   data: {"type": "subagent_status", "delegation_id": "dlg-1",
#          "agent_type": "explorer", "status": "running"}
#   data: {"type": "message",         "message": {…同接口 4 的单条消息结构…}}
#   data: {"type": "error",           "content": "模型调用失败，请稍后重试。"}
#   data: {"type": "done"}
# =====================================================================


class UserMessageRequest(BaseModel):
    """用户提交给 Agent 的消息。

    parts 目前只接受 TextContent：附件走单独的上传接口先落到沙箱，
    再在文本里引用路径，不通过这个消息体传二进制
    """

    model_config = ConfigDict(extra="forbid")

    parts: list[Annotated[TextContent, Field(discriminator="type")]] = Field(
        ..., min_length=1, description="文本片段"
    )


class ChatStreamRequest(BaseModel):
    """SSE 聊天请求。

    一次请求只处理一条消息；会话 ID 必须已在目录表里存在，
    不存在就报错而不是隐式创建
    """

    model_config = ConfigDict(extra="forbid")

    conversation_id: UUID = Field(..., description="对话ID")
    message: UserMessageRequest = Field(..., description="用户消息")


class ChatStreamMessageEvent(BaseModel):
    """SSE 消息事件。"""

    type: Literal["message"]
    message: MessageResponse = Field(..., description="消息内容")


class ChatStreamThinkingEvent(BaseModel):
    """Planner 模型思考增量事件。

    reset=True 表示“追加这段之前先清空该消息已有的思考文本”。
    为什么需要它：Provider 可能把思考内容分多次重发（先是草稿，再是完整版），
    前端只有拿到这个标志才能正确覆盖而不是拼接
    """

    type: Literal["thinking"]
    message_id: str = Field(..., description="所属 assistant 消息ID")
    delta: str = Field(..., description="本次新增的思考文本")
    reset: bool = Field(
        default=False,
        description="是否在追加本增量前清空该消息已有思考文本",
    )


class ChatStreamMessageDeltaEvent(BaseModel):
    """Planner assistant 正文增量事件。

    与思考增量分成两个事件类型而不是同一个带 kind 字段：
    前端对两者的渲染方式完全不同（一个是折叠区，一个是正文），分开更好写
    """

    type: Literal["message_delta"]
    message_id: str = Field(..., description="所属 assistant 消息ID")
    delta: str = Field(..., description="本次新增的正文文本")
    reset: bool = Field(
        default=False,
        description="是否在追加本增量前清空该消息已有正文文本",
    )


class ChatStreamErrorEvent(BaseModel):
    """SSE 错误事件。"""

    type: Literal["error"]
    content: str = Field(..., description="错误信息")


class ChatStreamDoneEvent(BaseModel):
    """SSE 完成事件。"""

    type: Literal["done"]


class ChatStreamSubagentStatusEvent(BaseModel):
    """Specialist 执行状态事件。

    delegation_id 由 Planner 委派时生成，前端用它把“开始”和“结束”两次事件对上；
    agent_type 是四个角色的枚举，status 四态由中间件上报
    """

    type: Literal["subagent_status"]
    delegation_id: str
    agent_type: AgentType
    status: Literal[
        "running",
        "completed",
        "failed",
        "cancelled",
    ]


# 六种事件的判别联合。RootModel 包一层，是为了让 ChatStreamEvent 本身
# 序列化出来就是 {"type": ..., ...}，而不是再套一个字段名
ChatStreamEventPayload = Annotated[
    ChatStreamMessageEvent
    | ChatStreamThinkingEvent
    | ChatStreamMessageDeltaEvent
    | ChatStreamErrorEvent
    | ChatStreamDoneEvent
    | ChatStreamSubagentStatusEvent,
    Field(discriminator="type"),
]


class ChatStreamEvent(RootModel[ChatStreamEventPayload]):
    """单个 SSE data 帧的 JSON 事件。"""


# =====================================================================
# 接口 6：POST /chat/{conversation_id}/resume —— 恢复中断的回合
#
# 请求体：无（只有路径参数）
# 响应体：SSE 流，帧结构与接口 5 完全相同（复用上面六个事件）
#
# 无新实体类。
# =====================================================================

# =====================================================================
# 接口 7：GET /chat/{conversation_id}/run —— 查询会话是否正在后台执行
#
# 请求体：无
# 响应体（200）：
#   {"running": true}
# =====================================================================


class ConversationRunStatusResponse(BaseModel):
    """Conversation 后台 Planner Run 状态。"""

    running: bool


# =====================================================================
# 接口 8：GET /chat/{conversation_id}/events —— 断线重连续订
#
# 请求体：无
# 响应体：SSE 流，从断开时的位置继续补发（复用上面六个事件）
#
# 接口 9：POST /chat/{conversation_id}/stop —— 用户喊停当前回合
#
# 请求体：无
# 响应体：无（204 No Content）
#
# 接口 10：GET /chat/get —— 下载会话工作区里的附件
#
# 请求：查询参数 conversation_id=<uuid>&f_path=output/明细.csv
# 响应体：文件字节流（不是 JSON），Content-Type 按扩展名推断
#
# 接口 8、9、10 都没有新实体类：
#   8 和 9 复用六个事件；10 的 f_path 就是 Attachment.f_path 那个相对路径，
#   Attachment 在接口 4 那组已经定义过了
# =====================================================================