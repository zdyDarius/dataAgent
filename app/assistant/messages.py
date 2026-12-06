# 文件：app/assistant/messages.py
"""Assistant 消息转换、产物标记解析、流式分片处理模块
核心职责分成3大块：
1. 普通消息转换：LangChain 消息对象 ↔ 前端定义的消息结构 MessageResponse
2. artifact 产物标记解析：识别 [[DATAAGENT_ARTIFACT:/xxx]]，跳过代码块内标记、校验沙箱文件、正文剔除标记行，生成附件
3. 流式增量解析：处理 AIMessageChunk，区分思考分片/文本分片，输出给前端的 delta 事件
"""

from __future__ import annotations

import mimetypes
import re
import uuid
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, TypedDict, cast
from uuid import UUID

from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    BaseMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from loguru import logger

from app.assistant.models import chat as chat_schema

if TYPE_CHECKING:
    from app.sandbox import DockerSandboxManager

# 产物标记正则：独占一行，行首最多3空格，路径以/开头
_ARTIFACT_DIRECTIVE_PATTERN = re.compile(
    r"^[ ]{0,3}\[\[DATAAGENT_ARTIFACT:(/[^\r\n]+?)\]\][\t ]*$"
)
# markdown代码围栏正则：识别 ``` / ~~~，围栏内部的标记不解析为附件
_MARKDOWN_FENCE_PATTERN = re.compile(r"^[ ]{0,3}(?P<marker>`{3,}|~{3,})")


# ======================= 模块内调用关系（谁调谁） =======================
# 三个入口，中间共用 reasoning_text；project_messages 是共用的批量包装：
#
# ① 历史整批（打开会话，整个会话一次读回，前端整体替换）
#    list_messages（conversation.py:50）       读 values["messages"]
#      └─→ project_messages                    整批投成数组
#
# ② 一次对话内 · 完整消息（updates 流，节点跑完才到）
#    run.py:600  project_messages(update_messages(chunk["data"]))
#      ├─→ update_messages                     只挑 model / tools 的消息
#      └─→ langchain_message_to_schema         逐条翻译
#            ├─→ reasoning_text                取思考文本
#            └─→ _resolve_artifacts            仅 task 结果 / 最终回答
#                  ├─→ _transform_artifact_directives   第一遍：只收集，不删
#                  └─→ files.resolve_artifacts          沙箱整批校验
#                再调一次 _transform_artifact_directives(text, accepted)
#                                                     第二遍：删标记行
#
# ③ 一次对话内 · 碎片（messages 流，逐帧到）
#    run.py:574  先丢 lc_agent_name != "planner" 的 token
#      └─→ MessageDeltaParser.parse            每帧 → ("thinking"/"text", 增量)
#            └─→ reasoning_text                取思考文本
#
# 独立入口（不属于上面三条）：
#    schema_to_human_message（run.py:511）      每轮新消息调一次
# ========================================================================


# ====================== 1、用户消息入口：前端请求 → LangChain HumanMessage ======================
def schema_to_human_message(
        message: chat_schema.UserMessageRequest,
) -> HumanMessage:
    """把前端提交的用户消息转成 LangGraph 认识的 HumanMessage。

    作用：请求体 parts 摊平成 LangChain content blocks，再补消息 id 与接收时间。
    参数：
        message：一次请求的用户消息（UserMessageRequest），字段只有 parts。
            parts 是文本块列表，最少 1 块；当前只有 TextContent 一种块：
              {"type": "text", "text": "查上个月华东区GMV"}
            前端按 type 选渲染方式；附件不走这里——先调上传接口落到沙箱，
            再在 text 里写路径引用。
    返回：
        HumanMessage：id 新生成，content 是块列表，kwargs 里带 received_at。
    步骤：
        1. parts 每块 model_dump() 成 dict，组成 content 列表；
        2. 组装 HumanMessage：新 uuid + 该列表 + UTC 接收时间。
    """
    # ── ① parts 每块摊平：TextContent(type="text", text="查上个月GMV")
    #      → {"type": "text", "text": "查上个月GMV"}，形状是 LangChain content block
    #      传列表不拼字符串：以后加图片/文件块接口不变，模型也能分段看
    content_parts = [part.model_dump() for part in message.parts]

    return HumanMessage(
        # id 当场生成：后续去重、前端乐观更新都要一个确定的稳定值
        id=str(uuid.uuid4()),
        content=content_parts,
        # received_at 是给模型的时间锚点：“最近三个月”要有基准
        # 放 additional_kwargs 不进正文，投影时也不会漏到前端
        additional_kwargs={"received_at": datetime.now(UTC).isoformat()},
    )


# ====================== 2、批量消息投影：批量转成前端消息结构 ======================
async def project_messages(
        messages: Iterable[object],
        files: DockerSandboxManager,
        user_id: int,
        conversation_id: UUID,
) -> list[chat_schema.MessageResponse]:
    """
    功能：批量转换消息列表，过滤无效消息，输出前端可渲染的消息数组
    【调用方】两处：
        1. list_messages 会话打开加载历史消息
        2. run_agent_turn，流式更新时传入update_messages产出的消息
    参数：
        messages：消息迭代器，LangGraph状态里的原始消息，会混非消息对象
        files：沙箱管理器，用来校验产物文件路径
        user_id、conversation_id：会话ID，定位沙箱会话目录
    返回：MessageResponse列表，顺序和输入保持一致，转换失败直接丢弃
    """
    return [
        schema
        for message in messages
        if isinstance(message, BaseMessage)
           and (
               schema := await langchain_message_to_schema(
                   message, files, user_id, conversation_id
               )
           )
           is not None
    ]


# ====================== 3、单条消息转换核心：LangChain消息 → 前端MessageResponse ======================
async def langchain_message_to_schema(
        message: BaseMessage,
        files: DockerSandboxManager,
        user_id: int,
        conversation_id: UUID,
) -> chat_schema.MessageResponse | None:
    """翻译单条消息为前端 MessageResponse，顺带处理产物标记。

    参数：
        message：完整消息（Human / AI / Tool / System），不是流式 chunk。
        files：沙箱门面，只有产物校验会用到，普通消息不碰它。
        user_id / conversation_id：定位会话工作目录，生成附件路径。
    返回：
        MessageResponse；不认识的消息类型返回 None，由调用方过滤。
    步骤：
        1. ToolMessage → role=tool，一个 ToolResultPart，跳到第 3 步；
        2. 其余三类 → 定 role、拼 parts（正文 / 思考 / 工具调用）；
        3. 判资格：只有 task 结果和最终回答才扫产物标记，其余直接返回；
        4. 扫标记 → 过沙箱校验 → 挂 attachments、删正文标记行。
    """
    # 分支 1：ToolMessage 是工具的执行结果（"要调工具"在 AIMessage 里）
    if isinstance(message, ToolMessage):
        # 例：ToolMessage(id="msg-003", tool_call_id="call-001",
        #                name="python_run", content="执行结果...")
        schema = chat_schema.MessageResponse(
            message_id=message.id,
            role="tool",
            parts=[
                chat_schema.ToolResultPart(
                    type="tool_result",
                    tool_call_id=message.tool_call_id,
                    name=message.name or "",
                    content=str(message.content),  # 工具可能返回 list，统一转字符串
                )
            ],
        )

    # 分支 2：AI / 用户 / 系统消息
    else:
        # role 决定前端怎么渲染这条消息
        role: chat_schema.MessageRole
        if isinstance(message, AIMessage):
            role = "assistant"
        elif isinstance(message, HumanMessage):
            role = "user"
        elif isinstance(message, SystemMessage):
            role = "system"
        else:
            # 框架私有消息（如 SummarizationMessage），前端不认识 → 丢弃
            return None

        # 先取正文：三种消息都有 text，空串就不加 part
        parts: list[chat_schema.MessagePart] = (
            [chat_schema.TextContent(type="text", text=message.text)]
            if message.text
            else []
        )

        # AI 消息可能还有思考和 tool_calls，三个字段独立，有几个拼几个
        if isinstance(message, AIMessage):
            # 思考插最前：前端按数组顺序渲染，观感是 思考 → 正文 → 工具卡片
            # 例：text="复购率 32.5%"，思考="先过滤有效订单"
            #     → [ThinkingContent("先过滤…"), TextContent("复购率 32.5%")]
            if reasoning := reasoning_text(message):
                parts.insert(
                    0,
                    chat_schema.ThinkingContent(
                        type="thinking",
                        text=reasoning,
                        status="complete",
                    ),
                )
            # 一个 tool_call 一个 part；args 原样转给前端，校验在工具内部
            # 例：{"id":"call-001","name":"python_run","args":{"code":"df.head()"}}
            parts.extend(
                chat_schema.ToolCallPart(
                    type="tool_call",
                    tool_call_id=tool_call.get("id") or "",
                    name=tool_call.get("name") or "",
                    args=cast(dict[str, object], tool_call.get("args", {})),
                )
                for tool_call in message.tool_calls
            )

        # finish_reason 原样透传："stop" 正常 / "tool_calls" 要调工具 / None 没给
        schema = chat_schema.MessageResponse(
            message_id=message.id,
            role=role,
            parts=parts,
            finish_reason=message.response_metadata.get("finish_reason"),
        )

    # 只有两类消息可能带产物，其余在这里就返回，不碰沙箱：
    # ① task 结果：子 Agent 交付的文本，报表从这条路径回来；
    # ② 最终回答：不再调工具且正常结束（"length" 截断的末尾可能是半条指令）。
    is_task_result = (
            isinstance(message, ToolMessage)
            and message.name == "task"
            and isinstance(message.content, str)
    )
    is_final_answer = (
            isinstance(message, AIMessage)
            and not message.tool_calls
            and schema.finish_reason in {None, "stop"}
    )
    if not is_task_result and not is_final_answer:
        return schema

    # 要扫的原文：task 结果整段；最终回答逐段取 TextContent
    if is_task_result:
        texts = [message.content]
    else:
        # 例：["分析完成，报表如下：", "[[DATAAGENT_ARTIFACT:/data/…/gmv.csv]]"]
        texts = [
            part.text
            for part in schema.parts
            if isinstance(part, chat_schema.TextContent)
        ]

    # 过沙箱确认文件存在；通过的路径和附件一起返回，全无效就是空列表
    accepted_paths, attachments = await _resolve_artifacts(
        texts, files, user_id, conversation_id
    )
    if not accepted_paths:
        # 标记一行不删：用户能看到模型想交付什么，只是文件不存在
        return schema

    # 校验通过的才能变成下载附件（同一文件多次引用只出一个）
    schema.attachments = attachments

    # 删掉已变成下载按钮的标记行；代码块里的示例、无效标记都保留
    if is_task_result:
        for part in schema.parts:
            if isinstance(part, chat_schema.ToolResultPart):
                part.content = _transform_artifact_directives(
                    part.content, accepted_paths
                )[0]
    if is_final_answer:
        for part in schema.parts:
            if isinstance(part, chat_schema.TextContent):
                part.text = _transform_artifact_directives(part.text, accepted_paths)[0]
        # 只发文件不说话的回答：删完是空文本，清掉免得前端渲染空气泡
        schema.parts = [
            part
            for part in schema.parts
            if not isinstance(part, chat_schema.TextContent) or part.text
        ]

    return schema


# ====================== 4、流式增量结构定义 ======================
class MessageDelta(TypedDict):
    """流式推给前端的增量事件结构
    message_id：归属消息id
    delta：新增文本片段
    reset：True=新建一块渲染；False=追加内容
    """
    message_id: str
    delta: str
    reset: bool


# ====================== 5、流式分片解析器：处理AIMessageChunk，产出delta事件 ======================
class MessageDeltaParser:
    """把 messages 流的碎片翻成前端能直接渲染的增量事件。

    基础：messages 流一帧就是一个 AIMessageChunk，只带新增的几个字；
         N 帧相加才是完整消息（id 不变）。所以前端得先建一个气泡再往里追加，
         判断"建还是追加"就是 reset。
    _seen 记本回合已发首帧的 (类型, 消息ID)：同一条消息的思考和正文各算一路，
    所以两路第一次出现时各 reset=True 一次。
    【被谁调】run_agent_turn（services/run.py:519），每回合 new 一个，随回合丢弃。
    """

    def __init__(self) -> None:
        # 空集合：本回合还没发过任何首帧，第一帧必然 reset=True
        # 例：{("thinking", "run-01"), ("text", "run-01")}
        self._seen: set[tuple[str, str]] = set()

    def parse(self, data: object) -> Iterator[tuple[Literal["thinking", "text"], MessageDelta]]:
        """把一帧 messages 分片翻成 thinking / text 增量，并算 reset。

        作用：一帧只带新增的字，这里判它属于思考还是正文，并标好是不是首帧。
        参数：
            data：messages 流一帧的 data，二元组（消息, 元数据）。
                例：(AIMessageChunk(content="好的", id="run-01"),
                     {"langgraph_node": "model", "langgraph_step": 1})
                不是二元组（例如 updates 的 dict）→ 一条都不出。
        返回：
            生成器，产出 (kind, MessageDelta)：
                ("text", {"message_id": "run-01", "delta": "好的", "reset": True})
                ("text", {"message_id": "run-01", "delta": "继续说", "reset": False})
            一帧两路都有字就出两条；两路都空 → 一条不出。
        步骤：
            1. 验二元组，不是就结束；
            2. 验 data[0] 是 AIMessageChunk 且有 id（ToolMessage、无 id 的帧不要）；
            3. 取两路文本：思考 reasoning_text(message)、正文 message.text；
            4. 逐路判空，(kind, message_id) 首次进 _seen 时 reset=True，然后 yield。
        """
        if not isinstance(data, tuple) or len(data) != 2:
            return
        # data[0] 是这帧增量，data[1] 是来源信息（哪个节点、第几步），这里不用
        message, _metadata = data
        if not isinstance(message, AIMessageChunk) or message.id is None:
            return  # 整条 ToolMessage / 无 id 帧 → 没法归并
        message_id = str(message.id)  # "run-01"，同一条回复的所有帧共用
        # 一帧可能两路都有字（边想边说），逐路取出，空的那路下面跳过
        parts: tuple[tuple[Literal["thinking", "text"], str | None], ...] = (
            ("thinking", reasoning_text(message)),  # "先看表结构"，没有是 None
            ("text", message.text),  # "好的"，没有是 ""
        )
        for kind, text in parts:
            if not text:
                continue  # 这帧该路没字 → 不出空帧
            key = (kind, message_id)  # 例：("text", "run-01")
            reset = key not in self._seen  # 首帧不在集合里 → True；之后 False
            self._seen.add(key)
            yield kind, MessageDelta(
                message_id=message_id,  # 前端按它找气泡
                delta=text,  # "好的"，往气泡里追加
                reset=reset,  # True=新气泡 / False=追加
            )


# ====================== 6、从updates流提取完整AI/工具消息 ======================


def update_messages(data: object) -> Iterator[AIMessage | ToolMessage]:
    """从 updates 分片里挑出 model / tools 两个节点的完整消息。

    作用：updates 每个节点跑完写回一次状态补丁，这里只留对话消息；
         中间件、路由写的 retries 之类不是消息，跳过。
    参数：
        data：updates 流一帧的 data，{节点名: 该节点写入的更新}。
            例 1 只有 model：
                {"model": {"messages": [AIMessage(content="好的", tool_calls=[])]}}
            例 2 model 与中间件同写（retries 是补丁，不要）：
                {"model": {"messages": [AIMessage(...)]},
                 "middleware_x": {"retries": 1}}
            例 3 只有 tools：
                {"tools": {"messages": [ToolMessage(content='{"rows": 12}')]}}
            不是 dict（例如 messages 流的二元组）→ 一条都不出。
    返回：
        生成器，逐条抛完整消息（不是碎片）。
            例 2 只出那条 AIMessage；HumanMessage 和 retries 补丁都不出。
    步骤：
        1. 不是 Mapping → 结束；
        2. 只查 model、tools，取该节点更新里的 "messages" 列表；
        3. 逐条判类型，是 AIMessage / ToolMessage 才 yield。
    """
    if not isinstance(data, Mapping):
        return
    for node in ("model", "tools"):
        update = data.get(node)
        # update 例：{"messages": [AIMessage(content="好的", tool_calls=[])]}
        messages = update.get("messages") if isinstance(update, Mapping) else None
        if not isinstance(messages, list):
            continue
        for message in messages:
            # 列表里可能混进非消息对象；只留"回复"和"工具结果"两种
            if isinstance(message, AIMessage | ToolMessage):
                yield message


# ====================== 7、统一读取思考文本，兼容两种模型返回格式 ======================
def reasoning_text(message: BaseMessage) -> str | None:
    """
    功能：提取模型思考内容，兼容两种格式
    【调用方】两处：
        1. 本文件 langchain_message_to_schema，每条AI消息转换时调用
        2. 本文件 MessageDeltaParser.parse，每个流式chunk分片调用
    1. additional_kwargs["reasoning_content"]：DeepSeek这类推理接口
    2. content_blocks 里面 type="reasoning" 的块：LangChain新标准多模态块
    返回：思考文本，无思考返回None
    """
    # 思考方式返回1: DeepSeek 这类 OpenAI 兼容接口。它在响应 JSON 里多返回一个字段
    """
    AIMessage(
        content="复购率 32.5%",
        additional_kwargs={"reasoning_content": "先过滤有效订单，再分组统计"},
    )
    """

    if isinstance(reasoning := message.additional_kwargs.get("reasoning_content"), str):
        return reasoning or None

    # 思考方式返回2: LangChain 新标准多模态块。它在响应 JSON 里多返回一个字段
    """
    AIMessage(
        content=[
            {"type": "reasoning", "reasoning": "先确认复购率口径"},
            {"type": "text", "text": "复购率 32.5%"},
        ],
    )

    m1（纯文本）:
      content        = "复购率 32.5%"        ← 是一个字符串
      content_blocks = [{"type": "text", "text": "复购率 32.5%"}]   ← 包成块了  永远是 list[dict]，每个 dict 都有 type

    m2（块列表）:
      content        = [{"type":"reasoning",...}, {"type":"text",...}]
      content_blocks = 一模一样     永远是 list[dict]，每个 dict 都有 type

    """
    return (
            "".join(
                text
                for block in message.content_blocks
                if block.get("type") == "reasoning"
                and isinstance(text := block.get("reasoning"), str)
            )
            or None
    )


# ====================== 8、文本扫描状态机：识别围栏、收集/删除产物标记 ======================
def _transform_artifact_directives(
        text: str,
        removable_paths: set[str] | None = None,
) -> tuple[str, list[str]]:
    """
    功能：逐行扫描文本，用状态机跟踪markdown代码围栏
    【调用方】两处：
        1. 本文件 langchain_message_to_schema，对正文/tool结果做标记剥离
        2. 本文件 _resolve_artifacts，只收集路径、不删除
    1. 围栏内：标记直接忽略，原样保留
    2. 围栏外：匹配产物标记，收集路径
    参数：removable_paths=None 只收集路径，不删除；传入集合，命中的标记行删掉
    返回：(处理后的文本, 全部扫描到的标记路径列表)
    """
    paths: list[str] = []  # 收集到的所有指令路径（调用方要用，不管删不删都记）
    output: list[str] = []  # 要写回的行，最后 join 成新正文
    fence_character: str | None = None  # 当前所在代码块用的符号（` 或 ~）；None = 在正文区
    fence_length = 0  # 开栅栏用了几个符号（``` 是 3 个）

    # keepends=True：每行末尾保留 \n，最后原样拼回不丢换行
    for line in text.splitlines(keepends=True):
        # 剥掉行尾换行再匹配，免得干扰 $ 行尾锚点和 fullmatch
        content = line.rstrip("\r\n")

        # ═══ 第一关：这行是不是围栏行（``` 或 ~~~ 开头）═══
        fence_match = _MARKDOWN_FENCE_PATTERN.match(content)
        if fence_match is not None:
            marker = fence_match.group("marker")  # 比如 "```"，或嵌套用的 "~~~~~"
            if fence_character is None:
                # 正文区遇到围栏 = 开栅栏：记下符号和个数，进代码区
                fence_character, fence_length = marker[0], len(marker)
            elif (
                    marker[0] == fence_character  # 闭栅栏必须同符号（``` 开的不能用 ~ 闭）
                    and len(marker) >= fence_length  # 且连数不少于开栅栏（CommonMark：`````` 开的块里 ``` 不算闭）
                    and not content[fence_match.end():].strip()  # 行尾没别的内容
            ):
                fence_character = None  # 三个条件都满足 = 闭栅栏，回正文区
            output.append(line)  # 围栏行本身原样保留（开、闭都一样）
            continue  # 围栏行不参与指令识别，直接下一行

        # ═══ 第二关：只有不在代码块里，才试指令 ═══
        if fence_character is None:
            # content = "  [[DATAAGENT_ARTIFACT:/data/6f1d1f11-…/output/gmv.csv]]  "   # 行首2空格+行尾2空格
            directive_match = _ARTIFACT_DIRECTIVE_PATTERN.fullmatch(content)
            if directive_match is not None:
                # m.group(0)   # "[[DATAAGENT_ARTIFACT:/data/6f1d1f11-…/output/gmv.csv]]"   ← 整个匹配到的内容
                # m.group(1)   # "/data/6f1d1f11-…/output/gmv.csv"                          ← 第 1 个括号里的内容
                # m.start()    # 0（匹配起点在原字符串的位置）
                # m.end()      # 37
                path = directive_match.group(1)  # 捕获组 1 = 路径，如 /data/6f1d1f11-…/output/gmv.csv
                paths.append(path)  # 先记下：校验阶段要用完整清单
                # removable_paths=None → 只收集不删（校验阶段的用法）
                # 传了集合 → 路径校验通过，这一行不写进 output = 从正文里删掉
                if removable_paths is not None and path in removable_paths:
                    continue  # 注意：跳过了下面的 output.append
        # 走到这里才写回：普通正文、代码块内的行、校验没通过的指令行
        output.append(line)

    return "".join(output), paths


# ====================== 9、沙箱路径校验：验证标记里的文件是否合法 ======================
async def _resolve_artifacts(
        texts: Iterable[str],
        files: DockerSandboxManager,
        user_id: int,
        conversation_id: UUID,
) -> tuple[set[str], list[chat_schema.Attachment]]:
    """
    功能：批量校验产物路径，过沙箱确认文件存在且可下载，通过的生成附件
    【调用方】本文件 langchain_message_to_schema，只有 task 结果 / 最终回答才走到这
    返回：(accepted_paths, attachments)
        accepted_paths —— 校验通过的"指令原文路径"（沙箱绝对路径），给删指令当白名单
        attachments    —— Attachment{f_path=会话相对路径, media_type}，给前端下载按钮
    """
    # ── 路径形式对照：全程一个文件只换一次形态（标准数据示例）────────────
    # 本篇示例统一用 conversation_id=6f1d1f11-8f2a-4a5e-9d31-1c0d3b7b7a11，
    # 太长，示例里写成 6f1d1f11-…（真实路径里是完整 UUID）。
    #   ① 指令原文路径 = 沙箱绝对路径（Agent 写在正文里，只在后端内部流转）
    #      正文行：[[DATAAGENT_ARTIFACT:/data/6f1d1f11-…/output/gmv.csv]]
    #      变量：directive_path = "/data/6f1d1f11-…/output/gmv.csv"
    #      形状：/ 开头，第 2 段是 conversation_id
    #   ② 会话相对路径 = conversation_relative_path 剪掉 /data/{conversation_id} 前缀
    #      变量：relative_path = "output/gmv.csv"
    #      形状：不带 / 开头
    #   ③ 出后端的形态只有 ②：Attachment.f_path 和下载接口参数都用它
    #      Attachment：{"f_path": "output/gmv.csv", "media_type": "text/csv"}
    #      下载：GET /chat/get?conversation_id=…&f_path=output/gmv.csv
    # 反例："/output/gmv.csv"（半截绝对路径）、"output/gmv.csv"（裸相对路径）都过不了
    # 校验——conversation_relative_path 要求路径必须落在 /data/{conversation_id} 之下。
    # 第 1 步：收集所有指令路径（两层 for：每段文本 → 每条指令）
    # _transform_artifact_directives 返回 (改写后文本, 路径列表)，这里只要 [1] 路径
    # 例：texts=["分析完成\n[[DATAAGENT_ARTIFACT:/data/6f1d1f11-…/output/gmv.csv]]",
    #            "[[DATAAGENT_ARTIFACT:/data/6f1d1f11-…/output/typo.csv]]"]
    #   → 依次产出 "/data/6f1d1f11-…/output/gmv.csv"、"/data/6f1d1f11-…/output/typo.csv"
    candidate_paths = [
        path for text in texts for path in _transform_artifact_directives(text)[1]
    ]
    # 同一条指令在正文里出现多次只问一次：一条回答引用几十个文件时，
    # 去重比什么都省事，而且保持出现顺序（dict 的键顺序）
    unique_paths = list(dict.fromkeys(candidate_paths))
    if not unique_paths:
        return set(), []
    # 第 2 步：整批问一次沙箱
    # 逐个问的话，每个路径都要一趟"Redis 租约 + 容器查询 + 归档探测"（几百毫秒），
    # 43 个产物就是 20 秒以上；合起来问只多一次目录扫描，
    # 内部先把整个工作区扫成一张表，后面每个路径都是内存查表
    try:
        resolved = await files.resolve_artifacts(
            user_id, conversation_id, unique_paths
        )
    except Exception:
        # 一次 IO 失败不该让整条回答投影失败：整批当无效，正文的指令行原样留着
        # logger.exception 会带完整堆栈（warning 不会），排查沙箱回收问题靠它
        logger.exception(
            f"检查最终产物指令文件失败: conversation_id={conversation_id}"
        )
        resolved = dict.fromkeys(unique_paths)
    # 第 3 步：两个容器，两种去重键
    # accepted_paths 用"指令原文"去重 —— 后面删指令时拿它当白名单
    accepted_paths: set[str] = set()
    # attachments 用"沙箱返回的相对路径"去重 —— 同一个文件只出一个下载按钮
    attachments: dict[str, chat_schema.Attachment] = {}
    for directive_path in unique_paths:
        relative_path = resolved.get(directive_path)
        if relative_path is None:
            # None = 业务上的"不合法"（预期内的失败，没有堆栈，记 warning 就够）
            # 例：/data/6f1d1f11-…/output/typo.csv 是模型编的 → 记 warning，不进附件也不进白名单
            #    （白名单里没有它 → 后面删指令时这行留在正文，用户能看到"交付失败"）
            logger.warning(
                "最终产物指令无效或文件不可下载: "
                f"conversation_id={conversation_id}, path={directive_path!r}"
            )
            continue
        # 第 4 步：校验通过，两个容器各记一笔（注意两个路径形式不同！）
        # accepted_paths 存原文绝对路径 "/data/6f1d1f11-…/output/gmv.csv" —— 要跟指令原文比对
        # attachments 存相对路径 "output/gmv.csv" —— 前端拼下载 URL，
        #   绝对路径带 conversation_id，泄露给前端等于泄露沙箱存储布局
        # media_type 按扩展名猜：.csv→"text/csv"；猜不出来是 None（定义允许 str|None）
        accepted_paths.add(directive_path)
        attachments[relative_path] = chat_schema.Attachment(
            f_path=relative_path,
            media_type=mimetypes.guess_type(relative_path)[0],
        )
    # 第 5 步：dict 是为了去重（键唯一），对外要数组（JSON/前端按序渲染）
    # values() 保持插入顺序 = 指令在正文里出现的顺序
    # 例：两处引用同一文件 → dict 1 项 → 返回长度 1；两个不同文件 → 长度 2
    return accepted_paths, list(attachments.values())