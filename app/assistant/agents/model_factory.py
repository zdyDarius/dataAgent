# 文件：app/assistant/agents/model_factory.py
"""Chat Completions 模型构建，适配 DeepSeek 推理模型思考字段回传逻辑。"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

from langchain_core.language_models import BaseChatModel, LanguageModelInput
from langchain_core.messages import AIMessage
from langchain_deepseek import ChatDeepSeek
from langchain_openai import ChatOpenAI

from app.shared.config import app_config

_REQUEST_TIMEOUT_SECONDS = 30


class DataAgentDeepSeek(ChatDeepSeek):
    """继承ChatDeepSeek，定制请求报文。
    作用：DeepSeek推理模型在多轮工具调用场景，接口协议要求把上一轮的
    reasoning_content 一起传给模型；
    LangChain原生的ChatDeepSeek组装请求时，不会自动携带这个思考字段，
    所以子类重写组装请求体的逻辑补齐。

    数据示例：
    内存里LangChain AIMessage对象（思考存在additional_kwargs里）：
    AIMessage(
        content="",
        tool_calls=[{"id":"call-001","name":"query_sql",
                     "args":{"sql":"select * from order"}}],
        additional_kwargs={"reasoning_content":"先筛选有效订单，再统计复购数据"}
    )
    父类原生生成的报文（缺少思考字段）：
    {
      "role": "assistant",
      "content": "",
      "tool_calls": [...]
    }
    经过代码补齐之后，发给DeepSeek接口的最终报文：
    {
      "role": "assistant",
      "content": "",
      "tool_calls": [...],
      "reasoning_content": "先筛选有效订单，再统计复购数据"
    }
    注意：只是修改对外发送的JSON报文，AIMessage本身对象不会被修改。
    """

    def _get_request_payload(
        self,
        input_: LanguageModelInput,
        *,
        stop: list[str] | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """组装发给大模型的Chat Completions请求体。
        调用时机：基类每次发起模型请求自动调用，Planner、子Agent
        每轮调用模型都会执行一次。
        执行步骤：
        1. 将输入统一转换为标准消息对象列表
        2. 调用父类原有逻辑，生成基础请求payload
        3. 顺序配对消息对象和报文条目，找到AIMessage，取出
           additional_kwargs中的思考，补入对应报文字段
        4. 返回补齐字段后的payload
        """
        # input_：本次向模型发起请求的完整上下文，包含历史对话 +
        # 本轮新增的入参消息（比如ToolMessage）
        # 转为标准LangChain消息对象列表；模型上一轮返回的思考内容，
        # 存放在AIMessage的 additional_kwargs 里面
        # 示例：[HumanMessage, AIMessage(上一轮模型输出，思考存在
        # additional_kwargs), ToolMessage(本轮新增)]
        messages = self._convert_input(input_).to_messages()

        # 调用父类ChatDeepSeek原生逻辑，把消息对象转换成接口需要的JSON报文
        # 重点：父类只会处理标准字段 role / content / tool_calls，
        # 不会把 additional_kwargs 里的 reasoning_content 带到报文中
        payload = super()._get_request_payload(messages, stop=stop, **kwargs)

        # zip按顺序一一配对：LangChain消息对象 <=> payload["messages"] 里面的json条目
        # strict=True：两边消息数量必须完全一致；数量不一致直接抛异常，
        # 防止思考内容错位串到别的消息上
        # 不是加到messages数组末尾！哪一条是AIMessage，就修改它对应的
        # 那一条assistant报文内部字段
        # 配对示例：HumanMessage ↔ user条目，AIMessage ↔ assistant条目，
        # ToolMessage ↔ tool条目
        for message, item in zip(messages, payload["messages"], strict=True):
            # 只处理历史中模型输出的AIMessage
            if isinstance(message, AIMessage):
                # 从AIMessage的additional_kwargs取出思考内容，写入对应的assistant报文
                # AIMessage内存对象本身不会改动，仅仅修改要发送出去的json报文
                # 如果没有reasoning_content，填充空字符串，避免接口报错
                item["reasoning_content"] = message.additional_kwargs.get(
                    "reasoning_content", ""
                )
        return payload


@asynccontextmanager
async def create_configured_model(model_name: str) -> AsyncGenerator[BaseChatModel]:
    """构造配置好的LLM实例，由LangChain内部自动管理httpx客户端。
    调用方：manager.init（进程内全局初始化）、
    title.generate_and_update（生成会话标题临时使用）
    入参：model_name，配置名称，读取app_config里对应的模型配置
    使用方式：async with create_configured_model(...) as llm:
    执行步骤：
    1. 根据model_name读取配置，不存在直接抛出异常，早报错
    2. 组装模型初始化参数：基础参数、密钥、地址、开关配置
       - max_retries=0：关闭SDK内置重试，重试交给上层Run统一管控
       - streaming=True：开启流式输出，支持思考、内容增量推送
    3. 判断服务商：deepseek使用上面自定义子类DataAgentDeepSeek；其他使用原生ChatOpenAI
    4. 实例化模型，yield出去给调用方使用
    5. 退出with上下文时资源自动回收
    """
    try:
        model_cfg = app_config.cfg.lm_config.models[model_name]
    except KeyError as exc:
        raise ValueError(f"未知的语言模型配置: {model_name}") from exc

    # 组装模型初始化参数
    model_kwargs = {
        **model_cfg.params,
        "model": model_cfg.model,
        "base_url": model_cfg.base_url,
        "api_key": model_cfg.api_key.get_secret_value(),
        "profile": model_cfg.profile.model_dump(),
        "max_retries": 0,  # SDK不重试，重试逻辑交给上层
        "streaming": True,  # 开启流式输出
    }

    # 区分模型实现类：仅deepseek需要补齐reasoning_content字段
    model_class = (
        DataAgentDeepSeek if model_cfg.model_provider == "deepseek" else ChatOpenAI
    )

    # use_responses_api=False：使用传统 /v1/chat/completions 聊天接口
    # 不启用OpenAI新版Responses API，DeepSeek兼容旧版协议，新版协议格式不匹配
    llm = model_class(
        **model_kwargs,
        timeout=_REQUEST_TIMEOUT_SECONDS,
        use_responses_api=False,
    )
    yield llm