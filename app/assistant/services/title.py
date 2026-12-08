# 文件：app/assistant/services/title.py
"""会话标题生成与更新。"""

# =====================================================================
# 课堂骨架。配套完整实现：../app_assistant/services/title.py（80 行，
# 每个方法都有步骤注释和数据示例，课前预习、课后 diff 都看它）。
#
# 用法：
#   【主动实现】的方法：课上跟着步骤提示补实现，写完和完整实现对照。
#   【直接解读】的方法：代码就在下面，带步骤注释，读懂即可，不用写。
#
# 为什么有的写、有的不写：
#   要写的 = 藏着设计决策的方法——谁占资源、失败怎么报、并发怎么限、
#            身份从哪来。这些决策写错，整个模块的行为就错。
#   给全的 = 纯搬运——逐字段拷贝、参数转发、一行装配，逐行写没有
#            教学价值，读懂注释就够了。
# =====================================================================

from uuid import UUID

from langchain_core.messages import HumanMessage, SystemMessage

from app.assistant.agents.model_factory import create_configured_model
from app.assistant.agents.resources import TITLE_PROMPT
from app.assistant.repositories.conversation import ConversationPGRepo
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg

_MAX_MODEL_INPUT_LENGTH = 4_000


class ConversationTitleService:
    """生成并保存会话标题。

    在后台任务里跑（03_12 触发）：首条消息返回后立刻生成标题会拖慢首字延迟，
    而标题只影响列表页，晚一两秒无所谓
    """

    def __init__(self, postgres: PostgresClientManager) -> None:
        self._postgres = postgres

    async def generate_and_update(
        self, user_id: int, conversation_id: UUID, user_text: str
    ) -> None:
        """【直接解读】调用模型生成标题，输出非空时更新会话。"""
        # 被谁调：ConversationTasks.generate_title 提交的后台任务调用——
        #         每个带首条消息的新会话一次（见 03_12）
        # 参数：
        #   user_id: int —— 用户 ID；conversation_id: UUID —— 会话 ID，
        #   均来自创建会话请求
        #   user_text: str —— 用户首条消息原文，来自请求体 initial_message
        # 返回：None —— 副作用是 conversations 表的 title 字段被更新；
        #   标题为空时静默放弃（保留占位标题"新对话"）
        # 怎么做（生成 → 清洗 → 落库）：
        #   1. create_configured_model(cfg.lm_config.use) 临时开一个模型客户端，
        #      ainvoke 发 SystemMessage(TITLE_PROMPT) + HumanMessage(首条消息截
        #      4000 字)；with 退出客户端即关
        #   2. response.text 两步清洗：split() 折掉换行与连续空白、join 回单空格，
        #      再截 64 字（conversations.title 是 String(64)，超了写库报错）
        #   3. 非空才写库：postgres.session() 开会话 → ConversationPGRepo.update
        #      → 显式 commit（不走 conversation_repository 工厂，少一层事务嵌套）
        #   数据流：user_text → 模型 → title 字符串 → ConversationPGRepo.update → 库
        # 例：user_text="帮我查上周销量" → 标题可能更新为"查询上周销量"
        async with create_configured_model(cfg.lm_config.use) as model:
            response = await model.ainvoke(
                [
                    SystemMessage(content=TITLE_PROMPT),
                    HumanMessage(content=user_text[:_MAX_MODEL_INPUT_LENGTH]),
                ]
            )
        # 两步清洗：split() 折掉换行与连续空白，join 回单个空格；
        # 截到 64 是因为 conversations.title 就是 String(64)，超了会写库报错
        title = " ".join(response.text.split())[:64]
        if not title:
            return

        # 这里显式 commit，而不是走 conversation_repository：
        # 那个工厂用 session.begin() 包事务，而标题更新不需要额外的事务语义，
        # 手动 commit 少一层嵌套
        async with self._postgres.session() as session:
            await ConversationPGRepo(session).update(
                user_id,
                conversation_id,
                title=title,
            )
            await session.commit()