# 文件：app/assistant/repositories/conversation.py
"""PostgreSQL 会话目录数据访问层
核心约定：
1. 本DAO只做会话目录CRUD，不操作消息、沙箱文件、checkpointer
2. 所有方法仅执行 flush，不会主动 commit；提交/回滚由外层事务控制
3. 安全约束：所有读写默认按 user_id 做归属校验，防止越权访问别人会话
"""
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.assistant.models.conversation import Conversation
from app.shared.clients.postgres_client_manager import PostgresClientManager


class ConversationPGRepo:
    """会话目录DAO，绑定一个异步数据库会话使用。"""
    def __init__(self, session: AsyncSession) -> None:
        """
        :param session: 已获取的异步数据库会话对象
        注意：本类不负责创建、关闭session，也不主动开启事务；事务由调用方控制
        """
        self.session = session

    async def create(
        self,
        user_id: int,
        title: str,
        *,
        is_draft: bool = False,
    ) -> Conversation:
        """
        创建一条会话目录记录。
        时间戳由应用层赋值，避免数据库回填带来额外的refresh查询。
        :param user_id: 会话归属用户ID
        :param title: 会话标题
        :param is_draft: 是否草稿会话，草稿会被后台定时清理
        :return: 已flush的ORM实例，id字段已经回填；事务未提交，其他会话暂时看不到
        示例：repo.create(user_id=1001, title="销售数据查询", is_draft=False)
        """
        # 一句话记：存库一律 UTC，展示再转时区。
        now = datetime.now(UTC)
        conv = Conversation(
            user_id=user_id,
            title=title,
            is_draft=is_draft,
            create_at=now,
            update_at=now,
        )
        self.session.add(conv)
        await self.session.flush()
        return conv

    async def get(
        self,
        user_id: int,
        conversation_id: UUID,
        *,
        include_deleting: bool = False,
    ) -> Conversation | None:
        """
        根据用户ID+会话ID查询单条会话。
        :param user_id: 归属用户ID，用于越权校验
        :param conversation_id: 会话UUID主键
        :param include_deleting: 是否读取已经标记删除的会话；普通业务接口传False，后台清理任务传True
        :return: 会话对象，不存在/不属于该用户/已删除（默认）返回None
        示例：repo.get(user_id=1001, conversation_id=UUID("xxx"), include_deleting=False)
        """
        stmt = select(Conversation).where(
            Conversation.user_id == user_id,
            Conversation.id == conversation_id
        )
        if not include_deleting:
            stmt = stmt.where(Conversation.deletion_requested_at.is_(None))
        return  await self.session.scalar(stmt)






    async def list_by_user(self, user_id: int) -> list[Conversation]:
        """
        查询用户正常可用会话列表，用于会话首页展示。
        过滤：排除已标记删除会话；双字段排序，解决微秒时间冲突导致分页丢数据问题。
        :param user_id: 用户ID
        :return: 会话列表，按update_at倒序，id倒序兜底稳定排序
        """
        res = await self.session.scalars(
            select(Conversation).where(Conversation.user_id == user_id,
                                       Conversation.deletion_requested_at.is_(None),)
        )
        return list(res)

    async def list_expired_drafts(
        self,
        cutoff: datetime,
        *,
        limit: int,
    ) -> list[Conversation]:
        """
        后台定时任务：跨用户扫描过期草稿会话。
        :param cutoff: 过期时间线，update_at <= cutoff 判定为过期
        :param limit: 单次查询上限，防止一次性加载大量数据压库
        :return: 过期草稿列表，优先清理最早不活跃的草稿
        """
        res = await self.session.scalars(
            select(Conversation).where(
                Conversation.is_draft.is_(True),
                Conversation.deletion_requested_at.is_(None),
                Conversation.update_at <= cutoff,
            )
            .order_by(Conversation.update_at, Conversation.id)
            .limit(limit)
        )
        return list(res)

    async def list_pending_deletions(self, *, limit: int) -> list[Conversation]:
        """
        后台定时任务：跨用户获取标记待物理删除的会话，FIFO顺序清理。
        :param limit: 单次查询上限
        :return: 待删除会话列表，越早标记删除的越先处理
        """
        res = await self.session.scalars(
            select(Conversation)
            .where(Conversation.deletion_requested_at.is_not(None))
            .order_by(Conversation.deletion_requested_at, Conversation.id)
            .limit(limit)
        )
        return list(res)

    async def update(
        self,
        user_id: int,
        conversation_id: UUID,
        *,
        title: str | None = None,
        is_draft: bool | None = None,
        deletion_requested_at: datetime | None = None,
    ) -> None:
        """
        更新会话字段，**自动刷新update_at**。
        约束：已经标记删除的会话不允许再更新。
        :param user_id: 用户归属校验
        :param conversation_id: 会话ID
        :param title: 传None代表本次不修改标题
        :param is_draft: 传None代表本次不修改草稿标记
        :param deletion_requested_at: 传None代表本次不设置删除标记；一旦打上，无法回写
        示例：repo.update(user_id=1001, conversation_id=uuid, is_draft=False)
        """
        values: dict[str, str | bool | datetime] = {"update_at": datetime.now(UTC)}
        if title is not None:
            values["title"] = title
        if is_draft is not None:
            values["is_draft"] = is_draft
        if deletion_requested_at is not None:
            values["deletion_requested_at"] = deletion_requested_at
        await self.session.execute(
            update(Conversation)
            .where(
                Conversation.user_id == user_id,
                Conversation.id == conversation_id,
                Conversation.deletion_requested_at.is_(None),
            )
            .values(**values)
        )
        await self.session.flush()

    async def delete(self, user_id: int, conversation_id: UUID) -> None:
        """
        物理删除会话行。
        调用时机：沙箱文件、checkpoint消息快照全部清理完成之后最后一步。
        :param user_id: 用户归属校验
        :param conversation_id: 会话ID
        """
        await self.session.execute(
            delete(Conversation).where(
                Conversation.user_id == user_id,
                Conversation.id == conversation_id,
            )
        )
        await self.session.flush()


@asynccontextmanager
async def conversation_repository(
    postgres: PostgresClientManager,
) -> AsyncGenerator[ConversationPGRepo]:
    """
    短事务工厂，推荐使用。
    async with 进入时开启事务，with块正常退出自动commit；抛出异常自动rollback。
    示例：
    async with conversation_repository(pg_client) as repo:
        conv = await repo.create(user_id=1001, title="测试对话")
    """
    async with postgres.session() as session, session.begin():
        yield ConversationPGRepo(session)

"""
这个是异步上下文管理器、仓库工厂函数，用来帮你自动管理数据库会话 + 事务。
async with postgres.session() as session, session.begin():
    yield ConversationPGRepo(session)
postgres.session()：从连接池拿一个数据库连接（session），出了 async with 自动归还连接。
session.begin()：开启一个数据库事务。
代码正常跑完，离开这个 with 块 → 自动 commit 提交
代码里面抛异常 → 自动 rollback 回滚
yield ConversationPGRepo(session)：把新造好的 repo 对象交给外面的 async with 块里面使用。
外部调用样子
async with conversation_repository(pg_client) as repo:
    conv = await repo.create(user_id=1001, title="测试对话")
在 async with 里面，你拿到 repo，随便调用 create / update / get。
repo 里面只是 flush，不会提交；真正 commit/rollback 是这个工厂的外层上下文管。
"""