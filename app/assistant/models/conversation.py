# 文件：app/assistant/models/conversation.py
"""会话目录与删除标记关系模型。"""

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import Boolean, DateTime, Index, Integer, String, Uuid, func, text
from sqlalchemy.orm import Mapped, mapped_column

from app.shared.database.base import AssistantBase


class Conversation(AssistantBase):
    """Conversation 是用户聊天会话，可包含多个 Turn 和分析任务。

    此表保存目录信息；消息和执行检查点由 LangGraph 持久化。
    两套存储的分工见本篇 1.1：目录要按用户列表查询，消息要按 thread 顺序追加
    """

    __tablename__ = "conversations"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    user_id: Mapped[int] = mapped_column(Integer, nullable=False)
    title: Mapped[str] = mapped_column(String(64), nullable=False)
    # 草稿：会话是先建后用，用户建完没发消息就走开，草稿由后台按 update_at 清理。
    # server_default 用 text("false") 而不是 Python 的 False：DDL 里要落成 DEFAULT false
    is_draft: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
    )
    # 删除标记：先在目录上打时间戳（逻辑删），真正的物理清理由 03_12 的后台任务做。
    # 这样删会话不必等沙箱目录和 checkpoint 一起删完，请求可以立刻返回
    deletion_requested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    create_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    update_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    """
    __table_args__ 只是声明；
    create_all 只在建新表的时候连带建索引；线上增量索引必须走 alembic 迁移脚本。
    索引1: 
    Index("ix_deletion_requested_ats_user_update", "user_id", "update_at"),
    普通复合索引：用户查自己会话列表，where user_id=? order by update_at desc。

    索引2: 
    Index(
        "ix_conversations_expired_drafts",
        "update_at",
        postgresql_where=text("is_draft AND deletion_requested_at IS NULL"),
    ),
    部分索引：只给「草稿、没有标记删除」的数据建索引。后台定时任务扫过期草稿用，索引体积很小。

    索引3: 
    Index(
        "ix_conversations_pending_deletions",
        "deletion_requested_at",
        postgresql_where=text("deletion_requested_at IS NOT NULL"),
    ),
    部分索引：只给标记了待删除的会话建索引，后台清理任务扫描待删除数据。
    """
    __table_args__ = (
        Index("ix_conversations_user_update", "user_id", "update_at"),
        Index(
            "ix_conversations_expired_drafts",
            "update_at",
            postgresql_where=text("is_draft AND deletion_requested_at IS NULL"),
        ),
        Index(
            "ix_conversations_pending_deletions",
            "deletion_requested_at",
            postgresql_where=text("deletion_requested_at IS NOT NULL"),
        ),
    )