# 文件：app/metadata/runtime.py
"""元数据脚本的资源生命周期与互斥执行。"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager

from elasticsearch import AsyncElasticsearch
from loguru import logger
from redis.asyncio import Redis
from redis.asyncio.lock import Lock
from redis.exceptions import RedisError

from app.metadata.providers import build_meta_index_service
from app.metadata.repositories.postgres import MetaPGRepo
from app.metadata.repositories.source_doris import SourceDorisRepo
from app.metadata.services.index import MetaIndexService
from app.shared.clients.doris_client_manager import DorisClientManager
from app.shared.clients.elasticsearch_client import create_elasticsearch_client
from app.shared.clients.embedding_client_manager import EmbeddingClient
from app.shared.clients.postgres_client_manager import PostgresClientManager
from app.shared.config.app_config import cfg
from app.shared.database.base import MetaBase

# 锁 60 秒过期、20 秒续一次：进程被 kill 时最多 60 秒后别人就能拿到锁，不用手工清
_LOCK_TIMEOUT_SECONDS = 60
_LOCK_RENEW_SECONDS = 20


@asynccontextmanager
async def metadata_import_service() -> AsyncGenerator[MetaIndexService]:
    """通过 Redis 租约串行执行全量和增量导入。"""
    # 被谁调：scripts/import_metadata.py 的 run——进 with 块即开始抢锁建资源；
    #         每次脚本运行一次。它产出的 MetaIndexService 由 run 拿去调
    #         import_full / import_incremental_values
    # 参数/返回：无入参；asynccontextmanager——进入时 yield MetaIndexService
    #         （包好 PG 会话、Doris 连接、ES 三个仓储和嵌入客户端），退出时清锁关连接
    # 怎么做：
    # 1. 连 Redis（5 秒超时，连不上直接失败，不重试）
    # 2. 拼锁名并构造 Lock：60 秒 TTL、非阻塞
    # 3. acquire 失败 → RuntimeError，调用方拿到非零退出码
    # 4. TaskGroup 起续租任务（_renew_import_lock），嵌套 AsyncExitStack 建四个客户端
    # 5. init_tables 后 yield service，退出时逆序关连接
    # 6. 最外层 finally 释放锁，RedisError 只记日志
    # 数据流：本函数只装配——PG 会话和 Doris 连接在栈上开好后分别包进 MetaPGRepo、
    # SourceDorisRepo，连同 es、embedding 一起交 providers.build_meta_index_service
    # 拼成服务；锁的 TTL 由 _renew_import_lock 后台续
    # 例：锁名 "metadata-import:127.0.0.1:5432/data_agent"
    #     第二个进程同时启动 → RuntimeError("已有元数据导入脚本正在运行")
    async with Redis.from_url(
        cfg.metadata.redis_url.get_secret_value(),
        socket_connect_timeout=5,
        socket_timeout=5,
    ) as redis:
        # 锁名带上 PG 地址和库名：同一套 Redis 上跑多套环境时互不干扰
        lock = redis.lock(
            f"metadata-import:{cfg.meta_postgresql.host}:"
            f"{cfg.meta_postgresql.port}:{cfg.meta_postgresql.database}",
            timeout=_LOCK_TIMEOUT_SECONDS,
            blocking=False,
            thread_local=False,
        )
        # blocking=False：拿不到锁立刻失败，不排队。导入是人工触发的，等下去没有意义
        if not await lock.acquire():
            raise RuntimeError("已有元数据导入脚本正在运行")
        try:
            # TaskGroup 管两个任务：导入本身 + 后台续租。任一个抛错，另一个被取消
            async with asyncio.TaskGroup() as group:
                renewal = group.create_task(_renew_import_lock(lock))
                try:
                    async with AsyncExitStack() as stack:
                        postgres = PostgresClientManager(cfg.meta_postgresql, MetaBase)
                        stack.push_async_callback(postgres.close)
                        doris = DorisClientManager(cfg.doris)
                        stack.push_async_callback(doris.close)
                        # es = AsyncElasticsearch(
                        #     hosts=[
                        #         f"http://{cfg.elasticsearch.host}:{cfg.elasticsearch.port}"
                        #     ]
                        # )
                        es = create_elasticsearch_client(cfg.elasticsearch)
                        stack.push_async_callback(es.close)
                        embedding = EmbeddingClient(cfg.embedding)
                        stack.push_async_callback(embedding.close)
                        # 脚本自己建表：全新环境不用先起 Web 进程
                        await postgres.init_tables()
                        # 会话与 Doris 连接都进栈：yield 之后由 stack 逆序释放
                        session = await stack.enter_async_context(postgres.session())
                        connection = await stack.enter_async_context(
                            doris.engine.connect()
                        )
                        service = build_meta_index_service(
                            MetaPGRepo(session),
                            SourceDorisRepo(connection),
                            es,
                            embedding,
                        )
                        yield service
                finally:
                    # 先取消续租，再让 stack 关连接
                    renewal.cancel()
        finally:
            try:
                # redis-py 按持有者 token 释放，租约过期后不会删除其他任务的锁。
                await lock.release()
            except RedisError:
                logger.exception("元数据导入锁释放失败，剩余租约将自动过期")


async def _renew_import_lock(lock: Lock) -> None:
    """定期续租；续租失败由 TaskGroup 取消正在执行的导入。"""
    # 被谁调：metadata_import_service 用 asyncio.TaskGroup.create_task 起它做后台任务，
    #         一次导入一个；导入结束/出错时由 finally 里的 renewal.cancel() 终止
    # 参数：
    #   lock: Lock —— metadata_import_service 抢到的那把 redis 锁，续的就是它
    # 返回：无（永不正常返回：死循环，直到被取消或续租抛错）
    # 怎么做：
    # 1. 死循环，每 20 秒醒一次
    # 2. lock.extend(60, replace_ttl=True) 把 TTL 重置为 60 秒
    # 3. 续租抛错（Redis 断连）→ 异常冒到 TaskGroup → 导入被取消
    # 例：导入跑 80 秒，第 20/40/60/80 秒各续一次；进程被 kill 则停止续租，60 秒后锁自动过期
    # 死循环 + sleep：TaskGroup 取消任务时 CancelledError 从 sleep 处抛出，直接结束
    while True:
        await asyncio.sleep(_LOCK_RENEW_SECONDS)
        # replace_ttl=True：重置过期时间而不是叠加
        await lock.extend(_LOCK_TIMEOUT_SECONDS, replace_ttl=True)