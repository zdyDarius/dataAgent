"""沙箱跨进程所有权协调。"""

from __future__ import annotations

import threading
import time
from collections.abc import Generator
from contextlib import contextmanager, suppress
from typing import Protocol, cast
from uuid import UUID, uuid4

from loguru import logger
from redis import Redis
from redis.backoff import ExponentialBackoff
from redis.exceptions import LockError, RedisError
from redis.retry import Retry

from app.sandbox import constants
from app.sandbox.errors import SandboxDeletedError, SandboxOwnershipError

# 这段 Lua 在 Redis 里一次原子完成三件事：查墓碑、查两个维护门、登记租约
# 为什么必须是原子的：如果先查墓碑再写租约，两次调用之间另一个进程可能刚好删了会话，
# 结果就是往一个已删除的会话里登记了"正在使用"
# 返回值：0 登记成功、1 会话已删除、2 正在维护（调用方退避重试）
_REGISTER_OPERATION_SCRIPT = """
if redis.call("exists", KEYS[1]) == 1 then
    return 1
end
if redis.call("exists", KEYS[2]) == 1 or redis.call("exists", KEYS[3]) == 1 then
    return 2
end
redis.call("zadd", KEYS[4], ARGV[1], ARGV[2])
redis.call("zadd", KEYS[5], ARGV[1], ARGV[2])
return 0
"""


class SandboxOwnership(Protocol):
    """沙箱运行时需要的跨进程协调接口。"""

    def start_runtime(self) -> None:
        """登记当前进程的沙箱运行时租约。"""
        # 被谁调：应用启动时 manager 每进程调一次；RedisSandboxOwnership 是唯一实现
        # 契约：登记当前进程的运行时租约，之后 operation 才被允许登记操作租约
        ...

    @contextmanager
    def release_runtime(self) -> Generator[bool]:
        """释放运行时租约并返回是否已无存活运行时。"""
        # 被谁调：进程退出时 manager 调一次
        # 契约：contextmanager，yield bool=本进程退出后是否已无存活运行时；True 时调用方才 finalize 容器
        ...

    @contextmanager
    def capacity(self) -> Generator[None]:
        """串行化沙箱容量检查与创建。"""
        # 被谁调：runtime_pool 的 get_running/reconcile/cleanup_idle/finalize 都进它
        # 契约：contextmanager，串行化全局容量检查与容器创建（跨进程互斥）
        ...

    @contextmanager
    def user_mutation(self, user_id: int) -> Generator[None]:
        """串行化指定用户的沙箱结构变更。"""
        # 被谁调：get_running 在 capacity 锁内再拿它取/建容器
        # 契约：contextmanager，串行化指定用户的沙箱结构变更
        ...

    def assert_available(
        self,
        user_id: int,
        conversation_id: UUID | None = None,
    ) -> None:
        """确认会话沙箱未被标记删除。"""
        # 被谁调：get_running 等入口在动容器前调
        # 契约：会话沙箱被墓碑标记删除时抛 SandboxDeletedError
        ...

    def mark_conversation_deleted(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> None:
        """记录会话沙箱删除墓碑。"""
        # 被谁调：删除会话沙箱的流程调一次
        # 契约：写删除墓碑，之后 assert_available/_register_operation 都会拦住该会话
        ...

    @contextmanager
    def operation(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> Generator[None]:
        """登记一个支持同线程重入的会话沙箱操作。"""
        # 被谁调：每个会话沙箱操作（上传/下载/执行）的包裹器，每条请求至少一次
        # 契约：contextmanager，登记可同线程重入的操作租约；租约在，容器就不会被判空闲回收
        ...

    @contextmanager
    def conversation_maintenance(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> Generator[None]:
        """等待会话操作结束并独占维护窗口。"""
        # 被谁调：会话级维护（删除沙箱）入口调
        # 契约：contextmanager，等该会话全部操作租约结束并独占会话维护窗口
        ...

    @contextmanager
    def user_maintenance(self, user_id: int) -> Generator[None]:
        """等待用户操作结束并独占维护窗口。"""
        # 被谁调：用户级维护（回收闲置容器）入口调
        # 契约：contextmanager，等该用户全部操作租约结束并独占用户维护窗口
        ...

    def touch(self, user_id: int, activity_at: float) -> None:
        """更新用户沙箱的最后活动时间。"""
        # 被谁调：用户每次成功使用沙箱后由 manager 调
        # 契约：更新最后活动时间——容量满时挑淘汰候选、闲置回收都按它算
        ...

    def last_activity(self, user_id: int) -> float:
        """读取用户沙箱的最后活动时间。"""
        # 被谁调：get_running 排淘汰候选、reconcile 排序、cleanup_idle 算闲置时长
        # 契约：返回最后活动时间戳，无记录返回 0.0
        ...

    def is_user_active(self, user_id: int) -> bool:
        """检查用户是否仍有活跃操作租约。"""
        # 被谁调：get_running 筛淘汰候选、cleanup_idle/finalize 复核时调
        # 契约：用户仍有未过期操作租约时返回 True——这类用户的容器不能停
        ...

    def close(self) -> None:
        """关闭协调器持有的外部资源。"""
        # 被谁调：应用退出时调一次
        # 契约：关闭协调器持有的外部资源（Redis 连接）
        ...


class RedisSandboxOwnership:
    """使用 Redis 协调同一部署中的多个 API 进程。"""

    def __init__(self) -> None:
        """初始化 Redis 键空间与运行时租约。"""
        # 被谁调：应用装配时每进程构造一次（SandboxManager 持有）
        # 参数：无；返回 None
        # 怎么做：建立 Redis 连接（decode_responses=True，键值都是 str）；所有键加部署命名空间前缀
        #        做多副本隔离；threading.local 存每线程的重入深度；_runtime_token 用 uuid4——
        #        不用 pid，容器里 pid 到处是 1，多副本必撞；_operation_leases 是后台续租线程的数据源，
        #        受 _operation_leases_lock 保护，operation 写、_renew_leases 读
        # 例：_prefix="dataagent:sandbox:prod"
        # 5 秒超时 + 3 次重试是续租线程的保命参数：不设超时，一个半死连接能把
        # 续租线程永久堵住；不设重试，一次公网抖动就会让整轮分析在收尾时被判作废
        self._redis = Redis.from_url(
            constants.OWNERSHIP_REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            retry=Retry(ExponentialBackoff(cap=2, base=0.1), 3),
        )
        self._prefix = f"dataagent:sandbox:{constants.DEPLOYMENT_NAMESPACE}"
        self._local = threading.local()
        # 每个 API 进程一个 token：运行时租约和操作租约都靠它区分是谁
        self._runtime_token = uuid4().hex
        self._runtime_stop: threading.Event | None = None
        self._runtime_renewal: threading.Thread | None = None
        self._operation_leases: dict[str, tuple[str, str]] = {}
        # 只有"距上次成功超过一个完整租期"才会往里记：个别轮次失败下一轮就补上了
        self._operation_renewal_failures: set[str] = set()
        # 上一次续租成功的时间戳：判断"是否真的断租"依据它，而不是某一轮失败
        self._last_lease_ok_at = 0.0
        self._operation_leases_lock = threading.Lock()

    def start_runtime(self) -> None:
        """登记当前进程并启动运行时租约续期线程。"""
        # 被谁调：应用启动时 manager 每进程调一次；幂等——_runtime_stop 已存在说明已启动，直接 return
        # 参数：无；返回 None
        # 怎么做（共享状态：Redis zset active:runtimes、本地 _runtime_stop/_runtime_renewal）：
        #   1. _short_lock("runtimes") 内先 _prune_active 清掉死进程留下的过期租约（僵尸自愈），
        #      再 zadd 自己，score=now+OWNERSHIP_LEASE_SECONDS
        #   2. 起 daemon 线程跑 _renew_runtime，每 LEASE/3 秒续一轮
        # 例：LEASE=60 → score=now+60；第 20 秒续期重置回 now+60
        if self._runtime_stop is not None:
            return
        # 先清过期租约再登记自己：进程被 kill 时留下的僵尸租约在这里顺手清掉
        with self._short_lock("runtimes"):
            self._prune_active(self._runtimes_key())
            self._redis.zadd(
                self._runtimes_key(),
                {
                    self._runtime_token: (
                        time.time() + constants.OWNERSHIP_LEASE_SECONDS
                    )
                },
            )
        # 登记成功就算一次续租成功：第一次后台续租失败时不至于立刻被判超期
        self._last_lease_ok_at = time.time()
        self._runtime_stop = threading.Event()
        self._runtime_renewal = threading.Thread(
            target=self._renew_runtime,
            name="sandbox-runtime-renewal",
            daemon=True,
        )
        self._runtime_renewal.start()

    @contextmanager
    def release_runtime(self) -> Generator[bool]:
        """停止续期并释放当前进程的运行时租约。"""
        # 被谁调：应用关闭流程每进程调一次；manager 用 yield 的 bool 决定是否 finalize 容器
        # 参数：无
        # 返回：yield bool——本进程退出后是否已无存活运行时（True 调用方才停容器）
        # 怎么做：先置空并 set _runtime_stop、join 续租线程（≤2s）——先停续期再摘租约，
        #        否则线程会把刚删的又续上；然后 _lock("runtimes") 内 zrem 自己 + _prune_active 数剩余
        # 例：副本 B 还在 → 剩 1 个 → yield False，B 的容器不受影响
        stop = self._runtime_stop
        renewal = self._runtime_renewal
        self._runtime_stop = None
        self._runtime_renewal = None
        if stop is not None:
            stop.set()
        if renewal is not None:
            renewal.join(timeout=2)
        with self._lock("runtimes"):
            self._redis.zrem(self._runtimes_key(), self._runtime_token)
            active_runtimes = self._prune_active(self._runtimes_key())
            yield active_runtimes == 0

    @contextmanager
    def capacity(self) -> Generator[None]:
        """通过分布式锁串行化全局容量操作。"""
        # 被谁调：runtime_pool 的 get_running（两段）、reconcile、cleanup_idle、finalize 都进它
        # 参数：无；返回 yield None
        # 怎么做：_lock("capacity") 一行转发——全局容量互斥就靠这把锁；
        #        锁内做什么见 runtime_pool.get_running（数 running、启动、淘汰）
        # 薄方法：锁名转发
        with self._lock("capacity"):
            yield

    @contextmanager
    def user_mutation(self, user_id: int) -> Generator[None]:
        """通过分布式锁串行化用户沙箱变更。"""
        # 被谁调：get_running 在 capacity 锁内再拿它取/建容器——锁序固定 capacity → user_mutation，反了死锁
        # 参数：user_id——要改哪个用户的沙箱
        # 返回：yield None
        # 怎么做：_lock(f"user:{user_id}:mutation") 转发，按用户隔离互斥
        # 薄方法：锁名转发
        with self._lock(f"user:{user_id}:mutation"):
            yield

    def assert_available(
        self,
        user_id: int,
        conversation_id: UUID | None = None,
    ) -> None:
        """从 Redis 墓碑检查会话是否可用。"""
        # 被谁调：get_running 在 capacity 锁内调（启动前、淘汰后重试前各一次）
        # 参数：
        #   user_id: int
        #   conversation_id: UUID | None —— 传了才查墓碑；只按用户判断时可不传
        # 返回：None；会话已删抛 SandboxDeletedError
        # 怎么做：exists(_deleted_conversation_key(...)) 为真就抛——读墓碑不读容器状态
        # 例：删过的会话再请求启动容器 → SandboxDeletedError("会话沙箱已被删除")
        if conversation_id is not None and self._redis.exists(
            self._deleted_conversation_key(user_id, conversation_id)
        ):
            raise SandboxDeletedError("会话沙箱已被删除")

    def mark_conversation_deleted(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> None:
        """持久化会话删除墓碑。"""
        # 被谁调：删除会话沙箱的流程（用户删会话）调一次
        # 参数：user_id、conversation_id——定位墓碑键
        # 返回：None
        # 怎么做：SET 墓碑键 = "1"，不设 TTL——墓碑必须永久，否则删掉的会话会被重建
        # 数据流：墓碑由 _REGISTER_OPERATION_SCRIPT 的 KEYS[1] 和 assert_available 消费
        # 薄方法：一次 SET
        self._redis.set(
            self._deleted_conversation_key(user_id, conversation_id),
            "1",
        )

    @contextmanager
    def operation(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> Generator[None]:
        """登记并续期一个跨进程会话沙箱操作。"""
        # 被谁调：每个会话沙箱操作（上传/下载/执行脚本）的包裹器，每条请求至少进一次；
        #        同请求嵌套调用（上传里再触发执行）只算一次租约
        # 参数：
        #   user_id: int、conversation_id: UUID —— 定位两个 active zset 和墓碑/维护门
        # 返回：yield None
        # 怎么做（本地状态 threading.local 的 depth、_operation_leases；Redis 两个 active zset）：
        #   1. 同线程重入：threading.local 里已有该 key 就 depth+1 直接 yield，finally 减回，不碰 Redis
        #   2. _runtime_stop is None 直接抛 SandboxOwnershipError——没运行时租约的操作没人续期，
        #      会把维护窗口永远堵住（也拦住崩溃进程的残留）
        #   3. 取 token 和用户/会话两个 active 键，_register_operation 原子登记：
        #      Lua 里查墓碑、查两个维护门，过了才 zadd 两处
        #   4. 先登记 Redis 再在锁内放进 _operation_leases——顺序反了续租线程会凭空造僵尸租约；
        #      然后 depth 置 1
        #   5. yield 回来复查 _operation_renewal_failures：续租失败说明期间租约可能已过期、
        #      别人可能判定"操作结束"，结果不可信，抛 SandboxOwnershipError 让业务作废
        #   6. finally：depth 弹出、租约表弹出、失败集合丢弃，再一个 transaction pipeline 一次
        #      zrem 两个 zset 成员
        # 例：operation(7,cid) 期间 is_user_active(7)=True；嵌套一层后 Redis 里 token 仍只有一个
        key = (user_id, conversation_id)
        depths = getattr(self._local, "operation_depths", None)
        if depths is None:
            depths = {}
            self._local.operation_depths = depths
        # 同线程重入：同一请求里可能嵌套调用（比如上传里再触发执行），
        # 只算一次租约，靠 depth 计数
        if key in depths:
            depths[key] += 1
            try:
                yield
            finally:
                depths[key] -= 1
            return

        # 没有运行时租约就登记操作 = 崩溃的进程残留，直接拒绝，
        # 否则会出现"没人续期的操作锁"把维护窗口永远堵住
        if self._runtime_stop is None:
            raise SandboxOwnershipError("沙箱运行时尚未启动")

        token = uuid4().hex
        user_active_key = self._active_user_key(user_id)
        conversation_active_key = self._active_conversation_key(
            user_id,
            conversation_id,
        )
        self._register_operation(
            user_id,
            conversation_id,
            token,
            user_active_key,
            conversation_active_key,
        )
        with self._operation_leases_lock:
            # 后台续租线程只读取该表；先登记 Redis 再公开本地租约，避免续租不存在的操作。
            self._operation_leases[token] = (
                user_active_key,
                conversation_active_key,
            )
        depths[key] = 1
        try:
            yield
            # 业务跑完还要检查一次续租是否失败：
            # 续租失败意味着期间别人可能已经判定"这个操作结束了"，结果不可信
            with self._operation_leases_lock:
                renewal_failed = token in self._operation_renewal_failures
            if renewal_failed:
                raise SandboxOwnershipError("沙箱操作租约续期失败")
        finally:
            depths.pop(key, None)
            with self._operation_leases_lock:
                self._operation_leases.pop(token, None)
                self._operation_renewal_failures.discard(token)
            pipe = self._redis.pipeline(transaction=True)
            pipe.zrem(user_active_key, token)
            pipe.zrem(conversation_active_key, token)
            pipe.execute()

    def is_user_active(self, user_id: int) -> bool:
        """返回用户是否仍有未过期的操作租约。"""
        # 被谁调：get_running 挑淘汰候选时逐个调；cleanup_idle、finalize 回收前复核
        # 参数：user_id
        # 返回：bool——该用户 active zset 清理过期后仍有成员就是 True
        # 怎么做：_prune_active(_active_user_key(user_id)) > 0，顺手把过期租约清了
        # 薄方法：一行判断
        return self._prune_active(self._active_user_key(user_id)) > 0

    @contextmanager
    def conversation_maintenance(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> Generator[None]:
        """独占会话入口并等待跨进程操作结束。"""
        # 被谁调：会话级维护入口（删除会话沙箱）调
        # 参数：user_id、conversation_id
        # 返回：yield None
        # 怎么做：先拿 gate 分布式锁 lock:conversation:{u}:{c}:gate，锁内 _wait_for_idle 等
        #        该会话 active 集合清空才 yield——gate 锁本身就是维护窗口：operation 的 Lua 登记
        #        脚本查的 KEYS[3] 就是这个键，窗口开着新操作一律登记不进来
        # 例：还有操作没退 → 每 0.1s 轮询，清空或超时（60s）为止
        label = f"conversation:{user_id}:{conversation_id}"
        with self._lock(f"{label}:gate"):
            self._wait_for_idle(
                self._active_conversation_key(user_id, conversation_id),
                label,
            )
            yield

    @contextmanager
    def user_maintenance(self, user_id: int) -> Generator[None]:
        """独占用户入口并等待跨进程操作结束。"""
        # 被谁调：用户级维护入口（回收闲置容器、关停清理）调
        # 参数：user_id
        # 返回：yield None
        # 怎么做：与 conversation_maintenance 同构，粒度换成用户：gate 锁 lock:user:{u}:gate
        #        （Lua 的 KEYS[2]），等 _active_user_key 集合清空
        # 例：cleanup_idle 回收前拿它，保证用户没有在跑的操作
        label = f"user:{user_id}"
        with self._lock(f"{label}:gate"):
            self._wait_for_idle(self._active_user_key(user_id), label)
            yield

    def touch(self, user_id: int, activity_at: float) -> None:
        """将用户最后活动时间写入 Redis。"""
        # 被谁调：用户每次成功使用沙箱后由 manager 调一次
        # 参数：user_id、activity_at——活动时间戳（time.time()）
        # 返回：None
        # 怎么做：SET activity:{user_id} = activity_at；值被 last_activity 读，
        #        是容量淘汰排序和闲置回收的唯一依据
        # 薄方法：一次 SET
        self._redis.set(self._key(f"activity:{user_id}"), activity_at)

    def last_activity(self, user_id: int) -> float:
        """从 Redis 读取用户最后活动时间。"""
        # 被谁调：get_running 排淘汰候选、reconcile 排序、cleanup_idle 算闲置时长
        # 参数：user_id
        # 返回：float 活动时间戳；从没活动过返回 0.0（排候选时排最前，最先被淘汰）
        # 怎么做：GET activity:{user_id}，redis-py decode 后可能是 bytes/str/int/float，统一 float()
        # 薄方法：一次 GET
        value = self._redis.get(self._key(f"activity:{user_id}"))
        if isinstance(value, (bytes, str, int, float)):
            return float(value)
        return 0.0

    def close(self) -> None:
        """关闭 Redis 客户端连接。"""
        # 被谁调：应用退出时调一次
        # 参数：无；返回 None
        # 怎么做：self._redis.close()，释放连接池
        # 薄方法：一行转发
        self._redis.close()

    def _key(self, suffix: str) -> str:
        """构造当前部署隔离的 Redis 键。"""
        # 被谁调：所有 Redis 键构造的底层——_runtimes_key、_active_*、_lock、touch、last_activity 全经它
        # 参数：suffix——键后缀
        # 返回：f"{prefix}:{suffix}"，prefix 含部署命名空间，多套部署共用一个 Redis 也不串
        # 薄方法：字符串拼接
        return f"{self._prefix}:{suffix}"

    @contextmanager
    def _lock(self, suffix: str) -> Generator[None]:
        """获取支持后台续期的 Redis 分布式锁。"""
        # 被谁调：capacity、user_mutation、两个维护 gate、release_runtime——所有跨进程互斥都走它
        # 参数：suffix——锁名后缀，实际键 lock:{suffix}（经 _key 加命名空间）
        # 返回：yield None
        # 怎么做（续期线程与 renewal_failed 是本方法的共享状态）：
        #   1. redis.lock(timeout=60, blocking_timeout=60, thread_local=False)；
        #      thread_local=False 必须：拿锁和放锁未必是同一个线程
        #   2. acquire(blocking=True) 失败抛 SandboxOwnershipError——不能让调用方以为拿到了锁
        #   3. 起 daemon 线程每 timeout/3 秒 extend(LEASE, replace_ttl=True)；
        #      续期失败只置位 renewal_failed 不抛——线程里抛没人接得住
        #   4. yield 回来先查 renewal_failed，置位就抛 SandboxOwnershipError 让这次操作作废
        #      （持锁期间锁可能已被别人拿走，继续跑会破坏互斥）
        #   5. finally：stop.set 停线程 → join(2) → suppress(LockError) release（锁可能已易主）
        # 例：stop 容器卡 40 秒 > 60 秒 TTL？第 20/40 秒各续一次，TTL 始终重置回 60，锁不过期
        lock = self._redis.lock(
            self._key(f"lock:{suffix}"),
            timeout=constants.OWNERSHIP_LOCK_TIMEOUT_SECONDS,
            blocking_timeout=constants.OWNERSHIP_WAIT_TIMEOUT_SECONDS,
            thread_local=False,
        )
        if not lock.acquire(blocking=True):
            raise SandboxOwnershipError(f"等待沙箱跨进程锁超时: {suffix}")
        stop = threading.Event()
        renewal_failed = threading.Event()

        def renew() -> None:
            """定期延长当前分布式锁的有效期。"""
            # 被谁调：_lock 内部起的 daemon 线程主体（每把锁一个），不是类方法
            # 契约：每 timeout/3 秒 extend 一次锁；extend 失败（锁被抢/Redis 不可用）置位 renewal_failed
            #      后退出，把失败留给 _lock 的 yield 后检查处理
            interval = max(1.0, constants.OWNERSHIP_LOCK_TIMEOUT_SECONDS / 3)
            while not stop.wait(interval):
                try:
                    lock.extend(
                        constants.OWNERSHIP_LOCK_TIMEOUT_SECONDS, replace_ttl=True
                    )
                except (LockError, RedisError):
                    renewal_failed.set()
                    return

        renewal = threading.Thread(
            target=renew,
            name="sandbox-lock-renewal",
            daemon=True,
        )
        renewal.start()
        try:
            yield
            if renewal_failed.is_set():
                raise SandboxOwnershipError(f"沙箱跨进程锁续期失败: {suffix}")
        finally:
            stop.set()
            renewal.join(timeout=2)
            with suppress(LockError):
                lock.release()

    @contextmanager
    def _short_lock(self, suffix: str) -> Generator[None]:
        """获取只保护短时 Redis 事务的分布式锁。"""
        # 被谁调：start_runtime 的"清僵尸+登记"——保护短时 Redis 事务，事务本身秒级完成，无需续期
        # 参数：suffix——锁名后缀
        # 返回：yield None
        # 怎么做：与 _lock 相同的 acquire 路径（失败抛同款错误），但不启动续期线程，
        #        finally 直接 suppress(LockError) release
        # 薄方法：_lock 的无续期版
        lock = self._redis.lock(
            self._key(f"lock:{suffix}"),
            timeout=constants.OWNERSHIP_LOCK_TIMEOUT_SECONDS,
            blocking_timeout=constants.OWNERSHIP_WAIT_TIMEOUT_SECONDS,
            thread_local=False,
        )
        if not lock.acquire(blocking=True):
            raise SandboxOwnershipError(f"等待沙箱跨进程锁超时: {suffix}")
        try:
            yield
        finally:
            with suppress(LockError):
                lock.release()

    def _runtimes_key(self) -> str:
        """返回活跃沙箱运行时集合的 Redis 键。"""
        # 被谁调：start_runtime（登记）、release_runtime（摘除+计数）、_renew_leases（续期）
        # 返回：_key("active:runtimes")——zset，member=进程 token，score=租约到期时间戳
        # 薄方法：键拼接
        return self._key("active:runtimes")

    def _renew_leases(self) -> None:
        """续期当前运行时及其全部活跃操作。"""
        # 被谁调：_renew_runtime 每 LEASE/3 秒调一次——运行时租约和全部操作租约由同一线程续，
        #        进程死了两者必然一起过期，不会出现"容器可回收但操作锁还在"的半死状态
        # 参数：无；返回 None
        # 怎么做（读 _operation_leases → 写 Redis → 失败写 _operation_renewal_failures）：
        #   1. 锁内快照 _operation_leases（operation 登记的 token→两个 active 键）
        #   2. 一个 transaction pipeline：zadd 运行时键 + 每个操作的 user/conversation 两个键，
        #      score=now+LEASE；事务保证要么全续上要么全没续
        #   3. execute 成功就刷新 _last_lease_ok_at；失败先只打 warning 等下一轮——
        #      只有距上次成功已超过一个完整租期，才把本轮全部 token 记入
        #      _operation_renewal_failures（operation 的 yield 后检查读到就让业务作废）
        # 例：进程里 3 个进行中操作 → 一轮 pipeline 共 1+3×2=7 个 zadd
        with self._operation_leases_lock:
            operation_leases = tuple(self._operation_leases.items())
            expires_at = time.time() + constants.OWNERSHIP_LEASE_SECONDS
            pipe = self._redis.pipeline(transaction=True)
            pipe.zadd(self._runtimes_key(), {self._runtime_token: expires_at})
            for token, (user_active_key, conversation_active_key) in operation_leases:
                pipe.zadd(user_active_key, {token: expires_at})
                pipe.zadd(conversation_active_key, {token: expires_at})
            try:
                pipe.execute()
            except RedisError:
                # 单轮抖动不算断租：60 秒租期、20 秒续一轮，下一轮补上就没事。
                # 只有距上次成功超过一个完整租期，才说明租约真失效、结果不可信
                if (
                    time.time() - self._last_lease_ok_at
                    > constants.OWNERSHIP_LEASE_SECONDS
                ):
                    self._operation_renewal_failures.update(
                        token for token, _ in operation_leases
                    )
                else:
                    logger.warning(
                        "沙箱租约续期失败，等待下一轮重试: tokens={}",
                        len(operation_leases),
                    )
                return
            self._last_lease_ok_at = time.time()

    def _renew_runtime(self) -> None:
        """循环续期当前进程的运行时租约。"""
        # 被谁调：start_runtime 起的 daemon 线程主体，每进程一个
        # 参数：无；返回 None（线程退出）
        # 怎么做：interval=max(1, LEASE/3)，while not stop.wait(interval) 每interval 调一次
        #        _renew_leases；stop 由 release_runtime 置位
        # 薄方法：定时循环
        stop = self._runtime_stop
        if stop is None:
            return
        interval = max(1.0, constants.OWNERSHIP_LEASE_SECONDS / 3)
        while not stop.wait(interval):
            self._renew_leases()

    def _deleted_conversation_key(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> str:
        """构造会话删除墓碑键。"""
        # 被谁调：assert_available（读墓碑）、mark_conversation_deleted（写墓碑）、
        #        _register_operation（Lua 的 KEYS[1]）
        # 返回：_key(f"deleted:conversation:{user_id}:{conversation_id}")
        # 薄方法：键拼接
        return self._key(f"deleted:conversation:{user_id}:{conversation_id}")

    def _active_user_key(self, user_id: int) -> str:
        """构造用户活跃操作集合键。"""
        # 被谁调：operation（登记/摘除）、_renew_leases（续期）、is_user_active/_wait_for_idle（计数）、
        #        _register_operation（Lua 的 KEYS[4]）
        # 返回：_key(f"active:user:{user_id}")——zset，member=操作 token，score=到期时间戳
        # 薄方法：键拼接
        return self._key(f"active:user:{user_id}")

    def _active_conversation_key(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> str:
        """构造会话活跃操作集合键。"""
        # 被谁调：operation（登记/摘除）、_renew_leases（续期）、conversation_maintenance/_wait_for_idle（计数）、
        #        _register_operation（Lua 的 KEYS[5]）
        # 返回：_key(f"active:conversation:{user_id}:{conversation_id}")
        # 薄方法：键拼接
        return self._key(f"active:conversation:{user_id}:{conversation_id}")

    def _prune_active(self, key: str) -> int:
        """清除过期活动租约并返回剩余数量。"""
        # 被谁调：is_user_active、_wait_for_idle（边查边清）、start_runtime/release_runtime（清僵尸）、
        #        cleanup_idle/finalize 间接经 is_user_active
        # 参数：key——active zset 的键，member=token，score=过期时间戳
        # 返回：int，清掉过期成员后的剩余数量（0=没有存活操作）
        # 怎么做：transaction pipeline 两条：zremrangebyscore(key,"-inf",now) + zcard(key)；
        #        用 score 存过期时间让清理变成一条命令，不用扫 key
        # 例：3 个成员里 2 个已过期 → 返回 1
        now = time.time()
        pipe = self._redis.pipeline(transaction=True)
        # 用 zset 的 score 存过期时间：清理就是 zremrangebyscore，比扫 key 便宜
        pipe.zremrangebyscore(key, "-inf", now)
        pipe.zcard(key)
        _, count = pipe.execute()
        return int(count)

    def _register_operation(
        self,
        user_id: int,
        conversation_id: UUID,
        token: str,
        user_active_key: str,
        conversation_active_key: str,
    ) -> None:
        """原子检查维护和删除状态并登记操作租约。"""
        # 被谁调：只被 operation 调（非重入路径），每次登记一个新操作租约
        # 参数：
        #   user_id、conversation_id —— 定位墓碑/维护门/active 键
        #   token: str —— 本次操作的 uuid4，Redis 里代表这个操作
        #   user_active_key、conversation_active_key —— 登记目标两个 zset
        # 返回：None（status=0）；墓碑命中抛 SandboxDeletedError，维护中退避到超时抛 SandboxOwnershipError
        # 怎么做：把 5 个键和 2 个参数（到期时间戳、token）喂给 _REGISTER_OPERATION_SCRIPT：
        #   返回 0=登记成功（两处 zadd 已原子完成）；1=会话已删；2=维护中——sleep 0.1 重试，
        #   直到 OWNERSHIP_WAIT_TIMEOUT_SECONDS 死线；RedisError 包成 SandboxOwnershipError
        # 例：维护窗口持着 gate → status=2 → 0.1s 后再试，窗口关了才登记成功
        deadline = time.monotonic() + constants.OWNERSHIP_WAIT_TIMEOUT_SECONDS
        keys = (
            self._deleted_conversation_key(user_id, conversation_id),
            self._key(f"lock:user:{user_id}:gate"),
            self._key(f"lock:conversation:{user_id}:{conversation_id}:gate"),
            user_active_key,
            conversation_active_key,
        )
        while True:
            try:
                status = int(
                    cast(
                        str | int,
                        self._redis.eval(
                            _REGISTER_OPERATION_SCRIPT,
                            len(keys),
                            *keys,
                            str(time.time() + constants.OWNERSHIP_LEASE_SECONDS),
                            token,
                        ),
                    )
                )
            except RedisError as exc:
                raise SandboxOwnershipError("登记沙箱操作租约失败") from exc
            if status == 0:
                return
            if status == 1:
                raise SandboxDeletedError("会话沙箱已被删除")
            if status != 2:
                raise SandboxOwnershipError(f"登记沙箱操作返回未知状态: {status}")
            if time.monotonic() >= deadline:
                raise SandboxOwnershipError("等待沙箱维护结束超时")
            time.sleep(0.1)

    def _wait_for_idle(self, key: str, label: str) -> None:
        """等待指定活动租约集合清空。"""
        # 被谁调：conversation_maintenance、user_maintenance 在拿到 gate 锁之后调
        # 参数：key——要盯的 active zset；label——超时报错里带上（方便定位是哪个窗口）
        # 返回：None；超时抛 SandboxOwnershipError
        # 怎么做：循环 _prune_active(key)，非 0 就 sleep 0.1 再试，超 OWNERSHIP_WAIT_TIMEOUT_SECONDS
        #        抛错——先清过期再计数，避免把死租约当成活跃操作白等
        # 例：等操作租约清空后维护窗口才真正打开
        deadline = time.monotonic() + constants.OWNERSHIP_WAIT_TIMEOUT_SECONDS
        while self._prune_active(key):
            if time.monotonic() >= deadline:
                raise SandboxOwnershipError(f"等待沙箱操作结束超时: {label}")
            # 必须睡：每次 _prune_active 都是一轮 Redis 往返，不睡就是 60 秒忙循环，
            # 把连接和 CPU 全耗在"再看一眼"上；0.1s 的粒度对租约清理够用
            time.sleep(0.1)
