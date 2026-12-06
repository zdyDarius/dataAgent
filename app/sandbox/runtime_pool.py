"""Docker Container 运行容量与生命周期。"""

import asyncio
import time
from collections.abc import Callable
from contextlib import suppress
from threading import Event

from docker.errors import NotFound
from docker.models.containers import Container
from loguru import logger

from app.sandbox import constants
from app.sandbox.errors import SandboxCapacityUnavailableError
from app.sandbox.ownership import SandboxOwnership


class DockerRuntimePool:
    """用 Docker 实际运行状态管理启动容量和空闲回收。"""

    def __init__(
        self,
        ownership: SandboxOwnership,
        *,
        get_or_create_container: Callable[[int], Container],
        get_existing_container: Callable[[int], Container | None],
        running_containers: Callable[[], list[tuple[int, Container]]],
    ) -> None:
        """绑定 Container 存储操作和跨进程协调器。"""
        # 被谁调：应用装配时构造一次（SandboxManager 持有），并把容器存储的三个操作注入进来
        # 参数：
        #   ownership: SandboxOwnership —— 跨进程协调器，锁/租约/活动时间全问它
        #   get_or_create_container: Callable[[int], Container] —— 按 user_id 取已有或建新容器
        #   get_existing_container: Callable[[int], Container | None] —— 只查不建
        #   running_containers: Callable[[], list[tuple[int, Container]]] —— 数当前运行中的容器
        # 返回：无
        # 怎么做：只做依赖注入，本类无自己的状态；容量上限、闲置阈值都从 constants 读
        # 薄方法：四个赋值
        self._ownership = ownership
        self._get_or_create_container = get_or_create_container
        self._get_existing_container = get_existing_container
        self._running_containers = running_containers

    def get_running(
        self,
        user_id: int,
        cancel_event: Event | None = None,
    ) -> Container:
        """启动用户 Container；满载时回收一个没有操作租约的闲置实例。"""
        # 被谁调：每条需要沙箱容器的请求（执行脚本、上传前准备等）都调一次，是本文件的入口
        # 参数：
        #   user_id: int —— 要容器的主人
        #   cancel_event: Event | None —— 请求被取消的事件；已置位就直接取消，不做任何事
        # 返回：Container，处于 running 状态；容量实在腾不出来抛 SandboxCapacityUnavailableError
        # 怎么做（三段式，锁的顺序是本方法的命门）：
        #   1. cancel_event 已置位抛 asyncio.CancelledError
        #   2. 第一段（热路径）：capacity 锁内 assert_available 查墓碑，再 user_mutation 里
        #      get_or_create_container——锁序固定 capacity → user_mutation，反了死锁；
        #      容器已 running 直接返回（绝大多数请求到此结束，不碰 Docker）
        #   3. 没满就 start + reload（不 reload，status 还停在 exited）返回
        #   4. 满了在 capacity 锁内按 last_activity 升序排候选、排除自己——只排序不停容器，
        #      真正动手放到锁外，避免占着全局锁等 stop
        #   5. 第二段：逐个候选先 is_user_active 粗筛，再 user_maintenance + capacity 双锁复查
        #      （状态和租约都会变），确认还闲置才 stop 最久没活动的；for-else 一个没停成 → 容量不足
        #   6. 第三段：重新 capacity 锁内 assert_available + user_mutation 取/建容器，
        #      启动前再数一次运行数（出了锁状态随时会变），没满才 start
        # 数据流：读 ownership.last_activity/is_user_active 挑淘汰者；写：stop 别人的容器、start 自己的
        # 例：8 个都在跑，user 23 进来 → 停掉 8 分钟没动且无租约的 user 12，再启动 user 23
        if cancel_event is not None and cancel_event.is_set():
            raise asyncio.CancelledError
        with self._ownership.capacity():
            # 先在全局容量锁里拿到"这个用户"的变更锁，再落容器：
            # 两个锁的顺序固定（capacity → user_mutation），反了会死锁
            self._ownership.assert_available(user_id)
            with self._ownership.user_mutation(user_id):
                container = self._get_or_create_container(user_id)
            if container.status == "running":
                return container

            running = self._running_containers()
            if len(running) < constants.MAX_RUNNING_CONTAINERS:
                container.start()
                container.reload()
                logger.info(f"启动 Docker 沙箱: user_id={user_id}")
                return container
            # 满了：按最后活动时间升序挑一个别人的容器来停（真正的 LRU）
            # 此时还持有 capacity 锁，只是算候选，不动手
            candidates = [
                idle_user_id
                for idle_user_id, _ in sorted(
                    running,
                    key=lambda item: self._ownership.last_activity(item[0]),
                )
                if idle_user_id != user_id
            ]

        for idle_user_id in candidates:
            if self._ownership.is_user_active(idle_user_id):
                continue
            # 先等待用户操作结束，再获取容量锁，避免阻塞其他操作的容器启动。
            # 顺序反了（先 capacity 再等用户空闲）会让一个慢用户把全局容量锁占死
            with (
                self._ownership.user_maintenance(idle_user_id),
                self._ownership.capacity(),
            ):
                current = self._get_existing_container(idle_user_id)
                if (
                    current is None
                    or current.status != "running"
                    or self._ownership.is_user_active(idle_user_id)
                ):
                    continue
                running = self._running_containers()
                if len(running) < constants.MAX_RUNNING_CONTAINERS:
                    break
                current.stop(timeout=10)
                logger.info(f"因容量限制停止空闲 Docker 沙箱: user_id={idle_user_id}")
                break
        else:
            raise SandboxCapacityUnavailableError("Docker 沙箱运行容量已满")

        with self._ownership.capacity():
            self._ownership.assert_available(user_id)
            with self._ownership.user_mutation(user_id):
                container = self._get_or_create_container(user_id)
            if container.status != "running":
                if len(self._running_containers()) >= constants.MAX_RUNNING_CONTAINERS:
                    raise SandboxCapacityUnavailableError("Docker 沙箱运行容量已满")
                container.start()
                container.reload()
                logger.info(f"启动 Docker 沙箱: user_id={user_id}")
            return container

    def reconcile(self) -> None:
        """为已运行 Container 初始化活动记录并收敛既有容量。"""
        # 被谁调：应用启动（第一个运行时起来）时调一次，把存量容器纳入管理
        # 参数：无；返回 None
        # 怎么做（先补账，再收敛）：
        #   1. _running_containers 列出存量运行容器；last_activity<=0 的（Redis 里没记录）
        #      touch(now)——不补的话这些容器会被当成"最久没活动"优先淘汰
        #   2. 按 last_activity 降序排，最新的排前面；超出 MAX_RUNNING_CONTAINERS 的尾部，
        #      逐个 user_maintenance + capacity 双锁内复查还 running 才 stop
        # 数据流：读 running_containers/last_activity；写 touch（补记录）、stop（收敛容量）
        # 例：存量 10 个、上限 8 → 活动时间最旧的 2 个被停
        running = self._running_containers()
        for user_id, _ in running:
            if self._ownership.last_activity(user_id) <= 0:
                self._ownership.touch(user_id, time.time())
        running.sort(
            key=lambda item: self._ownership.last_activity(item[0]), reverse=True
        )
        for user_id, _ in running[constants.MAX_RUNNING_CONTAINERS :]:
            with self._ownership.user_maintenance(user_id), self._ownership.capacity():
                current = self._get_existing_container(user_id)
                if current is not None and current.status == "running":
                    current.stop(timeout=10)
                    logger.info(f"启动时停止超出上限的 Docker 沙箱: user_id={user_id}")

    def cleanup_idle(self, user_id: int) -> None:
        """在用户操作结束后回收闲置 Container，始终保留 Volume。"""
        # 被谁调：用户请求结束/后台巡检时调，判断要不要回收该用户的容器
        # 参数：user_id——要检查的用户
        # 返回：None；容器不存在或还没闲置到期就什么都不做
        # 怎么做（两档回收，数据卷两档都不动）：
        #   0. is_user_active 先过一遍：用户还有操作租约就直接返回，不进维护门
        #   1. user_maintenance + capacity 双锁内 get_existing_container，取不到直接返回
        #   2. idle_seconds = max(0.0, now - last_activity)——时钟回拨可能算出负数，钳到 0
        #   3. 小于 IDLE_STOP_SECONDS（600）什么都不做
        #   4. 大于等于 IDLE_REMOVE_SECONDS（3600）remove(force=True)——删容器丢容器内临时文件，
        #      所以门槛设得长得多；持久卷保留，用户的 CSV 和脚本都在卷里
        #   5. 中间档只在 running 时 stop(timeout=10)——停了容器但保留现场，冷启动快
        # 数据流：读 ownership.last_activity 定闲置档位；写：remove 或 stop
        # 例：空闲 11 分钟 → stop(10)；空闲 61 分钟 → remove(force=True)
        # ── ① 有活跃操作就直接放过这一轮 → 不能进维护门：
        #    门一开，Lua 登记脚本对同用户所有 operation() 返回 2（维护中），
        #    前台请求只能 0.1s 重试到 60s 死线——打开会话卡 30s 就是这么来的；
        #    长任务（回合里跑几分钟的脚本）会让 active 集合一直非空，
        #    进门的唯一结果就是空等 60s 再报"等待沙箱操作结束超时"
        if self._ownership.is_user_active(user_id):
            return
        with self._ownership.user_maintenance(user_id), self._ownership.capacity():
            container = self._get_existing_container(user_id)
            if container is None:
                return
            idle_seconds = max(
                0.0, time.time() - self._ownership.last_activity(user_id)
            )
            if idle_seconds < constants.IDLE_STOP_SECONDS:
                return
            # 两档回收：超过 IDLE_REMOVE 直接删容器（数据卷保留），
            # 否则只 stop。删容器会丢容器内的临时文件，所以门槛设得更长
            if idle_seconds >= constants.IDLE_REMOVE_SECONDS:
                container.remove(force=True)
                logger.info(
                    f"删除空闲 Docker 沙箱并保留持久化数据卷: user_id={user_id}"
                )
                return
            if container.status == "running":
                container.stop(timeout=10)
                logger.info(f"停止空闲 Docker 沙箱: user_id={user_id}")

    def finalize(self, containers: list[Container]) -> None:
        """在最后一个应用运行时按配置停止 Container。"""
        # 被谁调：应用退出、release_runtime 判定本进程是最后一个运行时后，由 manager 调一次
        # 参数：containers——从 Docker 按标签查出来的全部沙箱容器列表
        # 返回：None
        # 怎么做：逐容器从 labels 读 dataagent.sandbox.user_id（关停时只认标签：进程内存里
        #        可能已经没有这个用户的记录了），解析不出就跳过；然后 suppress(NotFound) +
        #        user_maintenance + capacity 三重保护内，按 STOP_CONTAINERS_ON_SHUTDOWN 配置
        #        且容器确实 running 才 stop(timeout=10)
        # 数据流：读容器标签/配置开关；写：stop；NotFound 说明容器已被删，吞掉继续
        # 例：配置关掉停机不 stop → 全部容器原样留给其他副本
        for container in containers:
            # 关停时只认容器标签：进程内存里可能已经没有这个用户的记录了
            raw_user_id = container.labels.get("dataagent.sandbox.user_id")
            try:
                user_id = int(raw_user_id)
            except (TypeError, ValueError):
                continue
            with (
                suppress(NotFound),
                self._ownership.user_maintenance(user_id),
                self._ownership.capacity(),
            ):
                current = self._get_existing_container(user_id)
                if (
                    current is not None
                    and constants.STOP_CONTAINERS_ON_SHUTDOWN
                    and current.status == "running"
                ):
                    current.stop(timeout=10)
