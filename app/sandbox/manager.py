"""Docker 沙箱资源与工作区管理。"""

import asyncio
import hashlib
import json
import time
from collections.abc import Sequence
from contextlib import AsyncExitStack
from typing import Any, BinaryIO
from uuid import UUID

from docker.errors import APIError, ImageNotFound, NotFound
from docker.models.containers import Container
from docker.models.volumes import Volume
from loguru import logger

import docker
from app.sandbox import constants
from app.sandbox.archive import SandboxArchiveStore
from app.sandbox.backend import DockerSandboxBackend
from app.sandbox.errors import SandboxPathError
from app.sandbox.ownership import RedisSandboxOwnership, SandboxOwnership
from app.sandbox.paths import (
    SANDBOX_DATA_ROOT,
    conversation_relative_path,
    conversation_workspace_path,
    normalize_attachment_path,
)
from app.sandbox.runtime_pool import DockerRuntimePool
from app.shared.config.app_config import cfg

# 四个标签决定“这个容器/卷是不是本部署的”：部署命名空间、归属用户、卷配额、容器规格摘要。
# 所有列举和过滤都靠它们，不靠名字前缀匹配
_DEPLOYMENT_LABEL = "dataagent.sandbox.deployment"
_USER_LABEL = "dataagent.sandbox.user_id"
_QUOTA_BYTES_LABEL = "dataagent.sandbox.quota_bytes"
_CONTAINER_SPEC_LABEL = "dataagent.sandbox.spec"
# 只读恢复的容器缓存时长：一次打开会话会在几秒内为几十个产物反复要容器，
# 每次现查是两次 Docker API 往返；3 秒覆盖一轮投影，又不会把已回收的容器记太久
_STORAGE_CONTAINER_CACHE_TTL_SECONDS = 3.0


class DockerSandboxManager:
    """管理每个用户唯一的本地 Docker 沙箱。

    对上层只暴露四个动作：拿后端（get_backend）、写产物（write_artifact）、
    下载文件（download_file）、删会话（delete_conversation）。
    内部把容器池、会话后端、tar 归档三块串起来，并管住两件容易错的事：
    容器规格变了要重建、进程退出时要不要停容器。
    """

    def __init__(
        self,
        *,
        ownership: SandboxOwnership | None = None,
    ) -> None:
        """初始化 Docker 沙箱管理器。"""
        # 被谁调：app/runtime.py 组装 WebResources 时 DockerSandboxManager()，
        #           进程启动一次；测试里直接构造（可注入内存版 ownership）
        # 参数：
        #   ownership: SandboxOwnership | None —— 跨进程租约协调器；不传就新建 RedisSandboxOwnership()
        # 返回：None
        # 怎么做：
        #   1. _client / _container_spec 先留空，等 init 在工作线程里填
        #   3. _init_lock：只保护「建客户端 + 登记运行时」这一段，且只在事件循环线程里用
        #   2. _archive = SandboxArchiveStore(MAX_FILE_BYTES)：所有归档读写都经它
        #   4. 构造 DockerRuntimePool，把三个容器操作回调交出去（容器命名/标签只有本类知道）
        #   5. 清理状态清零：_cleanup_consecutive_failures、_cleanup_task、_ownership_started
        # 例：两套部署共用一台 Docker；容器/卷靠部署标签区分，不会互相认领
        self._ownership = (
            ownership if ownership is not None else RedisSandboxOwnership()
        )
        self._client: docker.DockerClient | None = None
        self._container_spec: str | None = None
        # 初始化锁只保护“建客户端 + 登记运行时”这一段，且只在事件循环线程里用
        self._init_lock = asyncio.Lock()
        self._archive = SandboxArchiveStore(constants.MAX_FILE_BYTES)
        # 池子需要三个容器操作，全部由本类提供：容器存在哪、叫什么名字只有这里知道
        self._runtime_pool = DockerRuntimePool(
            self._ownership,
            get_or_create_container=self._get_or_create_storage_container_sync,
            get_existing_container=self._get_existing_container_sync,
            running_containers=self._running_containers_sync,
        )
        self._cleanup_consecutive_failures = 0
        self._cleanup_task: asyncio.Task[None] | None = None
        self._ownership_started = False
        # 只读恢复用的容器缓存：key=user_id，value=(过期时间, 容器)
        # 打开会话时要为几十个产物逐个问"这个文件在不在"，每次 containers.get + reload
        # 是两次 Docker API 往返（约 1.4 秒），43 个产物就是 60 秒——同一轮里没必要重复问
        self._storage_container_cache: dict[int, tuple[float, Container]] = {}

    async def init(self, *, start_cleanup: bool = True) -> None:
        """初始化 Docker 沙箱，失败或取消时释放已取得的资源。

        asyncio.to_thread 起的线程不会因为外层协程被取消而停下，所以先 shield 住，
        取消发生时也要等线程真的结束（await initialization），再走一次 close 把
        它建了一半的客户端和租约收掉。否则会漏一个 Docker 客户端和一条运行时租约
        """
        # 被谁调：五个公开入口（get_backend / write_artifact / download_file / resolve_artifact /
        #           delete_conversation）的第一行；每次调用都进，重复调用只补缺口
        # 参数：start_cleanup: bool —— 是否顺带起空闲回收循环；初始化回滚等场景传 False
        # 返回：None
        # 怎么做：
        #   1. async with self._init_lock：同一时刻只允许一个初始化流程
        #   2. 租约没启动或客户端为空：create_task(asyncio.to_thread(_initialize_runtime_sync))
        #   3. await asyncio.shield(initialization)：取消等待不会停线程，线程还在跑
        #   4. 出现任何 BaseException：先 await initialization 等线程真结束，再
        #      _close(finalize_containers=False) 把它建的客户端/租约收掉，最后再抛
        #   5. start_cleanup 为真且还没有清理任务：create_task(_cleanup_idle_containers())
        # 为什么这么绕：to_thread 的线程不会跟着协程取消而停下，不等它就 close，会漏一个 Docker
        #               客户端和一条运行时租约（别的进程会以为本进程还活着）
        # 例：启动时 Docker 未就绪 → RuntimeError；已建客户端和租约被回滚收掉，不留半状态
        async with self._init_lock:
            if not self._ownership_started or self._client is None:
                initialization = asyncio.create_task(
                    asyncio.to_thread(self._initialize_runtime_sync)
                )
                try:
                    # 取消等待不会停止线程；必须等线程结束后再释放它创建的资源。
                    await asyncio.shield(initialization)
                except BaseException:
                    try:
                        await initialization
                    finally:
                        await self._close(finalize_containers=False)
                    raise
            if start_cleanup and self._cleanup_task is None:
                self._cleanup_task = asyncio.create_task(
                    self._cleanup_idle_containers()
                )

    def graph_backend(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> DockerSandboxBackend:
        """构造图所需的路径和工具后端对象，执行身份由工作区准备流程取得。

        conversation_uid 传 None 表示“只建对象、不碰容器”：建图的时候还没有会话目录，
        等第一次真正执行前再调 get_backend 把 uid 补上
        """
        # 被谁调：AgentManager._build_planner（读 checkpoint 状态、建图但还没执行时）
        # 参数：user_id: int —— 用户；conversation_id: UUID —— 会话
        # 返回：DockerSandboxBackend —— conversation_uid=None 的后端对象
        # 怎么做：_build_backend(user_id, conversation_id, None)，只建对象、不碰容器、不建目录；
        #         这时还没有会话工作区，执行身份由 get_backend 的工作区准备流程补上
        # 例：read_planner_state 只编译图读状态 → 走这里，不会为一个只读操作启动容器
        return self._build_backend(user_id, conversation_id, None)

    async def get_backend(
        self, user_id: int, conversation_id: UUID
    ) -> DockerSandboxBackend:
        """准备当前会话共享工作区并构造后端。

        锁的顺序是 conversation_maintenance → user_mutation：先关会话的门（挡住并发的
        删除），再串行化用户级结构变更（建容器、建卷）。反过来会和 delete_conversation
        形成环
        """
        # 被谁调：AgentManager.create_planner——每次会话执行（发一条消息触发一轮）一次
        # 参数：user_id: int —— 用户，容器按用户共享；conversation_id: UUID —— 会话，目录与 UID 按会话隔离
        # 返回：DockerSandboxBackend —— 带 conversation_uid 的后端，后续读写/执行都用它
        # 怎么做：
        #   1. await self.init()：确保客户端、租约、容器池对账就绪
        #   2. 线程里 prepare()：with conversation_maintenance(会话) → user_mutation(用户)，顺序不能反
        #      反过来会和 delete_conversation 形成锁环
        #   3. assert_available：会话已被打墓碑就抛错，别往正在删除的目录里写
        #   4. _get_or_create_storage_container_sync：取或建容器（只建不启动）
        #   5. _archive.ensure_workspace(容器, 会话)：建 /data/<cid>、.home/.cache/.tmp、staging 子目录，
        #      从 UID 注册表取或分配会话 UID，返回 uid——它就是 backend 的执行身份
        #   6. touch 用户活动时间，再 _build_backend 把 uid 装进新后端
        # 例：首次会话 → 分到 100321 并写进注册表；同一会话再次调用 → 取回 100321，目录属主不变
        await self.init()

        def prepare() -> int:
            # 被谁调：get_backend 里 asyncio.to_thread(prepare)；每次会话执行一次
            # 参数：无（闭包捕获 user_id、conversation_id）
            # 返回：int —— 会话执行 UID
            # 怎么做：两个锁按 conversation_maintenance → user_mutation 顺序拿 → assert_available →
            #         取/建容器 → archive.ensure_workspace 建目录并分配 UID。整段在一个线程里跑完，
            #         别处看不到"目录建了一半"的中间状态
            # 例：同一会话两个请求同时到 → 后到的在会话锁上排队，拿到同一个 uid
            with (
                self._ownership.conversation_maintenance(user_id, conversation_id),
                self._ownership.user_mutation(user_id),
            ):
                self._ownership.assert_available(user_id, conversation_id)
                container = self._get_or_create_storage_container_sync(user_id)
                return self._archive.ensure_workspace(container, conversation_id)

        conversation_uid = await asyncio.to_thread(prepare)
        await asyncio.to_thread(self._touch_user, user_id)
        return self._build_backend(user_id, conversation_id, conversation_uid)

    async def write_artifact(
        self,
        user_id: int,
        conversation_id: UUID,
        path: str,
        content: BinaryIO,
    ) -> str:
        """写入会话内的相对路径，返回产物在沙箱中的完整绝对路径。

        先 normalize_attachment_path 再上传：模型/前端给的路径一律当不可信，
        绝对路径、~ 开头、反斜杠、控制字符全部在这里拒掉
        """
        # 被谁调：app/query/services/executor.py 查询跑完落产物；每次查询产物一次
        # 参数：
        #   user_id / conversation_id —— 归属
        #   path: str —— 会话内相对路径，来自模型或前端，一律当不可信
        #   content: BinaryIO —— 产物内容流
        # 返回：str —— 沙箱内绝对路径 /data/<conversation_id>/<path>，回给模型引用
        # 怎么做：normalize_attachment_path 先挡绝对路径、~ 开头、反斜杠、控制字符 → init →
        #         _upload_attachment_sync（租约内建容器 + archive.upload_file）→ touch → 拼绝对路径返回
        # 例：path="reports/q1.csv" → "/data/<cid>/reports/q1.csv"；path="/etc/passwd" → SandboxPathError
        normalized_path = normalize_attachment_path(path)
        await self.init()
        await asyncio.to_thread(
            self._upload_attachment_sync,
            user_id,
            conversation_id,
            normalized_path,
            content,
        )
        await asyncio.to_thread(self._touch_user, user_id)
        return f"{conversation_workspace_path(conversation_id)}/{normalized_path}"

    async def download_file(
        self,
        user_id: int,
        conversation_id: UUID,
        path: str,
    ) -> bytes:
        """下载用户会话目录中的文件。

        Docker 的 NotFound 转成 FileNotFoundError：上层（接口层）只想区分“文件不存在”
        和“沙箱坏了”，不该被迫认识 docker 的异常类型
        """
        # 被谁调：ConversationLifecycleService 的附件下载接口（app/assistant/services/conversation.py）；
        #           每次用户点下载一次
        # 参数：user_id / conversation_id；path: str —— 会话内相对路径（同样先 normalize）
        # 返回：bytes —— 文件内容
        # 怎么做：normalize → init → _download_attachment_sync（operation 租约 + 恢复停止态容器 +
        #         archive.download_file）→ touch。Docker 的 NotFound 转成 FileNotFoundError：
        #         接口层只需区分文件不存在和沙箱坏了，不该认识 docker 异常
        # 例：文件不存在 → FileNotFoundError；容器已停 → 临时建停止态容器读归档，不占运行名额
        normalized_path = normalize_attachment_path(path)
        await self.init()
        try:
            content = await asyncio.to_thread(
                self._download_attachment_sync,
                user_id,
                conversation_id,
                normalized_path,
            )
        except NotFound:
            raise FileNotFoundError(normalized_path) from None
        await asyncio.to_thread(self._touch_user, user_id)
        return content

    async def resolve_artifact(
        self,
        user_id: int,
        conversation_id: UUID,
        path: str,
    ) -> str | None:
        """校验绝对产物引用，返回可下载的会话相对路径；无效引用返回 None。

        Agent 回答里引用的路径是绝对路径（/data/<conversation>/...），接口层要把它变成
        可下载的相对路径。这里做三件事：路径必须在会话内、容器要恢复、文件要真的可读
        """
        # 被谁调：app/assistant/messages.py 的 _resolve_artifacts——发消息时校验回答里引用的产物；
        #           每个引用一次
        # 参数：user_id / conversation_id；path: str —— Agent 回答里的绝对路径引用
        # 返回：str | None —— 可下载的会话相对路径；越界或不可读返回 None
        # 怎么做：
        #   1. conversation_relative_path(path, 会话)：不是 /data/<本会话>/ 开头、或含 . 开头的路径段，
        #      抛 SandboxPathError → None
        #   2. init
        #   3. 线程内 ownership.operation(用户, 会话) 拿租约 → _restore_storage_container_sync 恢复容器
        #      （没有卷就没有容器 → None）→ archive.is_downloadable_file 确认是真文件且可读
        #   4. touch，返回相对路径或 None
        # 例：引用 /data/<别的会话>/x → None；/data/<cid>/out.csv 存在 → "out.csv"
        try:
            relative_path = conversation_relative_path(path, conversation_id)
        except SandboxPathError:
            return None
        await self.init()

        def inspect() -> bool:
            # 被谁调：resolve_artifact 里 asyncio.to_thread(inspect)；每个产物引用一次
            # 参数：无（闭包捕获 user_id、conversation_id、relative_path）
            # 返回：bool —— 是否为会话内可读的普通文件
            # 怎么做：ownership.operation 租约 → _restore_storage_container_sync（必要时建停止态容器）→
            #         容器存在且 archive.is_downloadable_file 为真才算可下载
            # 例：引用的是目录或没有读权限 → False → resolve_artifact 返回 None
            with self._ownership.operation(user_id, conversation_id):
                container = self._restore_storage_container_sync(user_id)
                return container is not None and self._archive.is_downloadable_file(
                    container, conversation_id, relative_path
                )

        downloadable = await asyncio.to_thread(inspect)
        await asyncio.to_thread(self._touch_user, user_id)
        return relative_path if downloadable else None

    async def resolve_artifacts(
        self,
        user_id: int,
        conversation_id: UUID,
        paths: Sequence[str],
    ) -> dict[str, str | None]:
        """批量校验产物引用，整批只做一轮容器操作。

        resolve_artifact 一次只问一个路径，可一次打开会话要问几十个：
        每个路径一趟"Redis 租约 + 容器查询 + 归档探测"是几百毫秒，几十个就是几十秒。
        这批路径本来就同属一个会话、一个容器，合起来问只多花一次目录扫描的钱
        """
        # 被谁调：app/assistant/messages.py 的 _resolve_artifacts——投影一条消息时整批问一次
        # 参数：
        #   user_id / conversation_id —— 定位会话
        #   paths: Sequence[str] —— 回答里出现的全部产物绝对路径（调用方已去重）
        # 返回：dict[指令原文路径, 会话相对路径或 None]
        # 怎么做：
        #   1. init 一次
        #   2. 一个线程里：ownership.operation 拿一次租约 → 容器恢复一次 →
        #      逐个 conversation_relative_path 判越界 → archive.is_downloadable_file 判存在可读
        #   3. touch 一次
        # 例：43 个产物 → 一轮租约 + 一次目录扫描，约 2.5 秒（逐个问要 20 秒以上）
        await self.init()

        def inspect() -> dict[str, str | None]:
            # 被谁调：resolve_artifacts 里 asyncio.to_thread(inspect)；一整批一次
            # 参数：无（闭包捕获 user_id、conversation_id、paths）
            # 返回：dict，键是调用方给的原文路径，值是可下载的相对路径或 None
            # 怎么做：租约和容器都只取一次，循环里只做纯内存判断 + 一次目录快照
            # 例：某个路径越界 → 记 None 继续下一个，不影响同批其他路径
            resolved: dict[str, str | None] = {}
            with self._ownership.operation(user_id, conversation_id):
                container = self._restore_storage_container_sync(user_id)
                for path in paths:
                    try:
                        relative_path = conversation_relative_path(path, conversation_id)
                    except SandboxPathError:
                        resolved[path] = None
                        continue
                    if container is None or not self._archive.is_downloadable_file(
                        container, conversation_id, relative_path
                    ):
                        resolved[path] = None
                        continue
                    resolved[path] = relative_path
            return resolved

        resolved = await asyncio.to_thread(inspect)
        await asyncio.to_thread(self._touch_user, user_id)
        return resolved

    async def delete_conversation(
        self,
        user_id: int,
        conversation_id: UUID,
    ) -> None:
        """删除用户沙箱中的会话目录。

        顺序不能反：先打墓碑（此后再进来的操作一律拒绝），再删目录。
        反过来的话，删到一半进来的请求会往一个正在消失的目录里写
        """
        # 被谁调：ConversationLifecycleService.delete_conversation_resources
        #           （app/assistant/services/conversation.py），用户删会话时
        # 参数：user_id: int / conversation_id: UUID —— 要删的会话
        # 返回：None
        # 怎么做：init → 线程里：conversation_maintenance 锁 → mark_conversation_deleted 先打墓碑 →
        #         _get_running_storage_container_sync 取容器（必要时启动；用户没有任何数据时返回 None）→
        #         user_mutation 里 archive.delete_conversation 删 /data/<会话> → touch
        # 顺序不能反：先墓碑再删目录——删到一半进来的请求会被 assert_available 拒掉；
        #             反过来的话它会往一个正在消失的目录里写
        # 例：删除与一次写产物并发 → 写请求在 assert_available 处失败，不会留下半截目录
        await self.init()

        def delete() -> None:
            """删除会话工作区并更新 UID 注册表。"""
            # 被谁调：delete_conversation 里 asyncio.to_thread(delete)；每次删会话一次
            # 参数：无（闭包捕获 user_id、conversation_id）
            # 返回：None
            # 怎么做：锁顺序固定为 conversation_maintenance → user_mutation：先关会话的门挡住并发删除，
            #         再串行化用户级结构变更；容器只有在真的存在时才取，避免为一个空会话建容器
            # 例：同一会话被连点两次删除 → 第二次在 conversation_maintenance 处排队，墓碑已存在也不报错
            with self._ownership.conversation_maintenance(
                user_id,
                conversation_id,
            ):
                self._ownership.mark_conversation_deleted(
                    user_id,
                    conversation_id,
                )
                container = self._get_running_storage_container_sync(user_id)
                if container is not None:
                    with self._ownership.user_mutation(user_id):
                        self._archive.delete_conversation(container, conversation_id)

        await asyncio.to_thread(delete)
        await asyncio.to_thread(self._touch_user, user_id)

    async def close(self) -> None:
        """停止后台任务并关闭 Docker 客户端。"""
        # 被谁调：app/runtime.py 的 AsyncExitStack（进程退出时回调）；测试用完也调
        # 参数：无
        # 返回：None
        # 怎么做：转调 _close(finalize_containers=True)——进程退出要按配置停掉本部署的容器；
        #         初始化失败的半状态回滚走 False，不能把别人正在用的容器停掉
        # 例：正常关停 → 停清理任务、释放租约、最后一个运行时停容器、关客户端
        await self._close(finalize_containers=True)

    def _get_client(self) -> docker.DockerClient:
        """获取已初始化的 Docker 客户端。"""
        # 被谁调：所有 _sync 方法（_init_sync 除外）——取容器、卷、列举资源都要它
        # 参数：无
        # 返回：docker.DockerClient —— 已初始化的客户端
        # 怎么做：_client 为 None 就 RuntimeError；不在这里懒初始化：连 Docker 是 init 的职责，
        #         随手补连会让初始化状态散落各处
        # 例：构造后直接调 _managed_user_ids_sync → RuntimeError("尚未初始化")
        if self._client is None:
            raise RuntimeError("Docker 沙箱管理器尚未初始化")
        return self._client

    def _init_sync(self) -> None:
        """连接 Docker 并加载沙箱镜像。

        镜像不存在时给的是“该执行哪条命令”，而不是一个 ImageNotFound 堆栈：
        这是部署期最常见的失败，错误信息要能直接照着做
        """
        # 被谁调：_initialize_runtime_sync（首次 init 的工作线程里）
        # 参数：无（读 cfg.sandbox.docker_base_url、constants.IMAGE）
        # 返回：None；失败抛 RuntimeError
        # 怎么做：base_url 为空用 docker.from_env()，否则 DockerClient(base_url=...) → ping →
        #         images.get(IMAGE)：ImageNotFound 转成带修复命令的 RuntimeError；镜像 id 为空也报错；
        #         算 _container_spec 摘要；任何异常先 client.close() 再抛；全成功才赋给 _client
        # 例：镜像没构建 → "Docker 沙箱镜像不存在: dataagent-sandbox:latest，请先执行 docker compose ..."
        base_url = cfg.sandbox.docker_base_url
        if base_url is None:
            client = docker.from_env()
        else:
            # 必须用 paramiko 传输，不能加 use_ssh_client=True：那条路走 docker-py 的
            #   SSHSocket，它是个从未 connect 的空 socket，而 docker.utils.socket.read
            #   在 recv 前会 poll 这个 fd——永远没数据，exec 流永久阻塞（实测）。
            #   paramiko 的 channel.recv 是正常 socket 语义，exec 0.4 秒返回。
            #   代价：一条 TCP 最多 10 个会话（sshd 的 MaxSessions），并发超限会报
            #   ChannelException，靠服务器 sshd_config 调大 MaxSessions 解决
            client = docker.DockerClient(base_url=base_url)
        try:
            client.ping()
            try:
                image = client.images.get(constants.IMAGE)
            except ImageNotFound as exc:
                raise RuntimeError(
                    f"Docker 沙箱镜像不存在: {constants.IMAGE}，"
                    "请先执行 docker compose -f docker/compose.yml up -d"
                ) from exc
            if image.id is None:
                raise RuntimeError("Docker 沙箱镜像缺少不可变 ID")
            self._container_spec = self._container_spec_digest(image.id)
        except Exception:
            client.close()
            raise
        self._client = client

    def _initialize_runtime_sync(self) -> None:
        """在同一工作线程完成运行时登记和 Docker 初始化。

        三件事绑在一个同步函数里，是为了让它们在同一个线程内完成：
        租约续期线程属于这个进程，Docker 客户端属于这个进程，reconcile 要读运行中的容器。
        分开做的话，中间任何一步失败都会留下半个状态
        """
        # 被谁调：init 里 asyncio.to_thread(self._initialize_runtime_sync)；只在首次 init 执行一次
        # 参数：无
        # 返回：None
        # 怎么做：start_runtime()（登记本进程运行时、起租约续期线程）→ _init_sync()（连 Docker、算规格）
        #         → _runtime_pool.reconcile()（按活动时间把超出上限的运行容器停掉）
        # 为什么绑成一个同步函数：续期线程、Docker 客户端、reconcile 要读的运行容器都属于同一进程，
        #                         分开做中间失败会留下半个状态
        # 例：启动时已有 10 个运行容器（上限 8）→ reconcile 停掉最久没活动的 2 个
        if not self._ownership_started:
            self._ownership.start_runtime()
            self._ownership_started = True
        if self._client is None:
            self._init_sync()
            self._runtime_pool.reconcile()

    def _touch_user(self, user_id: int) -> None:
        """记录用户沙箱最近活动时间。"""
        # 被谁调：五个公开入口末尾、_get_running_storage_container_sync、以及 _build_backend 传给
        #           backend 的 touch 回调（每次后端操作结束）
        # 参数：user_id: int —— 用户
        # 返回：None
        # 怎么做：time.time() 作为活动时间交给 ownership.touch；容器池按这个时间挑最闲的容器回收
        # 例：用户连续执行多条命令 → 每条结束刷新一次，空闲回收不会挑中它
        activity_at = time.time()
        self._ownership.touch(user_id, activity_at)

    def _container_name(self, user_id: int) -> str:
        """构造用户容器名称。

        名字里带部署命名空间：同一台 Docker 上跑两套环境时不会撞名。
        名字只给人看，程序认标签
        """
        # 被谁调：_volume_name、_create_container、_get_or_create_storage_container_sync、
        #           _get_existing_container_sync
        # 参数：user_id: int —— 用户
        # 返回：str —— dataagent-<部署命名空间>-sandbox-user-<user_id>
        # 怎么做：名字里带部署命名空间，同一台 Docker 跑两套环境不撞名；名字只给人看，
        #         程序认标签（_container_filters / _resource_labels）
        # 例：命名空间 local、user_id=7 → dataagent-local-sandbox-user-7
        return f"dataagent-{constants.DEPLOYMENT_NAMESPACE}-sandbox-user-{user_id}"

    def _volume_name(self, user_id: int) -> str:
        """构造用户数据卷名称。"""
        # 被谁调：_get_existing_volume_sync、_get_or_create_volume
        # 参数：user_id: int
        # 返回：str —— 容器名 + "-data"
        # 怎么做：直接拼容器名，保证容器和卷成对出现、迁移时一眼能对上
        # 例：dataagent-local-sandbox-user-7-data
        return f"{self._container_name(user_id)}-data"

    def _resource_labels(self, user_id: int) -> dict[str, str]:
        """构造容器和卷的归属标签。"""
        # 被谁调：_get_existing_volume_sync（比对）、_get_or_create_volume、_create_container、
        #           _get_existing_container_sync（比对）
        # 参数：user_id: int
        # 返回：dict[str, str] —— 部署命名空间、user_id、卷配额三个标签
        # 怎么做：三个键都是固定常量；列举/过滤/归属校验全靠它们，不靠名字前缀匹配
        # 例：{"dataagent.sandbox.deployment": "local", "dataagent.sandbox.user_id": "7",
        #      "dataagent.sandbox.quota_bytes": "1073741824"}
        return {
            _DEPLOYMENT_LABEL: constants.DEPLOYMENT_NAMESPACE,
            _USER_LABEL: str(user_id),
            _QUOTA_BYTES_LABEL: str(constants.MAX_USER_STORAGE_BYTES),
        }

    def _container_filters(self) -> dict[str, str | list[str] | bool]:
        """构造当前部署实例的 Docker 资源过滤条件。"""
        # 被谁调：_running_containers_sync、_managed_user_ids_sync、_close（列容器时）
        # 参数：无
        # 返回：dict —— Docker 过滤条件：本部署标签必须等值，user_id 标签只需存在
        # 怎么做：label 列表里一个带等号一个不带：前者限定部署，后者过滤掉没有用户标签的容器
        # 例：同机另一套部署（命名空间 prod）的容器不会被列进来
        return {
            "label": [
                f"{_DEPLOYMENT_LABEL}={constants.DEPLOYMENT_NAMESPACE}",
                _USER_LABEL,
            ]
        }

    def _volume_driver_options(self, user_id: int) -> dict[str, str]:
        """渲染用户卷驱动参数。

        local 驱动的 VOLUME_DRIVER_OPTIONS 是空的；换成支持配额的驱动时，
        配置里可以写 {max_user_storage_bytes} 这样的占位符，在这里填上具体值
        """
        # 被谁调：_get_existing_volume_sync（比对现有卷）、_get_or_create_volume（创建）、
        #           _container_spec_digest（进摘要）
        # 参数：user_id: int
        # 返回：dict[str, str] —— 渲染后的驱动参数
        # 怎么做：用 {deployment_namespace, user_id, max_user_storage_bytes} 做 format_map；
        #         local 驱动的 VOLUME_DRIVER_OPTIONS 是空的，换支持配额的驱动时才用得上占位符
        # 例：驱动选项配 {"size": "{max_user_storage_bytes}"} → {"size": "1073741824"}
        fields = {
            "deployment_namespace": constants.DEPLOYMENT_NAMESPACE,
            "user_id": user_id,
            "max_user_storage_bytes": constants.MAX_USER_STORAGE_BYTES,
        }
        return {
            key: value.format_map(fields)
            for key, value in constants.VOLUME_DRIVER_OPTIONS.items()
        }

    def _runtime_container_spec(self) -> dict[str, Any]:
        """返回创建容器使用的完整运行规格。

        逐项都有理由，改任何一项都会触发容器重建（见 _container_spec_digest）：
        read_only 根文件系统、非 root 的默认 user、tmpfs 限 256m、丢弃全部 capability、
        no-new-privileges、内存 2g、2 核、PID 256、禁网、HOME 指到 /tmp
        """
        # 被谁调：_create_container（** 展开成创建参数）、_container_spec_digest（进摘要）
        # 参数：无
        # 返回：dict[str, Any] —— 12 项运行规格：sleep infinity、init、只读根、user 1000、
        #       tmpfs 256m、cap_drop ALL、no-new-privileges、2g 内存、2 核、256 PID、禁网、HOME=/tmp
        # 怎么做：逐项写死最小权限；任何一项改动都会让摘要变化，从而触发容器重建
        # 例：模型想 fork 炸弹 → pids_limit 256 拦住；想联网 → network_mode none 直接失败
        return {
            "command": ["sleep", "infinity"],
            "init": True,
            "read_only": True,
            "user": "1000:1000",
            "working_dir": SANDBOX_DATA_ROOT,
            "tmpfs": {"/tmp": "rw,nosuid,nodev,size=256m"},
            "cap_drop": ["ALL"],
            "security_opt": ["no-new-privileges:true"],
            "mem_limit": constants.MEMORY_LIMIT,
            "nano_cpus": constants.NANO_CPUS,
            "pids_limit": constants.PIDS_LIMIT,
            "network_mode": constants.NETWORK_MODE,
            "environment": {"HOME": "/tmp"},
        }

    def _container_spec_digest(self, image_id: str) -> str:
        """计算完整容器运行和存储规格的稳定摘要。

        摘要进容器标签。下次启动时一比就知道“这个容器还是不是用当前规格建的”：
        镜像换了、限额改了、卷驱动变了，摘要都会变，于是删掉重建。
        layout_version 是给未来的自己留的：布局改了可以手动加一，强制全量重建
        """
        # 被谁调：_init_sync（算当前规格摘要）、_get_or_create_storage_container_sync（和容器标签比）
        # 参数：image_id: str —— 镜像不可变 ID（不是 tag，tag 会漂移）
        # 返回：str —— sha256 十六进制摘要
        # 怎么做：payload = layout_version 7 + image_id + 运行规格 + workspace 挂载 +
        #         卷驱动/参数/配额；json.dumps(sort_keys=True) 后 sha256。layout_version 是给未来留的：
        #         目录布局改了手动加一，强制全量重建
        spec_payload = {
            "layout_version": 7,
            "image_id": image_id,
            "runtime": self._runtime_container_spec(),
            "workspace_mount": {
                "target": SANDBOX_DATA_ROOT,
                "mode": "rw",
            },
            "volume": {
                "driver": constants.VOLUME_DRIVER,
                "driver_options": constants.VOLUME_DRIVER_OPTIONS,
                "quota_bytes": constants.MAX_USER_STORAGE_BYTES,
            },
        }
        return hashlib.sha256(
            json.dumps(spec_payload, sort_keys=True).encode()
        ).hexdigest()

    def _get_existing_volume_sync(self, user_id: int) -> Volume | None:
        """获取并校验已存在的用户数据卷。

        同名卷但标签或驱动不对，说明这个名字被别人占了（或配置被改过）。
        直接报错而不是覆盖：卷里可能是上一套配置留下的数据
        """
        # 被谁调：_get_or_create_volume、_get_running_storage_container_sync、_restore_storage_container_sync、
        #           delete 路径（判断"有没有数据"）
        # 参数：user_id: int
        # 返回：Volume | None —— 存在且校验通过时返回；不存在返回 None；不一致抛 RuntimeError
        # 怎么做：volumes.get(名字)，NotFound → None；reload 拿最新属性；三个归属标签任一不符 →
        #         报名字被占用；driver 或 driver_opts 不符 → 报存储策略变更需要迁移（不覆盖，卷里可能有数据）
        # 例：同名卷是别的部署建的 → RuntimeError，而不是把它当成自己的
        client = self._get_client()
        volume_name = self._volume_name(user_id)
        try:
            volume = client.volumes.get(volume_name)
        except NotFound:
            return None
        volume.reload()
        expected_labels = self._resource_labels(user_id)
        actual_labels = volume.attrs.get("Labels") or {}
        if any(
            actual_labels.get(key) != value for key, value in expected_labels.items()
        ):
            raise RuntimeError(f"Docker 数据卷名称已被占用: {volume_name}")
        actual_driver = volume.attrs.get("Driver")
        actual_options = volume.attrs.get("Options") or {}
        expected_options = self._volume_driver_options(user_id)
        if (
            actual_driver != constants.VOLUME_DRIVER
            or actual_options != expected_options
        ):
            raise RuntimeError(
                f"Docker 数据卷存储策略发生变更，需要迁移: {volume_name}"
            )
        return volume

    def _get_or_create_volume(self, user_id: int) -> Volume:
        """获取或创建用户数据卷。"""
        # 被谁调：_create_container
        # 参数：user_id: int
        # 返回：Volume —— 已存在或新建的数据卷
        # 怎么做：先 _get_existing_volume_sync；没有再 volumes.create(name, driver, driver_opts, labels)，
        #         三个参数分别来自 constants 和 _volume_driver_options/_resource_labels
        # 例：首次用户 → 建 dataagent-local-sandbox-user-7-data；之后每次都取回同一个
        volume = self._get_existing_volume_sync(user_id)
        if volume is not None:
            return volume
        return self._get_client().volumes.create(
            name=self._volume_name(user_id),
            driver=constants.VOLUME_DRIVER,
            driver_opts=self._volume_driver_options(user_id),
            labels=self._resource_labels(user_id),
        )

    def _create_container(self, user_id: int) -> Container:
        """创建保持停止状态的用户容器。

        只创建、不启动：写文件、建工作区、上传附件这些都不需要容器跑起来，
        等到真要执行命令时才由容器池 start。这是“冷启动一次、之后复用”的关键
        """
        # 被谁调：_get_or_create_storage_container_sync、_restore_storage_container_sync
        # 参数：user_id: int
        # 返回：Container —— 已创建但处于停止状态的容器
        # 怎么做：取/建卷 → 确认 _container_spec 已就绪 → containers.create(IMAGE, name, volumes=数据卷
        #         +只读挂载, labels=归属标签+规格摘要, **运行规格)；只创建不启动：写文件、建工作区、
        #         上传附件都不需要容器在跑，真要执行时由容器池 start
        # 例：写产物时容器是 Exited 状态，写文件照样成功；第一次执行命令才启动
        client = self._get_client()
        volume = self._get_or_create_volume(user_id)
        if self._container_spec is None:
            raise RuntimeError("Docker 沙箱容器配置不可用")

        container = client.containers.create(
            constants.IMAGE,
            name=self._container_name(user_id),
            volumes={volume.name: {"bind": SANDBOX_DATA_ROOT, "mode": "rw"}},
            labels={
                **self._resource_labels(user_id),
                _CONTAINER_SPEC_LABEL: self._container_spec,
            },
            **self._runtime_container_spec(),
        )
        logger.info(f"创建已停止的用户 Docker 沙箱: user_id={user_id}")
        return container

    def _get_or_create_storage_container_sync(self, user_id: int) -> Container:
        """获取或创建容器，但不启动容器。

        两件容易忽略的事：
        1. 规格摘要不一致 -> 旧容器 remove(force=True) 重建（force 因为可能正在跑）；
        2. create 返回 409 说明另一进程刚建了同名容器 -> 再取一次，不要当成失败
        """
        # 被谁调：get_backend 的 prepare、_upload_attachment_sync、DockerRuntimePool 的
        #           get_or_create_container 回调（get_running 里）
        # 参数：user_id: int
        # 返回：Container —— 可用的容器（可能仍是停止态）
        # 怎么做：先取已有 → 标签里的 spec 摘要和当前不一致就 remove(force=True) 重建（可能正在跑，
        #         所以 force）→ create；create 抛 APIError 409 说明另一进程刚建了同名容器 → 再取一次，
        #         取不到才算并发冲突
        # 例：镜像更新后第一次访问 → 旧容器被删重建；两个请求同时初始化 → 一个 409 后取到对方建的
        name = self._container_name(user_id)
        container = self._get_existing_container_sync(user_id)
        if container is not None:
            if container.labels.get(_CONTAINER_SPEC_LABEL) == self._container_spec:
                return container
            logger.info(f"重建过期的 Docker 沙箱: user_id={user_id}")
            container.remove(force=True)
        try:
            return self._create_container(user_id)
        except APIError as exc:
            if exc.status_code != 409:
                raise
            existing_container = self._get_existing_container_sync(user_id)
            if existing_container is None:
                raise RuntimeError(f"Docker 容器创建发生并发冲突: {name}") from exc
            return existing_container

    def _get_existing_container_sync(self, user_id: int) -> Container | None:
        """获取已存在的用户容器。"""
        # 被谁调：_get_or_create_storage_container_sync、_get_running_storage_container_sync、
        #           _restore_storage_container_sync、DockerRuntimePool 的 get_existing_container 回调
        # 参数：user_id: int
        # 返回：Container | None —— 存在时返回已 reload 的容器
        # 怎么做：containers.get(名字)，NotFound → None；reload；三个归属标签不符 → RuntimeError，
        #         宁可报错也不接管一个来历不明的同名容器
        # 例：有人手工建了同名容器 → RuntimeError("Docker 容器名称已被占用")
        name = self._container_name(user_id)
        try:
            container = self._get_client().containers.get(name)
        except NotFound:
            return None
        container.reload()
        expected_labels = self._resource_labels(user_id)
        if any(
            container.labels.get(key) != value for key, value in expected_labels.items()
        ):
            raise RuntimeError(f"Docker 容器名称已被占用: {name}")
        return container

    def _get_running_storage_container_sync(self, user_id: int) -> Container | None:
        """为已有沙箱数据取得可执行命令的运行中容器。

        容器和卷都不存在时返回 None：调用方据此判断“这个会话没有数据”，
        而不是凭空给它建一套。存在则交给容器池启动/复用
        """
        # 被谁调：delete_conversation（删目录前取容器）
        # 参数：user_id: int
        # 返回：Container | None —— 运行中的容器；该用户没有任何数据时返回 None
        # 怎么做：容器和卷都不存在 → None（调用方据此判断"这个会话没有数据"，不凭空建一套）；
        #         否则 touch 一下再交给 runtime_pool.get_running 启动/复用（可能触发容量回收）
        # 例：从未用过的用户删会话 → None，不会为它建容器
        container = self._get_existing_container_sync(user_id)
        if container is None and self._get_existing_volume_sync(user_id) is None:
            return None
        self._touch_user(user_id)
        return self._runtime_pool.get_running(user_id)

    def _restore_storage_container_sync(self, user_id: int) -> Container | None:
        """读取已有数据时恢复存储容器，不启动容器或创建新数据卷。

        下载、校验产物这类只读动作不该消耗“运行中容器”的名额：
        有卷就建一个停止状态的容器来读归档，读完就让它停着
        """
        # 被谁调：resolve_artifact 的 inspect、_download_attachment_sync
        # 参数：user_id: int
        # 返回：Container | None —— 可读归档的容器（停止态即可）；没有卷时 None
        # 怎么做：user_mutation 锁内：已有容器直接返回；没卷 → None；有卷 → _create_container 建一个
        #         停止态容器。刻意不调 pool.get_running：下载/校验这类只读动作不该占"运行中容器"名额
        # 例：容器已被空闲回收删除、卷还在 → 建一个停止态容器读归档，读完继续停着
        # ── ① 缓存命中直接返回 → 一轮投影只查一次容器：
        #    每次查都是 containers.get + reload 两次 API 往返（约 1.4 秒），
        #    43 个产物各查一次就是 60 秒；缓存 3 秒够覆盖一轮，又不至于锁着旧容器不放
        cached = self._storage_container_cache.get(user_id)
        if cached is not None and cached[0] > time.monotonic():
            return cached[1]
        with self._ownership.user_mutation(user_id):
            container = self._get_existing_container_sync(user_id)
            if container is None:
                if self._get_existing_volume_sync(user_id) is None:
                    return None
                container = self._create_container(user_id)
        self._storage_container_cache[user_id] = (
            time.monotonic() + _STORAGE_CONTAINER_CACHE_TTL_SECONDS,
            container,
        )
        return container

    def _running_containers_sync(self) -> list[tuple[int, Container]]:
        """读取 Docker 中当前部署的运行容器。"""
        # 被谁调：DockerRuntimePool（构造时传入的 running_containers 回调）：get_running 判容量、
        #           reconcile 收敛超限时调
        # 参数：无
        # 返回：list[tuple[int, Container]] —— 本部署当前 running 的容器及其 user_id
        # 怎么做：containers.list(all=True, filters=本部署标签) → 解析 user_id 标签（非法跳过）→
        #         reload → 只收 status == running 的
        # 例：8 个运行中（上限 8）→ 新用户要启动就得先停一个最闲的
        running: list[tuple[int, Container]] = []
        containers = self._get_client().containers.list(
            all=True,
            filters=self._container_filters(),
        )
        for container in containers:
            raw_user_id = container.labels.get(_USER_LABEL)
            try:
                user_id = int(raw_user_id)
            except (TypeError, ValueError):
                continue
            container.reload()
            if container.status == "running":
                running.append((user_id, container))
        return running

    def _build_backend(
        self,
        user_id: int,
        conversation_id: UUID,
        conversation_uid: int | None,
    ) -> DockerSandboxBackend:
        """使用已准备的工作区构造沙箱后端。"""
        # 被谁调：graph_backend（uid=None）、get_backend（uid 已备好）
        # 参数：user_id / conversation_id；conversation_uid: int | None —— 会话执行 UID，None 表示未准备
        # 返回：DockerSandboxBackend —— 绑定本 manager 的租约与容器池的新后端
        # 怎么做：new DockerSandboxBackend(...)，传两个闭包：touch 刷新本用户活动时间；
        #         get_running 转调 _runtime_pool.get_running(user_id, cancel_event)
        # 例：后端里的每条命令结束后都会回到 manager 的 _touch_user，空闲回收由此判断该不该停
        return DockerSandboxBackend(
            user_id,
            conversation_id,
            conversation_uid,
            self._ownership,
            lambda: self._touch_user(user_id),
            lambda cancel_event: self._runtime_pool.get_running(user_id, cancel_event),
        )

    def _upload_attachment_sync(
        self,
        user_id: int,
        conversation_id: UUID,
        normalized_path: str,
        content: BinaryIO,
    ) -> None:
        """使用 Docker Archive API 上传附件，不启动容器。

        用的是 archive.upload_file（tar + 提交脚本），不是会话后端的 put_archive：
        附件要按会话 UID 落盘，而会话后端需要执行身份（uid），此时可能还没建
        """
        # 被谁调：write_artifact 里的 asyncio.to_thread；每写一个产物一次
        # 参数：user_id / conversation_id；normalized_path: str —— 已 normalize 的会话内相对路径；
        #       content: BinaryIO —— 内容流
        # 返回：None
        # 怎么做：conversation_maintenance + user_mutation（顺序同 get_backend）→ assert_available →
        #         _get_or_create_storage_container_sync → archive.upload_file。走 archive 而不是会话后端的
        #         put_archive：附件要按会话 UID 落盘，而这时可能还没拿到执行身份
        # 例：查询刚跑完、会话还没执行过 → 依然能上传，UID 由 ensure_workspace 现分配
        with (
            self._ownership.conversation_maintenance(user_id, conversation_id),
            self._ownership.user_mutation(user_id),
        ):
            self._ownership.assert_available(user_id, conversation_id)
            container = self._get_or_create_storage_container_sync(user_id)
            self._archive.upload_file(
                container,
                conversation_id,
                normalized_path,
                content,
            )

    def _download_attachment_sync(
        self,
        user_id: int,
        conversation_id: UUID,
        normalized_path: str,
    ) -> bytes:
        """从持久化沙箱读取附件，必要时恢复已回收的存储容器。

        包在 operation 租约里：容器池不会在读取途中把这个用户的容器抢走
        """
        # 被谁调：download_file 里的 asyncio.to_thread；每次下载一次
        # 参数：user_id / conversation_id；normalized_path: str —— 已 normalize 的相对路径
        # 返回：bytes —— 文件内容；容器/卷都不存在时抛 FileNotFoundError
        # 怎么做：包在 ownership.operation 租约里（容器池不会在读取途中把容器抢走）→
        #         _restore_storage_container_sync → archive.download_file
        # 例：容器已被回收、卷还在 → 恢复停止态容器读文件，不触发启动
        with self._ownership.operation(user_id, conversation_id):
            container = self._restore_storage_container_sync(user_id)
            if container is None:
                raise FileNotFoundError(normalized_path)
            return self._archive.download_file(
                container, conversation_id, normalized_path
            )

    def _record_cleanup_result(self, errors: list[str]) -> None:
        """更新连续失败计数，并在达到阈值时记录告警。

        为什么要“连续”：偶发一次 Docker 超时不算故障，连续三轮都失败才值得告警。
        中间成功一次就清零
        """
        # 被谁调：_run_cleanup_cycle（每轮末尾）、_cleanup_idle_containers（循环异常时）
        # 参数：errors: list[str] —— 本轮收集到的错误文本；空表示本轮全成功
        # 返回：None
        # 怎么做：有错计数 +1，无错清零；计数达到 CLEANUP_FAILURE_ALERT_THRESHOLD（3）时 logger.error，
        #         带上最后一次错误。为什么强调「连续」：偶发一次 Docker 超时不算故障，连续三轮才告警
        # 例：两轮失败第三轮成功 → 计数归零，不告警
        if errors:
            self._cleanup_consecutive_failures += 1
            failures = self._cleanup_consecutive_failures
        else:
            self._cleanup_consecutive_failures = 0
            failures = 0
        if failures >= constants.CLEANUP_FAILURE_ALERT_THRESHOLD:
            logger.error(
                f"Docker 沙箱清理连续失败: consecutive_failures={failures}, last_error={errors[-1]}"
            )

    async def _run_cleanup_cycle(self) -> None:
        """执行一个带用户级错误隔离的清理周期。

        一个用户的容器删不掉，不影响其他用户被回收：循环里 try/except 包住每个用户，
        CancelledError 例外——它必须上抛，否则关闭时清理任务停不下来
        """
        # 被谁调：_cleanup_idle_containers 的循环体；每 CLEANUP_INTERVAL_SECONDS（60 秒）一轮
        # 参数：无
        # 返回：None
        # 怎么做：_managed_user_ids_sync 拿用户集合（to_thread，失败记一笔并返回）→ 逐个
        #         runtime_pool.cleanup_idle(user_id)，每个用户单独 try/except（一个容器删不掉不影响别人）→
        #         _record_cleanup_result。CancelledError 必须上抛，否则关闭时清理任务停不下来
        # 例：user 3 的容器删失败 → 记入 errors，user 4、5 继续回收
        errors: list[str] = []
        try:
            user_ids = await asyncio.to_thread(self._managed_user_ids_sync)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            errors.append(f"资源发现失败: {exc}")
            logger.exception("发现 Docker 沙箱资源失败")
            self._record_cleanup_result(errors)
            return

        for user_id in user_ids:
            try:
                await asyncio.to_thread(self._runtime_pool.cleanup_idle, user_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                errors.append(f"user_id={user_id}: {exc}")
                logger.exception(f"清理 Docker 沙箱失败: user_id={user_id}")
        self._record_cleanup_result(errors)

    async def _cleanup_idle_containers(self) -> None:
        """定期停止或删除空闲容器，并始终保留数据卷。"""
        # 被谁调：init 里 create_task(_cleanup_idle_containers())；进程生命周期内只有一个循环
        # 参数：无
        # 返回：None（正常情况下永不返回，靠取消退出）
        # 怎么做：while True：sleep(60) → _run_cleanup_cycle；CancelledError 上抛退出；
        #         其他异常记日志并按失败计数，下一轮继续（单轮失败不该让回收停摆）
        # 例：Docker 短暂不可用 → 一轮异常计数 1，恢复后归零
        while True:
            try:
                await asyncio.sleep(constants.CLEANUP_INTERVAL_SECONDS)
                await self._run_cleanup_cycle()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                error = f"清理循环失败: {exc}"
                logger.exception("Docker 沙箱清理循环异常")
                self._record_cleanup_result([error])

    def _managed_user_ids_sync(self) -> set[int]:
        """列出 Docker 中已有的用户沙箱。"""
        # 被谁调：_run_cleanup_cycle（每轮一次）
        # 参数：无
        # 返回：set[int] —— 本部署标签下出现过的 user_id
        # 怎么做：containers.list(all=True, filters=本部署) → 逐个解析 user_id 标签，非法值 warning 后跳过
        # 例：只剩停止态容器的用户也会被列进来，好让 cleanup_idle 判断该不该删
        user_ids: set[int] = set()
        containers = self._get_client().containers.list(
            all=True,
            filters=self._container_filters(),
        )
        for container in containers:
            raw_user_id = container.labels.get(_USER_LABEL)
            try:
                user_ids.add(int(raw_user_id))
            except (TypeError, ValueError):
                logger.warning(
                    f"忽略包含无效用户标签的 Docker 沙箱: container={container.name}"
                )
        return user_ids

    async def _close(self, *, finalize_containers: bool) -> None:
        """按调用场景释放 Docker 管理资源。

        AsyncExitStack 让四个清理动作按逆序执行：先停清理任务、再释放租约（决定要不要
        停容器）、最后关 Docker 客户端和 Redis。finalize_containers 区分“进程退出”
        和“初始化失败回滚”两种情况
        """
        # 被谁调：close（finalize_containers=True）、init 的回滚分支（False）
        # 参数：finalize_containers: bool —— True 表示进程退出，要按配置停掉本部署容器；
        #       False 表示初始化失败回滚，不能动别人正在用的容器
        # 返回：None
        # 怎么做：
        #   1. 取走 _cleanup_task 并 cancel，gather 等它真结束
        #   2. AsyncExitStack 里先 await to_thread(release_runtime)；退出时逆序回调：
        #      client.close → ownership.close
        #   3. release_runtime：未 start 过直接返回；with ownership.release_runtime() 拿"是否最后一个运行时"，
        #      是且要 finalize 就列本部署容器交给 runtime_pool.finalize（stop/remove 按配置）
        #   4. finally 清 _ownership_started 和 _client，允许之后重新 init
        # 例：多副本部署时先退的那个不动容器（last_runtime=False），最后一个退出才停
        cleanup_task = self._cleanup_task
        self._cleanup_task = None
        if cleanup_task is not None:
            cleanup_task.cancel()
            await asyncio.gather(cleanup_task, return_exceptions=True)
        client = self._client

        def release_runtime() -> None:
            """释放运行时租约并按需终止残留容器。"""
            # 被谁调：_close 里 asyncio.to_thread(release_runtime)；每次关闭一次
            # 参数：无（闭包捕获 finalize_containers、client）
            # 返回：None
            # 怎么做：没 start_runtime 过就什么都不做（否则会误减别人的运行时计数）；
            #         with release_runtime() as last_runtime：只有最后一个运行时才停容器
            # 例：回滚路径（finalize_containers=False）即使 last_runtime=True 也不停容器
            if not self._ownership_started:
                return
            with self._ownership.release_runtime() as last_runtime:
                if finalize_containers and last_runtime and client is not None:
                    containers = client.containers.list(
                        all=True,
                        filters=self._container_filters(),
                    )
                    self._runtime_pool.finalize(containers)

        async with AsyncExitStack() as stack:
            stack.push_async_callback(asyncio.to_thread, self._ownership.close)
            if client is not None:
                stack.push_async_callback(asyncio.to_thread, client.close)
            try:
                await asyncio.to_thread(release_runtime)
            finally:
                self._ownership_started = False
                self._client = None
