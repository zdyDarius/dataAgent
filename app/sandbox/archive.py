"""Docker 沙箱持久工作区归档操作。"""

import hashlib
import io
import json
import posixpath
import tarfile
import tempfile
import threading
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, BinaryIO
from uuid import UUID

from docker.errors import NotFound
from docker.models.containers import Container

from app.sandbox.errors import (
    SandboxFileTooLargeError,
    SandboxPathError,
)
from app.sandbox.paths import (
    SANDBOX_DATA_ROOT,
    SANDBOX_STAGING_ROOT,
)

# 会话 → UID 的映射表，存在持久卷里，容器重建后仍能对上文件属主
_SANDBOX_UID_REGISTRY = f"{SANDBOX_DATA_ROOT}/.dataagent-uids.json"
# 注册表格式版本：字段变了就升版本，读到旧版本直接报错而不是猜
_UID_REGISTRY_VERSION = 3
# 分给会话的 UID 起点：10 万以上避开系统用户
_MIN_SANDBOX_UID = 100_000
# 上界取 2^31-2：Linux uid_t 是 32 位无符号，但 4294967295 是 -1 的特殊值
_MAX_SANDBOX_UID = 2_147_483_646
# 打 tar 时超过 8MB 就从内存落到磁盘临时文件，避免大文件把堆撑爆
_ARCHIVE_SPOOL_BYTES = 8 * 1024 * 1024
# 注册表和工作区目录快照的缓存时长：一次打开会话会在几秒内连问几十遍"这个文件在不在"，
# 每次都发归档请求就是几十次 0.7s 的 SSH 往返；3 秒足够覆盖一轮投影，又不至于读到很旧的状态
_WORKSPACE_SNAPSHOT_TTL_SECONDS = 5.0
# 目录快照的上限：目录 tar 是"整个工作区的内容"，不是元数据。
# 报告级工作区十几 MB，扫一遍 2 秒很划算；工作区堆到几百 MB / 上 GB 时，
# 为了问一个文件在不在而把整包拉下来就是灾难，超预算立刻放弃、退回单路径探测
_WORKSPACE_SNAPSHOT_MAX_BYTES = 64 * 1024 * 1024


@dataclass(slots=True)
class _UidRegistry:
    """持久化会话的 Linux UID。"""

    conversations: dict[str, int]


class _WorkspaceScanTooLarge(Exception):
    """工作区内容超过快照预算，放弃整目录扫描。"""


class _IteratorReader(io.RawIOBase):
    """将 Docker archive 字节迭代器适配为 tarfile 可读取的流。"""

    # docker-py 的 get_archive 返回的是"字节块迭代器"，不是文件对象；
    # tarfile 只认 readinto，所以要垫一层 RawIOBase 做适配
    # 好处是全程流式：不把整个 tar 读进内存，容器里几个 G 的目录也能边下边解析

    def __init__(self, chunks: Any) -> None:
        """绑定 Docker archive 返回的字节块迭代器。"""
        # 被谁调：_open_archive——本文件所有读容器路径的操作（_inspect_path/_read_file）都先经它，
        #        一次 get_archive 对应一个实例
        # 参数：
        #   chunks: Any —— docker-py get_archive 返回的字节块迭代器（元素是 bytes），不是文件对象
        # 返回：无；只初始化三个状态
        # 怎么做：super().__init__() 后，_chunks 存迭代器、_buffer 存已拉取未消费的字节、
        #        _finished 标记迭代器耗尽——readinto 靠这三者把迭代器伪装成可读流
        # 例：chunks 每块 64KB → __init__ 不取数，首次 readinto 才开始 next()
        super().__init__()
        self._chunks = chunks
        self._buffer = bytearray()
        self._finished = False

    def readable(self) -> bool:
        """声明该适配器支持读取。"""
        # 被谁调：io.BufferedReader 包装本流时会探测能力，缺这个声明包装直接失败
        # 参数：无；返回 True，声明本流可读
        # 薄方法：一行声明，无数据流
        return True

    def readinto(self, target: Any) -> int:
        """将迭代器数据填充到目标缓冲区。"""
        # 被谁调：BufferedReader/tarfile 每次小块读都会调，一个几 MB 的 tar 要调几千次
        # 参数：
        #   target: Any —— 调用方给的 bytes-like 缓冲区，要求填满它或告知 EOF
        # 返回：本次实际填入的字节数；返回 0 表示流结束，tarfile 据此结束解析
        # 怎么做：
        #   1. 已 close 直接回 0
        #   2. _buffer 不够填 target 就循环 next(self._chunks) 追加，直到够或 _finished
        #   3. 取 min(len(target), len(_buffer)) 拷进 view，并从 _buffer 头部删掉已消费部分
        #   4. 不够填且迭代器已尽时返回短读——这是合法的，tarfile 自己处理
        # 例：target 8KB、chunks 每块 1KB → 先 next 8 次，一次拷 8192 字节
        # 只有把目标缓冲区填满或迭代器耗尽才返回，其余情况继续 next()；
        # 返回 0 表示 EOF，tarfile 据此结束解析
        if self.closed:
            return 0
        view = memoryview(target).cast("B")
        while len(self._buffer) < len(view) and not self._finished:
            try:
                self._buffer.extend(next(self._chunks))
            except StopIteration:
                self._finished = True
        size = min(len(view), len(self._buffer))
        view[:size] = self._buffer[:size]
        del self._buffer[:size]
        return size

    def close(self) -> None:
        """关闭底层字节迭代器和读取流。"""
        # 被谁调：_open_archive 的 finally 里 buffered_reader.close() 会级联调到这里
        # 参数：无；返回 None
        # 怎么做：底层迭代器对象若带 close（docker-py 的响应对象要显式关，否则连接挂着）
        #        就先调它，再 super().close() 置 closed 标志
        # 薄方法：释放资源的转发，无数据流
        close_chunks = getattr(self._chunks, "close", None)
        if callable(close_chunks):
            close_chunks()
        super().close()


class SandboxArchiveStore:
    """管理停止或运行容器中的持久工作区和文件归档。"""

    def __init__(self, max_file_bytes: int) -> None:
        """初始化单文件大小限制与读缓存。"""
        # 被谁调：应用装配时构造一次（SandboxFileService 持有），之后所有文件操作共享本实例
        # 参数：
        #   max_file_bytes: int —— 单文件大小上限，上传（upload_file）和下载（_read_file）都按它卡
        # 返回：无
        # 怎么做：存上限 + 两个短 TTL 缓存；缓存是"一次请求里连问几十遍"的解法，
        #        不是持久状态——容器卷才是唯一真相，过期就重读
        self._max_file_bytes = max_file_bytes
        # 注册表缓存：key=容器 id，value=(过期时间, 注册表)
        self._registry_cache: dict[str, tuple[float, _UidRegistry]] = {}
        # 工作区快照：key=(容器 id, 会话 id)，value=(过期时间, 根条目, {相对路径: TarInfo})
        self._workspace_cache: dict[
            tuple[str, str], tuple[float, tarfile.TarInfo | None, dict[str, tarfile.TarInfo]]
        ] = {}
        # 本实例被 asyncio 的多个工作线程共用，dict 读写必须串行
        self._cache_lock = threading.Lock()

    def ensure_workspace(
        self,
        container: Container,
        conversation_id: UUID,
        registry: _UidRegistry | None = None,
    ) -> int:
        """【直接解读】创建会话工作区并返回稳定 UID。"""
        # 被谁调：upload_file 每次先调它兜底建工作区；会话首次使用沙箱时由上层直接调。
        #        每条涉及文件的请求都可能触发，但方法幂等——重复调只是重复 mkdir 同样的目录
        # 参数：
        #   container: Container —— docker-py 容器对象，所有 put/inspect 都打在它上面
        #   conversation_id: UUID —— 会话 ID，决定工作区路径 /data/<id> 和注册表键
        #   registry: _UidRegistry | None —— 调用方已读好的注册表；传 None 就自己 _load_registry，
        #             这样同一条请求链只读一次卷
        # 返回：int，这个会话的 Linux UID（注册表里已有的，或新分配的）
        # 怎么做（注册表 dict 是贯穿全程的共享状态，_put 是唯一的落盘手段）：
        #   1. _put 在 /data 下建暂存根 .dataagent-staging（root 属主 0700），上传中转要用
        #   2. registry 缺省时 _load_registry 读卷；注册表没有该会话就 _allocate_uid 分新号，
        #      先写回 dict 再 _write_registry 落卷——分配是确定性的，中途崩了重算还是同一个号
        #   3. _inspect_path 查 /data/<id>：已存在就必须是目录且 uid 等于注册表值，
        #      否则 RuntimeError——卷被人动过，宁可拒绝也不能混属主
        #   4. _put 以会话 UID 建 <id>（0750）和 .home/.cache/.cache/uv/.tmp（0700）
        #   5. _put 在暂存区建 <id>/<uid>（root 属主 0700），上传落地脚本从这里往工作区搬
        # 例：uid=100001 → /data/6f1d... 属主 100001:100001、权限 0750，子目录 0700
        self._put(
            container,
            SANDBOX_DATA_ROOT,
            [
                (PurePosixPath(SANDBOX_STAGING_ROOT).name, 0, 0, 0o700),
            ],
            [],
        )
        registry = registry or self._load_registry(container)
        key = str(conversation_id)
        conversation_uid = registry.conversations.get(key)
        if conversation_uid is None:
            conversation_uid = self._allocate_uid(
                conversation_id.bytes,
                set(registry.conversations.values()),
            )
            registry.conversations[key] = conversation_uid
            self._write_registry(container, registry)

        target_path = f"{SANDBOX_DATA_ROOT}/{conversation_id}"
        existing = self._inspect_path(container, target_path)
        if existing is not None and (
            not existing.isdir() or existing.uid != conversation_uid
        ):
            raise RuntimeError("对话工作区所有者与 UID 注册表不一致")

        conversation_name = str(conversation_id)
        self._put(
            container,
            SANDBOX_DATA_ROOT,
            [
                (conversation_name, conversation_uid, conversation_uid, 0o750),
                (
                    f"{conversation_name}/.home",
                    conversation_uid,
                    conversation_uid,
                    0o700,
                ),
                (
                    f"{conversation_name}/.cache",
                    conversation_uid,
                    conversation_uid,
                    0o700,
                ),
                (
                    f"{conversation_name}/.cache/uv",
                    conversation_uid,
                    conversation_uid,
                    0o700,
                ),
                (
                    f"{conversation_name}/.tmp",
                    conversation_uid,
                    conversation_uid,
                    0o700,
                ),
            ],
            [],
        )
        self._put(
            container,
            SANDBOX_STAGING_ROOT,
            [
                (conversation_name, 0, 0, 0o700),
                (f"{conversation_name}/{conversation_uid}", 0, 0, 0o700),
            ],
            [],
        )
        return conversation_uid

    def upload_file(
        self,
        container: Container,
        conversation_id: UUID,
        relative_path: str,
        content: BinaryIO,
    ) -> None:
        """上传并校验会话文件。"""
        # 被谁调：文件上传 API 每传一个文件调一次；工具链往沙箱写文件也走它
        # 参数：
        #   container / conversation_id —— 同 ensure_workspace
        #   relative_path: str —— 相对工作区根的路径，如 "reports/q3.csv"；绝对路径会被 _validate_target 拦下
        #   content: BinaryIO —— 已打开、可 seek 的文件对象
        # 返回：None；超限抛 SandboxFileTooLargeError，路径非法抛 SandboxPathError，落地不对抛 OSError
        # 怎么做（注册表→UID→验路径→写 tar→回读校验，一条流水）：
        #   1. _load_registry 读注册表，整只传给 ensure_workspace 换 UID（避免重复读卷）
        #   2. content.seek 到尾部量 size 再 seek(0)，超 _max_file_bytes 直接抛
        #   3. _validate_target 逐段验路径，顺带拿到缺目录列表 directories
        #   4. _put 把文件按 uid/gid/0640 打进 tar 写到 /data/<id>/ 下
        #   5. _inspect_path 回读：必须是普通文件、属主是会话 UID、大小一致，否则 OSError——
        #      put_archive 返回 True 不等于落地正确，属主或大小可能被容器侧改掉
        # 例：传 2MB 的 a.csv → _put 写 0640 属主 100001，回读 size=2097152 校验通过
        registry = self._load_registry(container)
        conversation_uid = self.ensure_workspace(container, conversation_id, registry)
        content.seek(0, io.SEEK_END)
        size = content.tell()
        content.seek(0)
        if size > self._max_file_bytes:
            raise SandboxFileTooLargeError(
                detail=f"文件大小超出限制: {size} > {self._max_file_bytes}"
            )
        directories, _ = self._validate_target(
            container,
            conversation_id,
            conversation_uid,
            relative_path,
        )
        workspace = f"{SANDBOX_DATA_ROOT}/{conversation_id}"
        self._put(
            container,
            workspace,
            directories,
            [
                (
                    relative_path,
                    conversation_uid,
                    conversation_uid,
                    0o640,
                    content,
                    size,
                )
            ],
        )
        written = self._inspect_path(
            container, posixpath.join(workspace, relative_path)
        )
        # 写完再 inspect 一次：put_archive 成功不代表落地正确（属主或大小可能被改）
        if (
            written is None
            or not written.isreg()
            or written.uid != conversation_uid
            or written.size != size
        ):
            raise OSError("上传附件未通过校验")

    def download_file(
        self,
        container: Container,
        conversation_id: UUID,
        relative_path: str,
    ) -> bytes:
        """下载并校验会话文件。"""
        # 被谁调：文件下载 API 每下载一个文件调一次
        # 参数：container / conversation_id / relative_path —— 同 upload_file
        # 返回：bytes，文件内容；工作区不存在或属主不符抛 FileNotFoundError，超限抛 SandboxFileTooLargeError
        # 怎么做（与 upload 的差异：只读不建，任何异常都报"文件不存在"）：
        #   1. _load_registry → _existing_workspace_uid：注册表没这会话、或容器里工作区不存在/属主不对，
        #      一律 FileNotFoundError——下载路径上绝不创建任何东西
        #   2. _validate_target 验 relative_path 每一段的属主，防软链借道读别的会话
        #   3. _read_file 流式读出 (内容, TarInfo)，限长就是本实例的 _max_file_bytes
        #   4. TarInfo 的 uid/gid 必须都是会话 UID，否则 FileNotFoundError
        # 例：读 reports/q3.csv（属主 100001）→ 返回字节串；文件被改成 root 属主 → FileNotFoundError
        registry = self._load_registry(container)
        conversation_uid = self._existing_workspace_uid(
            container, conversation_id, registry
        )
        if conversation_uid is None:
            raise FileNotFoundError(relative_path)
        self._validate_target(
            container, conversation_id, conversation_uid, relative_path
        )
        workspace = f"{SANDBOX_DATA_ROOT}/{conversation_id}"
        content, member = self._read_file(
            container,
            posixpath.join(workspace, relative_path),
            self._max_file_bytes,
        )
        if member.uid != conversation_uid or member.gid != conversation_uid:
            raise FileNotFoundError(relative_path)
        return content

    def is_downloadable_file(
        self,
        container: Container,
        conversation_id: UUID,
        relative_path: str,
    ) -> bool:
        """检查路径是否为当前会话可下载的普通文件。"""
        # 被谁调：下载接口的前置判断——先问能不能下（本方法），能下才走 download_file，
        #        一次下载会触发两个方法
        # 参数：container / conversation_id / relative_path —— 同 download_file
        # 返回：bool——是本会话的普通文件且大小不超 _max_file_bytes 才 True
        # 怎么做：_accessible_file 返回 TarInfo 或 None，这里只补一个 size 上限判断；
        #        路径非法等异常已经在 _accessible_file 里被吞成 None
        # 薄方法：一行判断，无数据流
        target = self._accessible_file(container, conversation_id, relative_path)
        return target is not None and target.size <= self._max_file_bytes

    def delete_conversation(
        self,
        container: Container,
        conversation_id: UUID,
    ) -> None:
        """删除会话工作区并更新 UID 注册表。"""
        # 被谁调：会话删除流程（级联清理）每会话调一次
        # 参数：
        #   container: Container
        #   conversation_id: UUID —— 要删的会话，工作区和暂存区两处一起删
        # 返回：None；rm 失败抛 OSError，detail 是容器里 rm 的 stderr
        # 怎么做（注册表是除容器文件外的第二个落点）：
        #   1. _load_registry 先读注册表——rm 成功后要改它，提前读免得删完读不到
        #   2. container.exec_run 以 root 跑 rm -rf --，一次删 /data/<id> 和暂存区 <id> 两处；
        #      "--" 防止以 - 开头的路径被当成 rm 的选项
        #   3. exit_code 非 0 就把 output 解码（bytes 或 str 都要兼容）成 detail 抛 OSError
        #   4. registry.conversations.pop 该会话，_write_registry 落卷——UID 号面上腾出来了，
        #      但 _allocate_uid 是确定性的，同一会话 id 重建还会拿回同一个号
        # 例：删 cid=6f1d... → /data/6f1d... 和 /data/.dataagent-staging/6f1d... 都没了，注册表少一条
        registry = self._load_registry(container)
        result = container.exec_run(
            [
                "rm",
                "-rf",
                "--",
                f"{SANDBOX_DATA_ROOT}/{conversation_id}",
                posixpath.join(SANDBOX_STAGING_ROOT, str(conversation_id)),
            ],
            user="0",
            privileged=True,
            workdir=SANDBOX_DATA_ROOT,
        )
        if result.exit_code != 0:
            raw_output = result.output or b""
            detail = (
                raw_output.decode("utf-8", errors="replace")
                if isinstance(raw_output, bytes)
                else str(raw_output)
            ).strip()
            raise OSError(detail or "删除对话沙箱失败")
        registry.conversations.pop(str(conversation_id), None)
        self._write_registry(container, registry)

    @contextmanager
    def _open_archive(
        self,
        container: Container,
        path: str,
        *,
        block_size: int = 1024 * 1024,
        drain: bool = True,
    ) -> Generator[tarfile.TarFile]:
        """流式打开容器中的 archive。"""
        # 被谁调：_read_file（drain=True，真读文件内容）和 _inspect_path（drain=False，
        #         只看首条元数据）——本文件所有"读"的两个入口
        # 参数：
        #   container: Container
        #   path: str —— 容器内绝对路径
        #   block_size: int —— 每次从响应读的字节块大小；探测用小块，读内容用 1MB 大块
        #   drain: bool —— True 读到底再回池（适合真下载）；False 拿到首条就 abort 连接
        # 返回：yield tarfile.TarFile（contextmanager，with 块里流式遍历条目）
        # 怎么做：自己发 archive 请求拿到 response → res.raw.stream 出字节块 → _IteratorReader 垫成文件流
        #        → BufferedReader 合并小块读 → tarfile.open(mode="r|*") 流式解析（不 seek）
        # 例：_read_file 用它取首个条目并 extractfile；_inspect_path 只看首条的 uid/类型
        #
        # 不用 container.get_archive()：它把 response 封在 generator 里，调用方拿不到；
        # 半途退出（只取首条 tar 条目）时 generator.close() 只结束迭代，urllib3 的
        # stream() 没有 try/finally，连接既不回池也不关闭 —— SSH 下每条连接占一个
        # paramiko channel，攒到 sshd MaxSessions（默认 10）就是 ChannelException
        #
        # 善终分两路（读到底回池 / 只取首条 abort），选错哪路都慢：
        #   drain=True（_read_file）：文件本来就要全量读，读到底（read 返回 b""）
        #     再 release_conn 回池，下次归档 IO 直接复用这条连接
        #   drain=False（_inspect_path）：探测目录时 Docker 会把整个目录打成 tar
        #     传回来——workspace 里放着几 MB 报告和图时就是十几 MB，读到底要 30 秒；
        #     拿到首条元数据后直接 raw.close() 把连接 abort 掉，服务端收到断开就停止发送
        #
        # completed 管的是第三种情况：with 块里抛异常（目录快照超预算主动放弃）。
        # 这时剩下的可能是上 GB 的内容，就算 drain=True 也不能读到底——读下去就是把
        # 整包拉完。只有 with 块正常走完才算"读完"，才允许放回池
        api = container.client.api
        res = api._get(
            api._url("/containers/{0}/archive", container.id),
            params={"path": path},
            stream=True,
            headers={"Accept-Encoding": "identity"},
        )
        raw_reader: _IteratorReader | None = None
        buffered_reader: io.BufferedReader | None = None
        # with 块正常走完才值得"读到底"：半路抛异常（比如扫描超预算主动放弃）时
        # 剩下的可能是上 GB 的目录内容，读下去就是把整包拉完，必须直接 abort
        completed = False
        try:
            api._raise_for_status(res)
            chunks = res.raw.stream(block_size, decode_content=False)
            # 再包一层 BufferedReader：tarfile 会做大量小块读，逐块问 Docker 太慢
            raw_reader = _IteratorReader(chunks)
            buffered_reader = io.BufferedReader(raw_reader)
            # "r|*" = 流式模式，不 seek；只有流式模式才能配迭代器读
            with tarfile.open(fileobj=buffered_reader, mode="r|*") as archive:
                yield archive
            completed = True
        finally:
            if buffered_reader is not None:
                buffered_reader.close()
            if drain and completed:
                # 读到底（read 返回 b"" 就是 EOF）→ release_conn 回池复用；
                # 读失败 → res.close() 整条关掉，状态不明的连接绝不能放回池
                try:
                    while res.raw.read(65536):
                        pass
                    res.raw.release_conn()
                except Exception:
                    res.close()
            else:
                # 只看首条元数据的探测：直接 abort，传输立刻停止。
                # 不能调 res.close()：requests 的 close 只关底层连接，随后仍会 release_conn，
                # 把这条"tar 只传了一半"的连接原样放回池——下个请求取到它就是
                # RemoteDisconnected 或 ConnectionError(22, 'Invalid argument')。
                # 也不能"关了再 release 还槽位"：池子收到的是已关闭的连接，下次取出时
                # socket 句柄已经被系统回收，write 直接 OSError(22)，比不还更糟。
                # 正确做法就是只关不还：连接没人引用自然销毁，池里空一格，
                # 下次 urlopen 发现池空会新建一条，不复用半截连接
                res.raw.close()

    def _inspect_path(self, container: Container, path: str) -> tarfile.TarInfo | None:
        """读取容器路径的首个归档条目（只读 tar 头部，不传文件内容）。"""
        # 被谁调：ensure_workspace、_validate_target、_existing_workspace_uid、_accessible_file、
        #        upload_file 回读校验——所有"问容器这个路径是什么"的地方；一次路径校验会逐段调多次
        # 参数：container、path —— 容器内绝对路径
        # 返回：tarfile.TarInfo（archive 首条目）或 None（容器里没有该路径，docker NotFound 被转成 None）
        # 怎么做：复用 _open_archive，drain=False——64KB 小块流式读，tarfile 只需要
        #        头部 512B（+长文件名头）就能给出首条；拿到首条立即返回，
        #        finally 里 abort 连接，目录里剩下的几 MB 内容一个字节都不传
        # 薄方法：一次探测 + 异常转译
        try:
            with self._open_archive(
                container, path, block_size=64 * 1024, drain=False
            ) as archive:
                return next(iter(archive), None)
        except NotFound:
            return None

    def _read_file(
        self,
        container: Container,
        path: str,
        max_bytes: int,
    ) -> tuple[bytes, tarfile.TarInfo]:
        """从容器读取一个限长普通文件。"""
        # 被谁调：download_file（读会话文件）和 _load_registry（读 UID 注册表）两个入口
        # 参数：
        #   container、path —— 同 _inspect_path
        #   max_bytes: int —— 该文件允许的最大字节数；下载时传用户配额 _max_file_bytes，
        #                     读注册表时固定 4MB
        # 返回：(bytes 文件内容, tarfile.TarInfo 条目元数据)——调用方要拿 TarInfo 的 uid/gid 做属主校验
        # 怎么做：_open_archive 取首条目 → 必须 isreg（普通文件）→ 超限抛 SandboxFileTooLargeError
        #        → extractfile(member).read() 一次性读进内存
        # 例：读 1MB 的 a.csv → (1048576 字节的 bytes, TarInfo(uid=100001))
        with self._open_archive(container, path) as archive:
            member = next(iter(archive), None)
            if member is None or not member.isreg():
                raise FileNotFoundError(path)
            if member.size > max_bytes:
                raise SandboxFileTooLargeError(
                    detail=f"文件大小超出限制: {member.size} > {max_bytes}"
                )
            extracted = archive.extractfile(member)
            if extracted is None:
                raise FileNotFoundError(path)
            content = extracted.read()
            return content, member

    def _put(
        self,
        container: Container,
        base_path: str,
        directories: list[tuple[str, int, int, int]],
        files: list[tuple[str, int, int, int, BinaryIO, int]],
    ) -> None:
        """构造受控 tar 并写入容器。"""
        # 被谁调：建目录（ensure_workspace）、写文件（upload_file）、落注册表（_write_registry）——
        #        本文件所有"写"的唯一出口
        # 参数：
        #   container: Container
        #   base_path: str —— tar 解开的基准目录
        #   directories: list[tuple[str, int, int, int]] —— (相对名, uid, gid, mode)，要建的目录
        #   files: list[tuple[str, int, int, int, BinaryIO, int]] —— (相对名, uid, gid, mode, 内容流, 字节数)
        # 返回：None；put_archive 返回 False 抛 OSError
        # 怎么做：SpooledTemporaryFile（超 8MB 自动落磁盘）里打 tar：目录条目名字补尾 /、类型 DIRTYPE；
        #        文件条目写 size 并 addfile(info, content)；uid/gid/mode 全写死在 tar 头里——
        #        这正是"属主可控"的来源；打完 seek(0) 交给 container.put_archive
        # 例：directories=[("6f1d...",100001,100001,0o750)] → 容器里多一个属主 100001 的目录
        # 不用 docker cp 的原因：cp 拿不到属主/权限控制，也不能一次写多个条目；
        # 自己打 tar 可以把 uid/gid/mode/mtime 全部写死在 tar 头里，落地即可信
        with tempfile.SpooledTemporaryFile(max_size=_ARCHIVE_SPOOL_BYTES) as buffer:
            with tarfile.open(fileobj=buffer, mode="w") as archive:
                for name, owner_uid, owner_gid, mode in directories:
                    info = tarfile.TarInfo(name=name.rstrip("/") + "/")
                    info.mtime = int(time.time())
                    info.type = tarfile.DIRTYPE
                    info.mode = mode
                    info.uid = owner_uid
                    info.gid = owner_gid
                    archive.addfile(info)
                for name, owner_uid, owner_gid, mode, content, size in files:
                    info = tarfile.TarInfo(name=name)
                    info.mtime = int(time.time())
                    info.size = size
                    info.mode = mode
                    info.uid = owner_uid
                    info.gid = owner_gid
                    archive.addfile(info, content)
            buffer.seek(0)
            if not container.put_archive(base_path, buffer):
                raise OSError(f"写入 Docker 归档失败: {base_path}")
        # 写过就作废这个容器的读缓存：注册表和目录快照都已经跟卷对不上了
        self._invalidate_cache(container.id)

    def _invalidate_cache(self, container_id: str) -> None:
        """丢弃某个容器的注册表缓存与工作区快照。"""
        # 被谁调：_put 写完一条归档后调——本文件所有写都经过 _put，所以这里是唯一的失效点
        # 参数：container_id: str —— 写的是哪个容器
        # 返回：None
        # 怎么做：删注册表那一项 + 删该容器名下所有会话快照，全在锁内完成
        # 例：上传 q3.csv 后，下一次 is_downloadable_file 会重新扫一遍目录，能看到新文件
        # 不失效的后果：刚写完就点下载 → 快照里没有这个文件 → 判成"不可下载"
        with self._cache_lock:
            self._registry_cache.pop(container_id, None)
            for key in [k for k in self._workspace_cache if k[0] == container_id]:
                self._workspace_cache.pop(key, None)

    def _write_registry(self, container: Container, registry: _UidRegistry) -> None:
        """将 UID 注册表持久化到用户数据卷。"""
        # 被谁调：ensure_workspace（新会话登记 UID）、delete_conversation（移除会话）、
        #        _load_registry（卷上没注册表时初始化空表）——注册表每次变更都靠它落卷
        # 参数：
        #   container: Container
        #   registry: _UidRegistry —— 待持久化的注册表对象（调用方刚改过它的 conversations dict）
        # 返回：None
        # 怎么做：json.dumps 带 version 字段、紧凑分隔符、键排序（保证字节级可 diff）
        #        → BytesIO 包成单文件条目，root 属主 0600，经 _put 写到 /data/.dataagent-uids.json
        # 例：{"version":3,"conversations":{"6f1d...":100001}} 一共几十字节
        content = json.dumps(
            {
                "version": _UID_REGISTRY_VERSION,
                "conversations": registry.conversations,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        self._put(
            container,
            SANDBOX_DATA_ROOT,
            [],
            [
                (
                    PurePosixPath(_SANDBOX_UID_REGISTRY).name,
                    0,
                    0,
                    0o600,
                    io.BytesIO(content),
                    len(content),
                )
            ],
        )

    @staticmethod
    def _validate_registry(registry: _UidRegistry) -> None:
        """校验用户卷内的会话 UID 唯一且处于允许范围。"""
        # 被谁调：只被 _load_registry 调——读到注册表后先验再信，是注册表信任链的最后一环
        # 参数：
        #   registry: _UidRegistry —— 从卷里解析出来的注册表
        # 返回：None；出现重复 UID 或越界 UID 抛 RuntimeError
        # 怎么做：值列表 len 和 set len 比对查重复；逐个查是否落在 [_MIN_SANDBOX_UID, _MAX_SANDBOX_UID] 区间
        # 例：两个会话都是 100001 → RuntimeError("沙箱 UID 注册表包含重复的 UID")
        values = list(registry.conversations.values())
        if len(values) != len(set(values)):
            raise RuntimeError("沙箱 UID 注册表包含重复的 UID")
        if any(uid < _MIN_SANDBOX_UID or uid > _MAX_SANDBOX_UID for uid in values):
            raise RuntimeError("沙箱 UID 注册表包含无效的 UID")

    def _load_registry(self, container: Container) -> _UidRegistry:
        """读取 UID 注册表并校验格式及文件属主。"""
        # 被谁调：upload_file / download_file / delete_conversation / ensure_workspace / _accessible_file
        #        的公共第一步——每次文件操作先读它，全局注册表只有这一处读入口
        # 参数：
        #   container: Container
        # 返回：_UidRegistry（conversations: 会话 id 标准字符串 → UID）；卷上没有注册表时返回空表并落盘
        # 怎么做（读出来 → 逐层验 → 归一化）：
        #   1. _read_file 读 .dataagent-uids.json，限长 4MB（注册表行数=会话数，不该大）
        #   2. NotFound/FileNotFoundError → 新建空表并 _write_registry 写回，返回
        #   3. 文件属主必须是 root（member.uid==0），否则 RuntimeError——0600 的 root 文件
        #      属主变了就是有人动过卷
        #   4. version 不等于 _UID_REGISTRY_VERSION 抛 RuntimeError；conversations 不是 dict 抛 TypeError
        #   5. 键过 str(UUID(key)) 归一化、值转 int，再交给 _validate_registry 验唯一与区间
        # 例：卷里 {"version":3,"conversations":{...}} → _UidRegistry(conversations={"6f1d...":100001})
        # ── ① 缓存命中直接返回：注册表在一次打开会话里会被问几十遍（每个产物一次），
        #    每次真读都是 0.7s 的 SSH 往返；写路径（_put）会清缓存，所以不会读到旧的
        now = time.monotonic()
        with self._cache_lock:
            cached = self._registry_cache.get(container.id)
            if cached is not None and cached[0] > now:
                return cached[1]
        try:
            content, member = self._read_file(
                container,
                _SANDBOX_UID_REGISTRY,
                4 * 1024 * 1024,
            )
        except (NotFound, FileNotFoundError):
            registry = _UidRegistry(conversations={})
            self._write_registry(container, registry)
            return registry
        if member.uid != 0:
            raise RuntimeError("沙箱 UID 注册表文件拥有者无效")
        payload = json.loads(content)
        if payload.get("version") != _UID_REGISTRY_VERSION:
            raise RuntimeError("不支持的沙箱 UID 注册表版本")
        raw_conversations = payload.get("conversations")
        if not isinstance(raw_conversations, dict):
            raise TypeError("沙箱 UID 注册表格式无效")
        registry = _UidRegistry(
            conversations={
                str(UUID(key)): int(value) for key, value in raw_conversations.items()
            },
        )
        self._validate_registry(registry)
        with self._cache_lock:
            self._registry_cache[container.id] = (
                time.monotonic() + _WORKSPACE_SNAPSHOT_TTL_SECONDS,
                registry,
            )
        return registry

    @staticmethod
    def _allocate_uid(seed: bytes, used_uids: set[int]) -> int:
        """根据稳定种子确定性分配未使用的 Linux UID。"""
        # 被谁调：只被 ensure_workspace 调，且仅当注册表里还没有该会话的记录
        # 参数：
        #   seed: bytes —— conversation_id.bytes，16 字节，UID 的"命运种子"
        #   used_uids: set[int] —— 注册表里已占用的全部 UID
        # 返回：int，[_MIN_SANDBOX_UID, _MAX_SANDBOX_UID] 内未被占用的 UID；全占用抛 RuntimeError
        # 怎么做：blake2s(seed + attempt 的 8 字节大端) 取前 8 字节映射进区间，attempt 从 0 递增
        #        直到候选不在 used_uids 里——确定性是关键：同一个会话永远先算出同一个候选，
        #        所以容器删了重建 UID 不变，旧文件属主依然对得上
        # 例：seed=6f1d... → attempt=0 算出 100237 且没人占用 → 返回 100237
        # 种子是 conversation_id 的 16 字节，attempt 是碰撞次数：
        # 同一个会话永远先落到同一个 UID，冲突了才换，注册表因此能长期稳定
        uid_range = _MAX_SANDBOX_UID - _MIN_SANDBOX_UID + 1
        for attempt in range(uid_range):
            digest = hashlib.blake2s(seed + attempt.to_bytes(8, "big")).digest()
            candidate = _MIN_SANDBOX_UID + int.from_bytes(digest[:8], "big") % uid_range
            if candidate not in used_uids:
                return candidate
        raise RuntimeError("沙箱 UID 分配范围已耗尽")

    def _validate_target(
        self,
        container: Container,
        conversation_id: UUID,
        conversation_uid: int,
        relative_path: str,
    ) -> tuple[list[tuple[str, int, int, int]], int]:
        """【直接解读】校验文件路径并返回待创建目录和被替换大小。"""
        # 被谁调：upload_file（写前）、download_file（读前）、_accessible_file（探测，异常吞成 None）——
        #        所有碰 relative_path 的操作都要先过它
        # 参数：
        #   container / conversation_id —— 同 ensure_workspace
        #   conversation_uid: int —— 会话 UID，路径上每一段都要跟它对
        #   relative_path: str —— 相对工作区根的路径，如 "reports/2026/q3.csv"
        # 返回：(待创建目录列表 [(相对名, uid, gid, mode)], 被替换文件的旧大小)；目标不存在时旧大小为 0
        # 怎么做（逐段 inspect，不信 path 字符串本身）：
        #   1. 工作区根 /data/<id> 必须是目录且 uid/gid 都等于会话 UID，否则 OSError
        #   2. parts[:-1] 从根往下逐段 _inspect_path：不存在的记进 directories（0750 会话属主），
        #      留给 _put 建；存在就必须 isdir 且属主正确，否则 SandboxPathError——
        #      软链不是 dir，天然过不了类型检查
        #   3. 目标本身单独查：不存在返回 (directories, 0)；存在必须 isreg 且属主正确，返回其 size
        # 例：reports/2026/q3.csv，reports 已在、2026 没有 → directories=[("2026",...)]，替换大小 0
        # 逐段 inspect 而不是信 path：容器里可能有人把目录换成指向别处的软链，
        # 每一段都要求 isdir + 属主正确，软链天然过不了 isdir 之外的类型检查
        workspace = f"{SANDBOX_DATA_ROOT}/{conversation_id}"
        root_info = self._inspect_path(container, workspace)
        if (
            root_info is None
            or not root_info.isdir()
            or root_info.uid != conversation_uid
            or root_info.gid != conversation_uid
        ):
            raise OSError("对话工作区无效")

        parts = PurePosixPath(relative_path).parts
        directories: list[tuple[str, int, int, int]] = []
        current_path = workspace
        for index, component in enumerate(parts[:-1], start=1):
            current_path = posixpath.join(current_path, component)
            info = self._inspect_path(container, current_path)
            if info is None:
                directories.append(
                    ("/".join(parts[:index]), conversation_uid, conversation_uid, 0o750)
                )
                continue
            if (
                not info.isdir()
                or info.uid != conversation_uid
                or info.gid != conversation_uid
            ):
                raise SandboxPathError(detail=relative_path)

        target_info = self._inspect_path(
            container, posixpath.join(workspace, relative_path)
        )
        if target_info is None:
            return directories, 0
        if (
            not target_info.isreg()
            or target_info.uid != conversation_uid
            or target_info.gid != conversation_uid
        ):
            raise SandboxPathError(detail=relative_path)
        return directories, target_info.size

    def _existing_workspace_uid(
        self,
        container: Container,
        conversation_id: UUID,
        registry: _UidRegistry,
    ) -> int | None:
        """返回已存在且与注册表一致的 Conversation UID。"""
        # 被谁调：download_file 和 _accessible_file 用它区分"会话没建过工作区"和"工作区正常"；
        #        ensure_workspace 不用它——那个负责建
        # 参数：
        #   container: Container
        #   conversation_id: UUID
        #   registry: _UidRegistry —— 调用方已读好的注册表，本方法不再读卷上的注册表文件
        # 返回：int 会话 UID（注册表有记录且容器里 /data/<id> 是该 UID 的目录），
        #      或 None（没记录 / 目录没了 / 属主被改）
        # 怎么做：先查 registry.conversations，没有直接返回 None（不碰容器）；
        #        再 _inspect_path 验根目录存在、isdir、uid/gid 匹配；任何一条不满足返回 None
        # 例：注册表记着 100001 但容器里目录被删 → None → 上层报 FileNotFoundError
        conversation_uid = registry.conversations.get(str(conversation_id))
        if conversation_uid is None:
            return None
        root = self._inspect_path(container, f"{SANDBOX_DATA_ROOT}/{conversation_id}")
        if (
            root is None
            or not root.isdir()
            or root.uid != conversation_uid
            or root.gid != conversation_uid
        ):
            return None
        return conversation_uid

    def _workspace_snapshot(
        self,
        container: Container,
        conversation_id: UUID,
    ) -> tuple[tarfile.TarInfo | None, dict[str, tarfile.TarInfo]]:
        """一次归档请求读出工作区根条目和全部成员。"""
        # 被谁调：_accessible_file——每次产物校验都要"根目录是不是会话的、这个文件在不在"，
        #        在本方法出现之前这两个问题要花 5 次归档请求，现在 1 次全拿到
        # 参数：
        #   container: Container
        #   conversation_id: UUID —— 决定工作区路径 /data/<id>
        # 返回：(根目录 TarInfo 或 None, {相对工作区的路径: TarInfo})
        # 怎么做：短 TTL 缓存命中直接返回；未命中就 drain=True 全量读一次目录 tar，
        #        首条就是目录自身（根），其余成员按去掉 "/data/<id>/" 前缀存进字典
        # 例：167 个文件的会话 → 2.0 秒读回 167 条 TarInfo，之后 43 个产物校验全是内存查表
        # 为什么值得全量读：目录 tar 的首块要 0.7s 才到，但整包也只要 2s——
        # 单个产物 5 次探测要 3.5s，产物一多就反过来了；43 个产物从 150s 降到 2s
        key = (container.id, str(conversation_id))
        now = time.monotonic()
        with self._cache_lock:
            cached = self._workspace_cache.get(key)
            if cached is not None and cached[0] > now:
                return cached[1], cached[2]
        workspace = posixpath.join(SANDBOX_DATA_ROOT, str(conversation_id))
        root: tarfile.TarInfo | None = None
        members: dict[str, tarfile.TarInfo] = {}
        scanned_bytes = 0
        with self._open_archive(container, workspace) as archive:
            for member in archive:
                if root is None:
                    # tar 的第一条就是被打包目录自身，省掉单独探测根目录的那一次请求
                    root = member
                    # 成员名是相对被打包目录的父目录算的（"<会话 id>/output/a.csv"），
                    # 前缀从根条目名推，不写死 /data/<id>/，免得跟着 docker 版本变
                    prefix = member.name.rstrip("/") + "/"
                    continue
                if not member.name.startswith(prefix):
                    continue
                members[member.name[len(prefix) :]] = member
                # 累加的是文件内容字节，不是条目数：几百个视频也能一秒钟到预算
                scanned_bytes += member.size
                if scanned_bytes > _WORKSPACE_SNAPSHOT_MAX_BYTES:
                    raise _WorkspaceScanTooLarge(str(conversation_id))
        with self._cache_lock:
            self._workspace_cache[key] = (
                time.monotonic() + _WORKSPACE_SNAPSHOT_TTL_SECONDS,
                root,
                members,
            )
        return root, members

    def _accessible_file(
        self,
        container: Container,
        conversation_id: UUID,
        relative_path: str,
    ) -> tarfile.TarInfo | None:
        """读取当前会话可访问的普通文件条目。"""
        # 被谁调：只被 is_downloadable_file 调（打开会话时为每个产物指令问一次）
        # 参数：
        #   container / conversation_id / relative_path —— 同 is_downloadable_file
        # 返回：tarfile.TarInfo（可下载的普通文件条目）或 None（任何一环不满足）
        # 怎么做（顺序全在内存里查，容器 IO 只剩一次目录快照）：
        #   1. _load_registry 拿会话 UID（有缓存），没记录直接 None
        #   2. _workspace_snapshot 拿根条目 + 全部成员（有缓存）
        #   3. 根必须是目录且 uid/gid 都是会话 UID
        #   4. 目标路径的每一段中间目录都必须在快照里且是目录、属主对（软链不是目录，天然过不去）
        #   5. 目标必须是普通文件且 uid/gid 都是会话 UID
        # 例：output/q3.csv 属主 100001 → TarInfo；路径里混了软链 → None
        registry = self._load_registry(container)
        conversation_uid = registry.conversations.get(str(conversation_id))
        if conversation_uid is None:
            return None
        try:
            root, members = self._workspace_snapshot(container, conversation_id)
        except _WorkspaceScanTooLarge:
            # 工作区大到不适合整包扫（视频、模型权重、上 GB 的 csv），
            # 退回"只问这一个路径"的逐段探测：慢，但不会把整包拉下来
            return self._probe_file(
                container, conversation_id, conversation_uid, relative_path
            )
        except (NotFound, SandboxPathError):
            return None
        if (
            root is None
            or not root.isdir()
            or root.uid != conversation_uid
            or root.gid != conversation_uid
        ):
            return None
        parts = PurePosixPath(relative_path).parts
        # 中间目录逐段过一遍：容器里有人把目录换成指向别处的软链时，
        # 软链条目的 isdir() 是 False，这一关就把它挡住了
        for index in range(1, len(parts)):
            info = members.get("/".join(parts[:index]))
            if (
                info is None
                or not info.isdir()
                or info.uid != conversation_uid
                or info.gid != conversation_uid
            ):
                return None
        target = members.get(relative_path)
        if (
            target is not None
            and target.isreg()
            and target.uid == conversation_uid
            and target.gid == conversation_uid
        ):
            return target
        return None

    def _probe_file(
        self,
        container: Container,
        conversation_id: UUID,
        conversation_uid: int,
        relative_path: str,
    ) -> tarfile.TarInfo | None:
        """逐个路径探测目标文件（工作区过大时的退路）。"""
        # 被谁调：只被 _accessible_file 调，且只在目录快照超预算时走这里
        # 参数：
        #   container / conversation_id —— 同 _accessible_file
        #   conversation_uid: int —— 已从注册表拿到的会话 UID
        #   relative_path: str —— 要问的目标路径
        # 返回：tarfile.TarInfo 或 None
        # 怎么做：_validate_target 逐段验（异常吞成 None）→ 再探一次目标文件确认是普通文件且属主对
        # 例：上 GB 的工作区 → 不扫全目录，只问 output/q3.csv 这一个路径，约 1.5 秒
        try:
            self._validate_target(
                container,
                conversation_id,
                conversation_uid,
                relative_path,
            )
        except (SandboxPathError, OSError):
            return None
        target = self._inspect_path(
            container,
            posixpath.join(SANDBOX_DATA_ROOT, str(conversation_id), relative_path),
        )
        if (
            target is not None
            and target.isreg()
            and target.uid == conversation_uid
            and target.gid == conversation_uid
        ):
            return target
        return None
