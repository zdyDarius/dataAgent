"""DeepAgents Docker 沙箱 Backend。"""

import asyncio
import base64
import io
import json
import posixpath
import secrets
import shlex
import tarfile
import threading
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import replace
from typing import BinaryIO, TypeVar
from uuid import UUID

from deepagents.backends.protocol import (
    FILE_NOT_FOUND,
    INVALID_PATH,
    IS_DIRECTORY,
    EditResult,
    ExecuteResponse,
    FileDownloadResponse,
    FileUploadResponse,
    ReadResult,
    WriteResult,
)
from deepagents.backends.sandbox import BaseSandbox
from docker.errors import APIError, NotFound
from docker.models.containers import Container
from loguru import logger

from app.sandbox import constants
from app.sandbox.docker_stream import close_exec_stream
from app.sandbox.errors import SandboxPathError
from app.sandbox.ownership import SandboxOwnership
from app.sandbox.paths import (
    SANDBOX_DATA_ROOT,
    SANDBOX_STAGING_ROOT,
    conversation_workspace_path,
    resolve_sandbox_path,
)
from app.sandbox.scripts import (
    _COMMIT_UPLOAD_SCRIPT,
    _LARGE_EDIT_SCRIPT,
)
from app.sandbox.shell_runner import DockerShellJobRunner, ShellResult

_ResultT = TypeVar("_ResultT")
# 与 shell_runner 保持一致的内联上限：超出就头尾拼接 + 标记
_INLINE_OUTPUT_BYTES = 80_000
_OUTPUT_TRUNCATION_MARKER = b"\n...[middle output truncated]...\n"


class DockerSandboxBackend(BaseSandbox):
    """在一个用户容器中执行受 Conversation 隔离的操作。

    继承 deepagents 的 BaseSandbox，把"读写文件 / 执行命令"映射到 Docker exec。
    每个实例绑定一个 (user_id, conversation_id)：容器按用户共享，工作目录按会话隔离，
    文件属主按会话 UID 隔离。
    """

    def __init__(
        self,
        user_id: int,
        conversation_id: UUID,
        conversation_uid: int | None,
        ownership: SandboxOwnership,
        touch: Callable[[], None],
        get_running_container: Callable[[threading.Event | None], Container],
    ) -> None:
        """初始化会话级 Docker 沙箱后端。"""
        # 被谁调：DockerSandboxManager._build_backend 是唯一构造点——get_backend（要执行）和
        #           graph_backend（只建对象）各调一次；AgentManager.create_planner 每次会话执行触发一次
        # 参数：
        #   user_id: int —— 容器归属用户。容器按用户共享，所以它不进工作区路径
        #   conversation_id: UUID —— 会话 ID，决定工作区 /data/<conversation_id>
        #   conversation_uid: int | None —— 会话专属执行 UID（也当 GID 用）；None 表示还没分配，
        #           只建对象不碰容器（建图阶段传 None）
        #   ownership: SandboxOwnership —— Redis 租约协调器，与 manager 共用同一个实例
        #   touch: Callable[[], None] —— 无参回调，manager 传 lambda: self._touch_user(user_id)，
        #           每次操作结束刷新用户活动时间
        #   get_running_container: Callable[[threading.Event | None], Container] —— 收取消事件，
        #           转调 runtime_pool.get_running(user_id, cancel_event)，负责启动/复用容器
        # 返回：None
        # 怎么做（按用途分五组属性，后面所有方法都读它们）：
        #   路径：_workspace_dir=/data/<conversation_id>；_staging_dir=staging 根/<会话>/<uid>
        #   身份与权限：_execution_uid/_execution_gid（同值）、_file_mode 600、_directory_mode 700、_umask 077
        #   上限：_internal_command_timeout_seconds（60 秒）、_max_file_bytes（50MB）
        #   协调：_ownership 进租约、_touch 刷新活动、_get_running_container 取容器
        #   线程本地：_operation_local 存 container 和 cancel_event，一次操作可能落在线程池任意线程
        #   最后建 _shell_jobs = DockerShellJobRunner(self)：Shell Job 通过它复用本后端的租约与容器
        # 例：get_backend(7, 9f2c…, uid=100321) → workspace=/data/9f2c…、
        #      staging=/data/.dataagent-staging/9f2c…/100321；graph_backend 传 uid=None，
        #      staging 末尾是字符串 "None"，但此时不会真执行（_operation 会因缺 UID 报错）
        self._user_id = user_id
        self._conversation_id = conversation_id
        self._workspace_dir = conversation_workspace_path(conversation_id)
        self._execution_uid = conversation_uid
        self._execution_gid = conversation_uid
        # 文件 600、目录 700、umask 077：三个一起保证新建的文件默认不给同组和其他人
        self._file_mode = 0o600
        self._directory_mode = 0o700
        self._umask = 0o077
        self._internal_command_timeout_seconds = (
            constants.INTERNAL_COMMAND_TIMEOUT_SECONDS
        )
        # 暂存目录按 会话/UID 两级分开，属主 root、权限 700：
        # 上传先落这里（Docker put_archive 只能以 root 写），再由受控脚本 chown 搬进工作区
        self._staging_dir = posixpath.join(
            SANDBOX_STAGING_ROOT,
            str(conversation_id),
            str(self._execution_uid),
        )
        self._max_file_bytes = constants.MAX_FILE_BYTES
        self._ownership = ownership
        self._touch = touch
        self._get_running_container = get_running_container
        # 容器对象和取消事件都放线程本地：一次操作可能跑在线程池的任意线程上，
        # 放实例属性会被并发请求互相覆盖
        self._operation_local = threading.local()
        self._shell_jobs = DockerShellJobRunner(self)

    @property
    def id(self) -> str:
        """获取沙箱后端唯一标识。"""
        # 被谁调：deepagents 的 BackendProtocol 实现要求，框架在日志、工具描述和多后端前缀路由时读取；
        #           本项目代码不主动调
        # 参数：无（属性，无入参）
        # 返回：str —— "docker:<user_id>:<conversation_id>"，同一会话恒定
        # 怎么做：直接插值三个字段，刻意不含容器 ID：容器会停止、重建，后端标识不能跟着变，
        #         否则同一个会话的前缀路由会失效
        # 例：user_id=7、conversation_id=9f2c-… → "docker:7:9f2c-…"
        return f"docker:{self._user_id}:{self._conversation_id}"

    @property
    def workspace_dir(self) -> str:
        """获取会话在容器中的实际工作目录。"""
        # 被谁调：所有需要"容器内路径基准"的地方——_execute_unlocked（workdir、六个环境变量）、
        #           _read_limited_file_bytes_unlocked、_put_archive、_edit_file、download_files，
        #           以及 DockerShellJobRunner._paths / _run_unlocked（payload 里的 workspace）
        # 参数：无（属性）
        # 返回：str —— 容器内绝对路径 /data/<conversation_id>，不带结尾斜杠
        # 怎么做：返回构造期算好的 _workspace_dir，不重新拼——同一实例内所有子路径（.home、.tmp、
        #         日志目录）都基于它，重算就可能和已建的目录对不上
        # 例：日志路径 = workspace_dir + "/large_tool_results/shell_jobs/job_1a2b.log"
        return self._workspace_dir

    def execute(
        self,
        command: str,
        *,
        timeout: int | None = None,
    ) -> ExecuteResponse:
        """在用户容器的当前会话目录中执行命令。"""
        # 被谁调：入口是模型调 execute 工具 → deepagents 中间件 → BaseSandbox 协议 → 本方法；
        #           内部还有两条：_edit_file 跑 _LARGE_EDIT_SCRIPT、aexecute 经 _run_async 转调。每次命令一次
        # 参数：
        #   command: str —— 原样交给 /bin/sh -lc，可含管道、重定向、引号、中文
        #   timeout: int | None —— 秒；None 或 <=0 时用内部上限 60 秒，给了正数也取 min(timeout, 60)
        # 返回：ExecuteResponse —— output（已截断的文本）、exit_code（None 表示拿不到）、truncated
        # 怎么做：本方法只做一件事：进 self._operation() 拿租约和容器，再调 _execute_unlocked；
        #         租约在 yield 期间有效，容器池不会把正在用的容器停掉或删掉
        # 例：execute("python3 -c 'print(1)'") → output="1\n"、exit_code=0、truncated=False
        with self._operation():
            return self._execute_unlocked(command, timeout=timeout)

    async def aexecute(
        self,
        command: str,
        *,
        timeout: int | None = None,
    ) -> ExecuteResponse:
        """异步执行命令并支持取消容量等待。

        同步方法丢线程池执行，同时把 cancel_event 传给容器池：池子满时正在等别人腾位置，
        客户端断开（任务被 cancel）就该立刻放弃等待，别占着线程
        """
        # 被谁调：deepagents 的异步执行入口（BaseSandbox.aexecute）；模型工具走的是 run_shell，
        #           这里给框架内部和测试的异步调用用。每次调用一次
        # 参数：command / timeout —— 含义同 execute，直接透传
        # 返回：ExecuteResponse（await 之后）
        # 怎么做：_run_async 把同步 execute 丢线程池；线程运行时把 cancel_event 写进线程本地，
        #         _operation 取容器时会读它交给容器池——池子满正在排队时，任务被取消就立刻放弃等待
        # 例：并发第 9 个用户等别人腾容器，客户端断开 → cancel_event 置位 → 不再占着线程等锁
        return await self._run_async(lambda: self.execute(command, timeout=timeout))

    async def run_shell(self, command: str) -> ShellResult:
        """等待 Shell 完成，管理任务清理，并为截断输出返回完整日志路径。

        keep_log 只在输出被内联截断时为真：模型拿到的是一段残缺内容 + 一个路径，
        需要它自己再 read 那段。没截断就删日志，不然每次执行都在卷里留一份
        """
        # 被谁调：app/assistant/agents/tools/shell.py 的 create_shell_tool 里 await backend.run_shell(command)，
        #           由模型调用 shell 工具触发；一次工具调用一次
        # 参数：command: str —— 模型给的整条命令，允许几分钟的长任务（不走 60 秒的 execute 通道）
        # 返回：ShellResult —— status/exit_code/output/output_inline_truncated/output_truncated/error/output_path；
        #       output_path 只在输出被内联截断时非 None，指向可翻页的日志
        # 怎么做：
        #   1. job_id = job_ + 8 位 hex，做日志名和控制文件名
        #   2. await _shell_jobs.arun(job_id, command)：内部 run() 进 _operation 拿租约，再 _run_unlocked 起包装进程
        #   3. keep_log = output_inline_truncated；为真时用 dataclasses.replace 把 output_path 指到
        #      workspace/large_tool_results/shell_jobs/<job_id>.log（与 shell_runner._paths 算的同一路径）
        #   4. finally 一定 acleanup：删控制文件，未截断连日志一起删；清理失败只记日志，不影响已拿到的结果
        # 例：命令吐 300KB → output≈80KB（40KB 头 + 截断标记 + 40KB 尾）、output_path 有值；
        #      吐 2KB → output 完整、output_path=None，日志已被删掉
        job_id = f"job_{secrets.token_hex(4)}"
        keep_log = False
        try:
            result = await self._shell_jobs.arun(job_id, command)
            keep_log = result.output_inline_truncated
            if keep_log:
                result = replace(
                    result,
                    output_path=f"{self.workspace_dir}/large_tool_results/shell_jobs/{job_id}.log",
                )
            return result
        finally:
            try:
                await self._shell_jobs.acleanup(job_id, remove_log=not keep_log)
            except Exception:  # noqa: BLE001
                logger.exception("清理 Shell 临时文件失败: job_id={}", job_id)

    def read(self, file_path: str, offset: int = 0, limit: int = 2000) -> ReadResult:
        """读取当前会话文件。"""
        # 被谁调：模型调 read_file 工具 → build_agent_filesystem(backend, tools=["read_file"]) 中间件
        #           （AgentManager._build_planner 注入）→ BaseSandbox.read → 本方法；每次读文件一次
        # 参数：
        #   file_path: str —— 模型给的路径；相对路径按工作区解析，绝对路径原样使用（读不限制目录）
        #   offset: int —— 起始行，0 基
        #   limit: int —— 最多读多少行，默认 2000
        # 返回：ReadResult —— content 为带行号的文本，error 已抹掉 staging 路径
        # 怎么做：_resolved_operation 先解析路径并进租约（解析失败 yield None → 返回 INVALID_PATH，不进租约）；
        #         super().read 是 BaseSandbox 的默认实现，把 offset/limit 翻页拼成对 execute 的调用
        #         （所以读文件实际也是一次容器内命令）；返回前把 error 过 _sanitize_output
        # 例：read("result.csv", 2000, 2000) 读第 2001~4000 行；read("../other/x") 解析成 /data/other/x——
        #      读可以越界，写/改才拦（见 _resolve_mutation_path）
        with self._resolved_operation(file_path) as resolved_path:
            if resolved_path is None:
                return ReadResult(error=INVALID_PATH)
            result = super().read(resolved_path, offset, limit)
            result.error = self._sanitize_output(result.error)
            return result

    async def aread(
        self,
        file_path: str,
        offset: int = 0,
        limit: int = 2000,
    ) -> ReadResult:
        """异步读取当前会话文件。"""
        # 被谁调：deepagents 文件系统中间件的异步读接口；每次异步读一次
        # 参数：file_path / offset / limit —— 同 read，原样透传
        # 返回：ReadResult（await 之后）
        # 怎么做：_run_async(lambda: self.read(...))，线程池里跑同步版，取消时通过 cancel_event 传导
        # 例：异步读 2000 行与同步读结果一致，只是不占事件循环
        return await self._run_async(lambda: self.read(file_path, offset, limit))

    def write(self, file_path: str, content: str) -> WriteResult:
        """写入当前会话文件。"""
        # 被谁调：模型调 write_file 工具 → filesystem 中间件 → BaseSandbox 协议 → 本方法；每次写文件一次
        # 参数：
        #   file_path: str —— 目标路径；解析后必须落在本会话工作区内，否则按 INVALID_PATH 处理
        #   content: str —— 文本内容，按 UTF-8 编码后上传（二进制请走 upload_fileobj）
        # 返回：WriteResult —— path 为解析后的绝对路径；出错时为 error 文本
        # 怎么做：_resolved_operation(mutation=True) 用 _resolve_mutation_path 挡住 ../ 越界并进租约；
        #         _write_preflight（父类协议方法）先做前置检查；然后 upload_fileobj → _put_archive：
        #         root 写 staging、受控脚本 chown 后 os.replace 到目标；错误串过 _sanitize_output
        # 例：write("data/out.csv", "a,b\n1,2\n") → path=/data/<cid>/data/out.csv；
        #      write("../../other/x") → WriteResult(error=INVALID_PATH)
        with self._resolved_operation(file_path, mutation=True) as resolved_path:
            if resolved_path is None:
                return WriteResult(error=INVALID_PATH)
            preflight_error = self._write_preflight(resolved_path)
            if preflight_error is not None:
                preflight_error.error = self._sanitize_output(preflight_error.error)
                return preflight_error
            response = self.upload_fileobj(
                resolved_path,
                io.BytesIO(content.encode()),
            )
            if response.error:
                return WriteResult(
                    error=f"写入文件 '{file_path}' 失败: {response.error}"
                )
            return WriteResult(path=resolved_path)

    async def awrite(self, file_path: str, content: str) -> WriteResult:
        """异步写入当前会话文件。"""
        # 被谁调：deepagents 文件系统中间件的异步写接口；每次异步写一次
        # 参数：file_path / content —— 同 write
        # 返回：WriteResult
        # 怎么做：_run_async(lambda: self.write(...))，同步实现丢线程池
        # 例：并发写两个文件时各占一个线程，租约仍由 _operation 串行化用户级结构变更
        return await self._run_async(lambda: self.write(file_path, content))

    def edit(
        self,
        file_path: str,
        old_string: str,
        new_string: str,
        replace_all: bool = False,
    ) -> EditResult:
        """编辑当前会话文件。"""
        # 被谁调：模型调 edit_file 工具 → filesystem 中间件 → BaseSandbox 协议 → 本方法；每次改文件一次
        # 参数：
        #   file_path: str —— 目标文件，必须落在工作区内（同 write 的越界规则）
        #   old_string: str —— 待替换文本，可多行、含中文和特殊字符
        #   new_string: str —— 替换后的文本
        #   replace_all: bool —— True 全替换；False 且命中多处时报 multiple_occurrences
        # 返回：EditResult —— path、occurrences（替换处数）、error（已抹 staging 路径）
        # 怎么做：_resolved_operation(mutation=True) 进租约 → _edit_file（临时文件 + 容器内脚本）→
        #         把 error 过 _sanitize_output 后重新包成 EditResult（不直接改原对象）
        # 例：edit("a.py", "foo", "bar", replace_all=True) → occurrences=3，文件里三处都换掉
        with self._resolved_operation(file_path, mutation=True) as resolved_path:
            if resolved_path is None:
                return EditResult(error=INVALID_PATH)
            result = self._edit_file(
                resolved_path,
                old_string,
                new_string,
                replace_all,
            )
            return EditResult(
                error=self._sanitize_output(result.error),
                path=result.path,
                occurrences=result.occurrences,
            )

    async def aedit(
        self,
        file_path: str,
        old_string: str,
        new_string: str,
        replace_all: bool = False,
    ) -> EditResult:
        """异步编辑当前会话文件。"""
        # 被谁调：deepagents 文件系统中间件的异步编辑接口；每次异步编辑一次
        # 参数：file_path / old_string / new_string / replace_all —— 同 edit
        # 返回：EditResult
        # 怎么做：_run_async(lambda: self.edit(...))，同步实现丢线程池
        # 例：取消异步编辑时，线程里的容器命令仍会跑完（避免野进程），只是结果被丢弃
        return await self._run_async(
            lambda: self.edit(
                file_path,
                old_string,
                new_string,
                replace_all,
            )
        )

    def upload_fileobj(self, path: str, content: BinaryIO) -> FileUploadResponse:
        """上传文件对象到当前会话。"""
        # 被谁调：write（单个文件）、upload_files（批量）、_edit_file（写 old/new 两个临时文件）。
        #           每上传一个文件一次
        # 参数：
        #   path: str —— 目标路径，按工作区内相对路径解析；越界抛 SandboxPathError 后转 INVALID_PATH
        #   content: BinaryIO —— 二进制流，方法内部 seek 到末尾量长度再回到开头
        # 返回：FileUploadResponse —— path 原样回传；error 为 INVALID_PATH、file_too_large:<上限> 或异常文本
        # 怎么做：_resolve_mutation_path 先挡越界 → _operation 拿租约 → 量长度，超 50MB 直接拒 →
        #         _put_archive 走"root 写 staging + 受控脚本 chown/replace"两步，保证属主是会话 UID
        # 例：传入 60MB 流 → error="file_too_large:52428800"，容器里不留任何文件
        try:
            resolved_path = self._resolve_mutation_path(path)
            with self._operation():
                content.seek(0, io.SEEK_END)
                size = content.tell()
                content.seek(0)
                if size > self._max_file_bytes:
                    return FileUploadResponse(
                        path=path,
                        error=f"file_too_large:{self._max_file_bytes}",
                    )
                self._put_archive(resolved_path, content, size)
        except SandboxPathError:
            return FileUploadResponse(path=path, error=INVALID_PATH)
        except (APIError, OSError, tarfile.TarError) as exc:
            return FileUploadResponse(path=path, error=str(exc))
        return FileUploadResponse(path=path)

    def upload_files(self, files: list[tuple[str, bytes]]) -> list[FileUploadResponse]:
        """批量上传字节内容到当前会话。"""
        # 被谁调：_edit_file（一次传 old/new 两份）、aupload_files；接口层批量上传也走它
        # 参数：files: list[tuple[str, bytes]] —— 每个元素是 (目标路径, 文件字节)
        # 返回：list[FileUploadResponse]，顺序与入参一一对应（失败项看各自的 error）
        # 怎么做：逐个 upload_fileobj(path, io.BytesIO(content))，串行执行；一个失败不影响后面的
        # 例：files=[("a.txt", b"A"), ("b.txt", b"B")] → 两条 Response，均无 error
        return [
            self.upload_fileobj(path, io.BytesIO(content)) for path, content in files
        ]

    async def aupload_files(
        self,
        files: list[tuple[str, bytes]],
    ) -> list[FileUploadResponse]:
        """异步批量上传字节内容到当前会话。"""
        # 被谁调：deepagents 的异步批量上传接口；每次异步上传一批一次
        # 参数：files —— 同 upload_files
        # 返回：list[FileUploadResponse]
        # 怎么做：_run_async(lambda: self.upload_files(files))，整批在同一个线程里串行跑
        # 例：传 3 个文件 → 返回 3 条结果，顺序不变
        return await self._run_async(lambda: self.upload_files(files))

    def download_files(self, paths: list[str]) -> list[FileDownloadResponse]:
        """批量下载当前会话文件。"""
        # 被谁调：deepagents 的下载接口 / 接口层导出文件；adownload_files 也转调它。每次一批一次
        # 参数：paths: list[str] —— 要下载的路径列表（相对按工作区解析；绝对路径原样使用，
        #       是否可读由会话 UID 权限决定）
        # 返回：list[FileDownloadResponse] —— 每项带 path 和 content，或 error（FILE_NOT_FOUND /
        #       IS_DIRECTORY / INVALID_PATH / file_too_large:<上限> / 其他异常文本）
        # 怎么做：
        #   1. 整批套一个 _operation()：租约覆盖全程，容器不会下到一半被回收
        #   2. 每个路径先 _execute_unlocked 跑一段探测脚本：目录 exit 45、不存在 exit 44、否则打印字节数
        #   3. stat 超上限直接拒；再由 _read_limited_file_bytes_unlocked 读 max+1 字节，读完再核一次长度
        #      （stat 与读之间文件可能变大，只靠 stat 守不住上限）
        #   4. 读出失败（exit_code!=0）时把错误输出当初错误文本返回；路径异常/容器异常分别归类
        # 例：paths=["a.csv", "big.bin"] → 第一项带 content，第二项 error="file_too_large:52428800"
        responses: list[FileDownloadResponse] = []
        with self._operation():
            for path in paths:
                try:
                    resolved_path = self._resolve_path(path)
                    inspect_result = self._execute_unlocked(
                        f"if [ -d {shlex.quote(resolved_path)} ]; then exit 45; "
                        f"elif [ ! -f {shlex.quote(resolved_path)} ]; then exit 44; "
                        f"else stat -c %s -- {shlex.quote(resolved_path)}; fi"
                    )
                    if inspect_result.exit_code == 44:
                        responses.append(
                            FileDownloadResponse(path=path, error=FILE_NOT_FOUND)
                        )
                        continue
                    if inspect_result.exit_code == 45:
                        responses.append(
                            FileDownloadResponse(path=path, error=IS_DIRECTORY)
                        )
                        continue
                    if inspect_result.exit_code != 0:
                        responses.append(
                            FileDownloadResponse(
                                path=path,
                                error=inspect_result.output.strip()
                                or "failed_to_inspect_file",
                            )
                        )
                        continue
                    try:
                        size = int(inspect_result.output.strip())
                    except ValueError:
                        responses.append(
                            FileDownloadResponse(
                                path=path,
                                error="invalid_file_size_response",
                            )
                        )
                        continue
                    if size > self._max_file_bytes:
                        responses.append(
                            FileDownloadResponse(
                                path=path,
                                error=f"file_too_large:{self._max_file_bytes}",
                            )
                        )
                        continue
                    # stat 与读取之间文件可能变化，读取后再次校验长度才能守住上限。
                    content, exit_code = self._read_limited_file_bytes_unlocked(
                        resolved_path, self._max_file_bytes + 1
                    )
                    if len(content) > self._max_file_bytes:
                        responses.append(
                            FileDownloadResponse(
                                path=path,
                                error=f"file_too_large:{self._max_file_bytes}",
                            )
                        )
                        continue
                    if exit_code != 0:
                        responses.append(
                            FileDownloadResponse(
                                path=path,
                                error=content.decode("utf-8", errors="replace").strip()
                                or "failed_to_read_file",
                            )
                        )
                        continue
                    responses.append(FileDownloadResponse(path=path, content=content))
                except SandboxPathError:
                    responses.append(
                        FileDownloadResponse(path=path, error=INVALID_PATH)
                    )
                except NotFound:
                    responses.append(
                        FileDownloadResponse(path=path, error=FILE_NOT_FOUND)
                    )
                except (APIError, OSError) as exc:
                    responses.append(FileDownloadResponse(path=path, error=str(exc)))
        return responses

    async def adownload_files(
        self,
        paths: list[str],
    ) -> list[FileDownloadResponse]:
        """异步批量下载当前会话文件。"""
        # 被谁调：deepagents 的异步下载接口；每次异步下载一批一次
        # 参数：paths —— 同 download_files
        # 返回：list[FileDownloadResponse]
        # 怎么做：_run_async(lambda: self.download_files(paths))，整批一个线程
        # 例：导出两个大文件时只占一个线程，但期间容器一直被租约占住
        return await self._run_async(lambda: self.download_files(paths))

    @property
    def _container(self) -> Container:
        """获取当前操作持有的容器实例。"""
        # 被谁调：_execute_unlocked、_put_archive、_read_limited_file_bytes_unlocked，
        #           以及 DockerShellJobRunner.cancel / cleanup / _read_control / _run_unlocked
        # 参数：无（属性）
        # 返回：Container —— 当前线程在 _operation 里取到的容器实例
        # 怎么做：读线程本地 _operation_local.container；取不到就 RuntimeError——
        #         容器只在操作窗口内有效，窗口外拿到旧 Container 对象可能指向已删除的容器
        # 例：在 _operation 外调用 self._container → RuntimeError("Docker 容器仅在操作期间可用")
        container = getattr(self._operation_local, "container", None)
        if container is None:
            raise RuntimeError("Docker 容器仅在操作期间可用")
        return container

    def _resolve_path(self, path: str) -> str:
        """按 execute 的工作目录语义解析文件工具路径。"""
        # 被谁调：_resolve_mutation_path、_resolved_operation（读分支）、download_files
        # 参数：path: str —— 模型/前端给的原始路径（可能是相对、绝对、带 ~ 或 ..）
        # 返回：str —— 容器内绝对路径；路径本身非法（~ 开头、反斜杠、控制字符、超长）才抛 SandboxPathError
        # 怎么做：resolve_sandbox_path(path, workspace_dir)：相对路径按工作区 normpath 拼接（".." 会真的往上走），
        #         绝对路径原样保留——读不做目录限制，能不能读由容器内的会话 UID 权限兜底
        # 例："out.csv" → /data/<cid>/out.csv；"/etc/passwd" 原样返回（通常因权限读不到，解析层不拦）
        return resolve_sandbox_path(path, self._workspace_dir)

    def _resolve_mutation_path(self, path: str) -> str:
        """只允许文件工具修改自身工作目录。

        读可以按 execute 的语义解析（相对路径落在工作区），写必须落在工作区内部：
        否则模型一句 write("../../other/file") 就能覆盖别的会话的数据
        """
        # 被谁调：_resolved_operation(mutation=True)（write / edit）、upload_fileobj
        # 参数：path: str —— 待写入的目标路径
        # 返回：str —— 工作区内的绝对路径；越界抛 SandboxPathError(detail=path)
        # 怎么做：先 _resolve_path，再要求"等于工作区"或"以 工作区/ 开头"。读可以宽，写必须窄：
        #         否则模型一句 write("../../other/file") 就能覆盖别的会话的数据
        # 例：path="/data/<cid>/../<别的cid>/x" 解析后不以本工作区开头 → SandboxPathError
        resolved_path = self._resolve_path(path)
        if not (
            resolved_path == self._workspace_dir
            or resolved_path.startswith(f"{self._workspace_dir}/")
        ):
            raise SandboxPathError(detail=path)
        return resolved_path

    def _sanitize_output(self, message: str | None) -> str | None:
        """隐藏仅供 Backend 内部使用的暂存目录。

        报错文本会原样回给模型，里面的绝对路径包含 staging 目录和 UID，
        既是信息泄露，也会诱导模型去操作它
        """
        # 被谁调：read/write/edit 的错误串、_execute_unlocked 的 output、shell_runner 的 run/_run_unlocked/cancel
        # 参数：message: str | None —— 准备回给模型的文本，可能为 None
        # 返回：str | None —— 把 staging 绝对路径换成 <sandbox-staging> 的文本；None 原样返回
        # 怎么做：str.replace 做一次全量替换。staging 路径带会话 ID 和 UID，回给模型既泄露内部布局，
        #         也会诱导它去操作那个目录
        # 例："bash: /data/.dataagent-staging/<cid>/100321/x: Permission denied"
        #      → "bash: <sandbox-staging>/x: Permission denied"
        if message is None:
            return None
        return message.replace(self._staging_dir, "<sandbox-staging>")

    @contextmanager
    def _resolved_operation(
        self,
        path: str,
        *,
        mutation: bool = False,
    ) -> Generator[str | None]:
        """解析路径并进入沙箱操作窗口。"""
        # 被谁调：read、write、edit——三个文件工具方法的统一入口
        # 参数：
        #   path: str —— 原始路径
        #   mutation: bool —— True 走 _resolve_mutation_path（写/改），False 走 _resolve_path（读）
        # 返回：上下文管理器，yield 解析后的绝对路径；路径非法时 yield None
        # 怎么做：先解析：抛 SandboxPathError 就 yield None 并直接 return（调用方转 INVALID_PATH，
        #         不进租约）；解析成功才 with self._operation() 再 yield 路径——
        #         这样非法路径不会白占一次租约
        # 例：read("../other/x") 能解析成功（读不拦越界）；write("../other/x") 才 yield None → INVALID_PATH
        try:
            resolved_path = (
                self._resolve_mutation_path(path)
                if mutation
                else self._resolve_path(path)
            )
        except SandboxPathError:
            yield None
            return
        with self._operation():
            yield resolved_path

    @contextmanager
    def _operation(self) -> Generator[None]:
        """登记 Redis operation lease，并在公开操作结束后记录活动时间。

        顺序有意义：先拿租约再取容器（容器池看到租约在，才不会把这个用户的容器抢走），
        操作结束才 touch（活动时间是给空闲回收看的，操作途中不该刷新）
        """
        # 被谁调：execute、upload_fileobj、download_files、_resolved_operation，以及
        #           DockerShellJobRunner.run / cancel / cleanup；每次同步操作一次
        # 参数：无（读 self._execution_uid、self._operation_local、_ownership、_get_running_container）
        # 返回：无；上下文管理器 yield 一次，yield 期间 self._container 可用，结束后释放
        # 怎么做：
        #   1. _execution_uid 为 None 直接 RuntimeError——缺 UID 决定不了落盘属主
        #   2. 从线程本地取已有容器和 cancel_event：嵌套调用（execute 里再 read）要复用同一个容器
        #   3. with ownership.operation(user_id, conversation_id) 拿 Redis 租约；本地没有容器才调
        #      get_running_container(cancel_event)——容器池据此启动或复用容器
        #   4. yield；finally 里：本次新建的容器从线程本地删掉（别把容器对象留给下一个请求），
        #      再 touch() 刷新用户活动时间
        # 顺序不能换：先租约后容器——容器池看到租约在，才不会把这个用户的容器停掉/删掉；
        #             touch 必须在操作结束后，活动时间是给空闲回收看的，途中刷新就永远回收不掉
        # 例：命令跑 5 分钟 → 全程持有租约，池子宁可拒绝新用户也不动这个容器；结束后才 touch
        if self._execution_uid is None:
            raise RuntimeError("沙箱执行身份尚未初始化")
        existing_container = getattr(self._operation_local, "container", None)
        cancel_event = getattr(self._operation_local, "cancel_event", None)
        try:
            with self._ownership.operation(self._user_id, self._conversation_id):
                if existing_container is None:
                    self._operation_local.container = self._get_running_container(
                        cancel_event
                    )
                yield
        finally:
            if existing_container is None and hasattr(
                self._operation_local, "container"
            ):
                del self._operation_local.container
            self._touch()

    async def _run_async(
        self,
        operation: Callable[[], _ResultT],
    ) -> _ResultT:
        """在线程中运行同步操作并向容量等待传播任务取消。

        cancel_event 靠线程本地传给 _operation → _get_running_container，
        因为中间的调用链是同步的，塞不进参数
        """
        # 被谁调：aexecute、aread、awrite、aedit、aupload_files、adownload_files——所有异步方法
        # 参数：operation: Callable[[], _ResultT] —— 无参可调用，内部包住对应的同步方法
        # 返回：_ResultT —— operation() 的原样结果
        # 怎么做：
        #   1. 建 threading.Event 当 cancel_event（跨线程传递取消意图）
        #   2. 内部 run()：把 event 写进 _operation_local，调 operation，finally 删掉
        #   3. asyncio.to_thread(run) 包成 task 再 await
        #   4. 收到 CancelledError：先 event.set() 再抛——让 _operation → get_running_container 在容量
        #      等待处看到取消，立刻放弃排队；中间的调用链是同步的，塞不进参数，只能走线程本地
        # 例：池子满时第 9 个用户排队，客户端断开 → event 置位 → 容器池立刻抛 CancelledError
        cancel_event = threading.Event()

        def run() -> _ResultT:
            """在线程本地上下文中执行可取消操作。"""
            # 被谁调：只在 _run_async 里 asyncio.to_thread(run) 调用；每次异步接口调用一次
            # 参数：无（闭包捕获 cancel_event 和 operation）
            # 返回：_ResultT —— operation() 的结果
            # 怎么做：先写线程本地 cancel_event，再执行 operation；finally 必删，避免线程被复用后
            #         下一个请求读到上一次的取消事件
            # 例：线程池复用同一线程跑另一个会话的 execute 时，读不到前一次的 cancel_event
            self._operation_local.cancel_event = cancel_event
            try:
                return operation()
            finally:
                del self._operation_local.cancel_event

        task = asyncio.create_task(asyncio.to_thread(run))
        try:
            return await task
        except asyncio.CancelledError:
            cancel_event.set()
            raise

    def _execute_unlocked(
        self,
        command: str,
        *,
        timeout: int | None = None,
    ) -> ExecuteResponse:
        """流式执行命令并限制宿主机保留的输出。

        三层壳：外层 timeout 防挂死、中间 umask/ulimit 防写大文件、内层 sh -lc 让命令
        按登录 shell 语义跑（有 PATH、有 alias）。宿主机只留头尾各 40KB，中间直接丢，
        内存占用与命令输出多少无关
        """
        # 被谁调：execute（跑命令）、download_files（探测文件类型/大小）、_edit_file（清理临时文件）；
        #           调用方必须已在 _operation 内，所以方法名带 unlocked
        # 参数：
        #   command: str —— 命令文本，交给 /bin/sh -lc
        #   timeout: int | None —— 秒；None 或 <=0 用内部 60 秒，正数取 min(timeout, 60)
        # 返回：ExecuteResponse —— output（头+标记+尾，已 sanitize）、exit_code（None=拿不到）、truncated
        # 怎么做：
        #   1. 定超时：调用方给了正数就取它和内部上限的较小值
        #   2. 拼三层壳：外层 timeout --signal=KILL、中间 umask 077 + ulimit -f、内层 exec /bin/sh -lc
        #      （登录 shell 语义：有 PATH、有 alias；umask/ulimit 在 exec 前生效，子进程继承）
        #   3. exec_create 以 execution_uid:execution_gid 跑，workdir=工作区，六个环境变量把 HOME/TMP/
        #      缓存都指到工作区，避免写只读的 / 或 /tmp 挤爆容器
        #   4. 流式读：头缓冲取前 40000 字节，尾缓冲滚动保留后 40000 字节，中间直接丢，内存 O(1)
        #   5. exec_inspect 取退出码；output_size 超 80000 就拼成 头 + 截断标记 + 尾，再过 _sanitize_output
        # 例：命令吐 500MB → 回给模型约 80KB，truncated=True，宿主机内存不随输出增长；
        #      跑 120 秒 → 60 秒被 timeout KILL，exit_code=137
        effective_timeout = self._internal_command_timeout_seconds
        if timeout is not None and timeout > 0:
            effective_timeout = min(timeout, self._internal_command_timeout_seconds)
        file_limit_blocks = max(1, self._max_file_bytes // 512)
        command_shell = (
            f"umask {self._umask:03o}; ulimit -f {file_limit_blocks}; "
            f"exec /bin/sh -lc {shlex.quote(command)}"
        )
        shell_command = [
            "timeout",
            "--signal=KILL",
            str(effective_timeout),
            "/bin/sh",
            "-lc",
            command_shell,
        ]

        docker_client = self._container.client
        if docker_client is None:
            raise RuntimeError("Docker 容器客户端不可用")
        api_client = docker_client.api
        created = api_client.exec_create(
            self._container.id,
            shell_command,
            stdout=True,
            stderr=True,
            user=f"{self._execution_uid}:{self._execution_gid}",
            environment={
                "HOME": f"{self._workspace_dir}/.home",
                "UV_CACHE_DIR": f"{self._workspace_dir}/.cache/uv",
                "XDG_CACHE_HOME": f"{self._workspace_dir}/.cache",
                "TMPDIR": f"{self._workspace_dir}/.tmp",
                "TMP": f"{self._workspace_dir}/.tmp",
                "TEMP": f"{self._workspace_dir}/.tmp",
            },
            workdir=self._workspace_dir,
        )
        exec_id = created["Id"]
        # 环形缓冲：头部填满后只滚动维护尾部，全程 O(1) 内存
        head_limit = (_INLINE_OUTPUT_BYTES + 1) // 2
        tail_limit = _INLINE_OUTPUT_BYTES - head_limit
        output_head = bytearray()
        output_tail = bytearray()
        output_size = 0
        output_stream = api_client.exec_start(exec_id, stream=True, demux=False)
        try:
            for chunk in output_stream:
                output_size += len(chunk)
                head_remaining = head_limit - len(output_head)
                if head_remaining > 0:
                    head_chunk = chunk[:head_remaining]
                    output_head.extend(head_chunk)
                    chunk = chunk[len(head_chunk) :]
                if not chunk or tail_limit == 0:
                    continue
                if len(chunk) >= tail_limit:
                    output_tail[:] = chunk[-tail_limit:]
                    continue
                overflow = len(output_tail) + len(chunk) - tail_limit
                if overflow > 0:
                    del output_tail[:overflow]
                output_tail.extend(chunk)
        finally:
            close_exec_stream(output_stream)

        inspected = api_client.exec_inspect(exec_id)
        output_truncated = output_size > _INLINE_OUTPUT_BYTES
        output_bytes = bytes(output_head)
        if output_truncated:
            output_bytes += _OUTPUT_TRUNCATION_MARKER
        output_bytes += output_tail
        output = output_bytes.decode("utf-8", errors="replace")
        return ExecuteResponse(
            output=self._sanitize_output(output) or "",
            exit_code=inspected.get("ExitCode"),
            truncated=output_truncated,
        )

    def _edit_file(
        self,
        file_path: str,
        old_string: str,
        new_string: str,
        replace_all: bool,
    ) -> EditResult:
        """通过会话目录内的临时文件安全编辑文本。

        待替换的 old/new 都先落成会话目录里的临时文件，再让容器内脚本去替换：
        这样多行文本、中文、特殊字符都不用经过 shell 转义，也不会撞命令行长度上限
        """
        # 被谁调：edit（同步）与 aedit（经 _run_async）
        # 参数：
        #   file_path: str —— 目标文件绝对路径（已在工作区内）
        #   old_string / new_string: str —— 待替换/替换后文本，可多行、中文、emoji
        #   replace_all: bool —— 是否全替换
        # 返回：EditResult —— 成功时 path=file_path、occurrences=count；失败时 error 带具体原因
        # 怎么做：
        #   1. token=hex(10)，把 old/new 写成工作区 .deepagents_tmp/<token>.old|.new（走 upload_files）
        #   2. 上传失败：rm 掉临时文件并返回错误
        #   3. payload = base64(json({target, old, new, replace_all, workspace, max_file_bytes}))
        #   4. execute 跑 python3 -c _LARGE_EDIT_SCRIPT <payload>；脚本按 CRLF/LF 三种候选匹配，
        #      写回前再核一次大小，最后自己删临时文件
        #   5. stdout 不是 JSON（脚本崩了）：清理临时文件并按 output 报错；JSON 带 error 直接透出
        # 这样做的原因：多行文本和特殊字符不用过 shell 转义，也不会撞命令行长度上限
        # 例：old 在文件里出现 3 次且 replace_all=False → error="multiple_occurrences"；
        #      old 找不到 → error="string_not_found"
        token = secrets.token_hex(10)
        old_path = f"{self._workspace_dir}/.deepagents_tmp/{token}.old"
        new_path = f"{self._workspace_dir}/.deepagents_tmp/{token}.new"
        responses = self.upload_files(
            [
                (old_path, old_string.encode()),
                (new_path, new_string.encode()),
            ]
        )
        if error := next((item.error for item in responses if item.error), None):
            self._execute_unlocked(
                f"rm -f {shlex.quote(old_path)} {shlex.quote(new_path)}"
            )
            return EditResult(error=f"编辑文件 '{file_path}' 失败: {error}")

        payload = base64.b64encode(
            json.dumps(
                {
                    "target": file_path,
                    "old": old_path,
                    "new": new_path,
                    "replace_all": replace_all,
                    "workspace": self._workspace_dir,
                    "max_file_bytes": self._max_file_bytes,
                }
            ).encode()
        ).decode()
        result = self.execute(
            f"python3 -c {shlex.quote(_LARGE_EDIT_SCRIPT)} {shlex.quote(payload)}"
        )
        try:
            response = json.loads(result.output)
        except json.JSONDecodeError:
            self._execute_unlocked(
                f"rm -f {shlex.quote(old_path)} {shlex.quote(new_path)}"
            )
            detail = result.output.strip() or "未知错误"
            return EditResult(error=f"编辑文件 '{file_path}' 失败: {detail}")
        if error := response.get("error"):
            return EditResult(error=f"编辑文件 '{file_path}' 失败: {error}")
        return EditResult(path=file_path, occurrences=response.get("count", 1))

    def _put_archive(self, path: str, content: BinaryIO, size: int) -> None:
        """先写入受保护的暂存目录，再提交到当前可写根。

        put_archive 只能以守护进程（root）权限落盘，如果直接往工作区写，
        文件的属主就是 root，会话 UID 反而读不了自己的文件。所以分两步：
        root 写暂存 → 受控脚本 chown 后 os.replace 到目标
        """
        # 被谁调：upload_fileobj（write / upload_files / _edit_file 的临时文件都经这里落盘）
        # 参数：
        #   path: str —— 目标绝对路径，必须在工作区内
        #   content: BinaryIO —— 文件内容流
        #   size: int —— 字节数，tar 头里要写
        # 返回：None；失败抛 SandboxPathError / OSError（由 upload_fileobj 转成 error 文本）
        # 怎么做：put_archive 只能以守护进程（root）身份落盘，直接写工作区会让文件属主变 root，
        #         会话 UID 反而读不了自己的文件，所以分两步：
        #   1. 算 relative_target，挡掉 "." 和 "../"；用不可预测的 upload-<hex> 名在 staging 打 tar 包，
        #      put_archive 写进去（mode 600、uid/gid 0）
        #   2. 以 root 跑 _COMMIT_UPLOAD_SCRIPT：校验工作区属主、逐级建目录并 chown，最后 os.replace
        #   3. finally 无条件 rm -f staging 文件——提交失败也不能留 root 文件绕过配额
        # 例：写 /data/<cid>/a/b.csv → staging 落 upload-3f…，脚本建 a/ 后 replace 成 /data/<cid>/a/b.csv（属主 UID）
        relative_target = posixpath.relpath(path, self._workspace_dir)
        if relative_target == "." or relative_target.startswith("../"):
            raise SandboxPathError(detail=path)
        staging_name = f"upload-{secrets.token_hex(20)}"
        staging_path = posixpath.join(self._staging_dir, staging_name)
        try:
            # Docker put_archive 只能以守护进程权限写入；先落到不可预测的暂存名，
            # 再由受控脚本校验目录属主并原子替换目标文件。
            with io.BytesIO() as archive_buffer:
                with tarfile.open(fileobj=archive_buffer, mode="w") as archive:
                    info = tarfile.TarInfo(name=staging_name)
                    info.mtime = int(time.time())
                    info.size = size
                    info.mode = 0o600
                    info.uid = 0
                    info.gid = 0
                    archive.addfile(info, content)
                archive_buffer.seek(0)
                if not self._container.put_archive(self._staging_dir, archive_buffer):
                    raise OSError(f"暂存上传文件失败: {path}")

            payload = base64.b64encode(
                json.dumps(
                    {
                        "root": self._workspace_dir,
                        "source": staging_path,
                        "owner_uid": self._execution_uid,
                        "owner_gid": self._execution_gid,
                        "file_mode": self._file_mode,
                        "directory_mode": self._directory_mode,
                        "relative_target": relative_target,
                    }
                ).encode()
            ).decode()
            commit_result = self._container.exec_run(
                ["python3", "-c", _COMMIT_UPLOAD_SCRIPT, payload],
                user="0",
                privileged=True,
                workdir=SANDBOX_DATA_ROOT,
            )
            if commit_result.exit_code != 0:
                raw_output = commit_result.output or b""
                detail = (
                    raw_output.decode("utf-8", errors="replace")
                    if isinstance(raw_output, bytes)
                    else str(raw_output)
                ).strip()
                raise OSError(f"提交上传文件失败: {detail}")
        finally:
            # 提交失败也必须清理 root 暂存文件，避免绕过工作区配额长期累积。
            self._container.exec_run(
                ["rm", "-f", "--", staging_path],
                user="0",
                privileged=True,
                workdir=SANDBOX_DATA_ROOT,
            )

    def _read_limited_file_bytes_unlocked(
        self,
        path: str,
        max_bytes: int,
        *,
        from_end: bool = False,
    ) -> tuple[bytes, int | None]:
        """以会话 UID 限长读取文件开头或结尾。

        用 head/tail 在容器内截断，而不是 docker cp 整份再截：几十 MB 的日志
        没必要搬到宿主机内存里
        """
        # 被谁调：download_files（读文件内容）、DockerShellJobRunner._run_unlocked（读日志头尾）
        # 参数：
        #   path: str —— 容器内文件绝对路径
        #   max_bytes: int —— 最多读多少字节
        #   from_end: bool —— True 用 tail 读结尾，False 用 head 读开头
        # 返回：tuple[bytes, int | None] —— (读到的字节, 退出码)；退出码非 0 表示读失败
        # 怎么做：在容器内跑 head/tail -c max_bytes（外面套 60 秒 timeout），以会话 UID 执行；
        #         流式收完再 exec_inspect 取退出码。不在宿主机 docker cp 整份再截：几十 MB 的日志
        #         没必要搬进内存
        # 例：max_bytes=80001 读 300KB 的日志 → 只回前 80001 字节，用于判断是否超内联上限
        docker_client = self._container.client
        if docker_client is None:
            raise RuntimeError("Docker 容器客户端不可用")
        api_client = docker_client.api
        created = api_client.exec_create(
            self._container.id,
            [
                "timeout",
                "--signal=KILL",
                str(self._internal_command_timeout_seconds),
                "tail" if from_end else "head",
                "-c",
                str(max_bytes),
                "--",
                path,
            ],
            stdout=True,
            stderr=True,
            user=f"{self._execution_uid}:{self._execution_gid}",
            environment={"HOME": f"{self._workspace_dir}/.home"},
            workdir=self._workspace_dir,
        )
        exec_id = created["Id"]
        output = bytearray()
        output_stream = api_client.exec_start(exec_id, stream=True, demux=False)
        try:
            for chunk in output_stream:
                output.extend(chunk)
        finally:
            close_exec_stream(output_stream)
        inspected = api_client.exec_inspect(exec_id)
        return bytes(output), inspected.get("ExitCode")