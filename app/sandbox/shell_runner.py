"""Docker Shell Job 的受控执行与取消。"""

from __future__ import annotations

import asyncio
import base64
import json
import posixpath
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from app.sandbox.docker_stream import close_exec_stream
from app.sandbox.paths import SANDBOX_DATA_ROOT
from app.sandbox.scripts import (
    _CANCEL_SHELL_JOB_SCRIPT,
    _SHELL_JOB_STARTED_MARKER,
    _SHELL_JOB_WRAPPER_SCRIPT,
)

if TYPE_CHECKING:
    from app.sandbox.backend import DockerSandboxBackend


# 回传给模型的内联输出上限：约 2 万 token，再大模型也读不动，而且会挤掉上下文
_INLINE_OUTPUT_BYTES = 80_000
# 取消时先 TERM 整个进程组，等 1 秒再 KILL：直接 KILL 会让子进程来不及清理临时文件
_SHELL_JOB_CANCEL_GRACE_SECONDS = 1.0
_OUTPUT_TRUNCATION_MARKER = b"\n...[middle output truncated]...\n"


@dataclass(frozen=True, slots=True)
class ShellResult:
    """Shell 执行结果与输出日志路径。

    status 三态：completed 命令跑完（exit_code 可能是非 0）；failed 包装进程自己出错、
    根本没跑起来；interrupted 跑起来了但拿不到最终状态（被取消、容器挂了、控制文件丢了）。
    这个区分决定了上层怎么呈现：failed 要给出原因，interrupted 要提示"可能已部分执行"。
    """

    status: Literal["completed", "failed", "interrupted"]
    exit_code: int | None = None
    output: str | None = None
    output_inline_truncated: bool = False
    output_truncated: bool = False
    error: str | None = None
    output_path: str | None = None


class DockerShellJobRunner:
    """在会话操作租约内执行 Shell 命令并管理进程组。"""

    def __init__(self, backend: DockerSandboxBackend) -> None:
        """绑定 Shell Job 所属的会话 Backend。"""
        # 被谁调：DockerSandboxBackend.__init__ 最后一行 self._shell_jobs = DockerShellJobRunner(self)；
        #           每个会话后端一个
        # 参数：backend: DockerSandboxBackend —— 所属会话后端，用来借 _operation、_container、
        #       _staging_dir、_execution_uid、_internal_command_timeout_seconds
        # 返回：None
        # 怎么做：只存引用，不复制任何配置。执行时现读 backend 的属性，保证 Shell Job 和文件工具
        #         用同一套 UID、限额、workdir——复制一份就会和 backend 的配置漂移
        # 例：run_shell → arun → run 里 with self._backend._operation()，租约与 execute 共用
        self._backend = backend

    def run(
        self,
        job_id: str,
        command: str,
        started_callback: Callable[[], None] | None = None,
    ) -> ShellResult:
        """在会话工作目录执行 Shell 命令并等待结束。

        异常不往外抛，一律转成 status=failed 的返回值：这个类是给模型当工具用的，
        抛异常会中断整个 Agent 循环，而模型看到错误文本还能自己改命令重试。
        """
        # 被谁调：① arun 里的线程函数 self.run(job_id, command, notify_started)（每次模型调 shell 工具一次）；
        #           ② 测试直接调用
        # 参数：
        #   job_id: str —— 日志名与控制文件名（job_ + 8 位 hex），由 run_shell 生成
        #   command: str —— 命令文本，不做 shell 转义，原样进容器
        #   started_callback: Callable[[], None] | None —— 包装进程打印启动标记后回调一次；
        #           arun 用它把 asyncio.Event 置位，取消时要靠它判断进程起没起来
        # 返回：ShellResult —— 正常完成、失败都走返回值；只有空命令抛 ValueError
        # 怎么做：
        #   1. command 去空白后为空 → ValueError（唯一往外抛的分支）
        #   2. with backend._operation()：拿租约 + 容器，再 _run_unlocked
        #   3. 其余任何 Exception：sanitize 后转 ShellResult(status="failed")，error 空时用异常类名兜底
        # 为什么吞异常：这个类是给模型当工具用的，抛异常会中断整个 Agent 循环；返回错误文本模型
        #               还能自己改命令重试。注意 CancelledError 继承 BaseException，不会被这里吞掉
        # 例：Docker 拒绝 exec → ShellResult(status="failed", error="...")，Agent 继续下一轮
        if not command.strip():
            raise ValueError("Shell 命令不能为空")
        try:
            with self._backend._operation():
                return self._run_unlocked(job_id, command, started_callback)
        except Exception as exc:  # noqa: BLE001
            detail = self._backend._sanitize_output(str(exc).strip())
            return ShellResult(
                status="failed",
                error=detail or type(exc).__name__,
            )

    async def arun(
        self,
        job_id: str,
        command: str,
    ) -> ShellResult:
        """等待命令结束；调用取消时终止进程组并等待执行线程退出。

        这里有两层而不是一层：取消不能直接把线程扔掉——容器里的进程还在跑，
        必须等它真的被 killpg 杀掉、控制文件落盘，否则下一次同一个会话的操作会撞上野进程。
        """
        # 被谁调：DockerSandboxBackend.run_shell；每次模型调 shell 工具一次
        # 参数：job_id: str —— 同 run；command: str —— 同 run
        # 返回：ShellResult；被取消时抛 CancelledError（先把容器里的进程组杀干净、线程等回来再抛）
        # 怎么做（两层取消，见 4.4 ②）：
        #   1. 建 cancel_event（线程间）和 started（事件循环内），notify_started 用 call_soon_threadsafe
        #   2. 线程函数 run：把 cancel_event 写进 backend 线程本地，再调 self.run(..., notify_started)
        #   3. await asyncio.shield(task)：自己被打断时线程还在跑
        #   4. CancelledError：cancel_event.set()（让容量等待立刻放弃）→ 起 stop()：等 started 或 task
        #      先完成；task 还没完就 acancel(job_id) 杀进程组，再 await task
        #   5. shield(cleanup) 外再包一层 except CancelledError: await cleanup——第二次取消也要把清理等完
        # 例：模型跑 sleep 300，用户点停止 → TERM 进程组 → 1 秒后 KILL → 等线程返回 → 抛 CancelledError
        cancel_event = threading.Event()
        started = asyncio.Event()
        loop = asyncio.get_running_loop()

        def notify_started() -> None:
            # 被谁调：run 的 started_callback——_run_unlocked 在 stdout 里看到启动标记时调用；每次 job 一次
            # 参数：无
            # 返回：None
            # 怎么做：loop.call_soon_threadsafe(started.set)。回调发生在工作线程，asyncio.Event 只能在
            #         事件循环线程里 set，必须转投
            # 例：标记出现 → started 置位 → stop() 不必再等 started，可以直接杀进程组
            loop.call_soon_threadsafe(started.set)

        def run() -> ShellResult:
            # 被谁调：只在 arun 里 asyncio.to_thread(run) 调用；每次 shell 调用一次
            # 参数：无（闭包捕获 job_id、command、cancel_event）
            # 返回：ShellResult —— self.run 的返回值
            # 怎么做：先把 cancel_event 写进 backend._operation_local，再调 self.run（内部 _operation 会读它
            #         传给容器池），finally 一定删掉，避免线程复用残留
            # 例：池子满时正在等容器，取消 → 容器池看到本地 cancel_event 已置位，立刻退出等待
            self._backend._operation_local.cancel_event = cancel_event
            try:
                return self.run(job_id, command, notify_started)
            finally:
                del self._backend._operation_local.cancel_event

        task = asyncio.create_task(asyncio.to_thread(run))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            cancel_event.set()

            async def stop() -> None:
                # 被谁调：arun 的取消分支 asyncio.create_task(stop())；每次取消一次
                # 参数：无（闭包捕获 started、task、job_id）
                # 返回：None
                # 怎么做：等 started.wait() 与 task 谁先完成——task 先完成说明命令自己结束了，什么都不用杀；
                #         started 先完成说明进程确实起来了，调 acancel(job_id) 杀进程组，再 await task 等线程退出；
                #         finally 取消 ready 并 gather，别留下悬挂的 wait 任务
                # 例：命令秒退（如 command not found）→ task 先完成 → 不发取消信号
                ready = asyncio.create_task(started.wait())
                try:
                    await asyncio.wait(
                        {ready, task}, return_when=asyncio.FIRST_COMPLETED
                    )
                    if not task.done():
                        await self.acancel(job_id)
                    await task
                finally:
                    ready.cancel()
                    await asyncio.gather(ready, return_exceptions=True)

            cleanup = asyncio.create_task(stop())
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
            raise

    def cancel(self, job_id: str) -> None:
        """先 TERM 后 KILL 终止 Shell Job 的整个进程组。

        取消动作本身也可能卡住（进程处于 D 状态杀不掉），所以外面再套一层 timeout：
        超时就 KILL 这个取消脚本，至少让调用方拿到失败而不是永远挂着。
        """
        # 被谁调：arun.stop；运维/测试也可直接调。每次取消一次
        # 参数：job_id: str —— 用来定位控制文件（里面有包装进程的 pgid）
        # 返回：None；脚本退出码非 0 时抛 OSError（文本已 sanitize）
        # 怎么做：_paths 算 control_path → backend._operation() 拿租约 → 以 root+privileged 跑
        #         timeout 60 python3 _CANCEL_SHELL_JOB_SCRIPT <control> <1.0>：脚本读控制文件的 pgid，
        #         先 TERM 整个进程组，等 1 秒，还活着就 KILL；外层 timeout 防取消脚本自己卡在 D 状态
        # 例：job 已经 finished → 脚本看到 status!=running 直接 exit 0，不会误杀后来复用 pgid 的进程
        _, control_path = self._paths(job_id)
        with self._backend._operation():
            result = self._backend._container.exec_run(
                [
                    "timeout",
                    "--signal=KILL",
                    str(self._backend._internal_command_timeout_seconds),
                    "python3",
                    "-c",
                    _CANCEL_SHELL_JOB_SCRIPT,
                    control_path,
                    str(_SHELL_JOB_CANCEL_GRACE_SECONDS),
                ],
                user="0",
                privileged=True,
                workdir=SANDBOX_DATA_ROOT,
            )
        raw_output = result.output or b""
        output = (
            raw_output.decode("utf-8", errors="replace")
            if isinstance(raw_output, bytes)
            else str(raw_output)
        )
        if result.exit_code != 0:
            raise OSError(
                self._backend._sanitize_output(output.strip()) or "取消 Shell Job 失败"
            )

    async def acancel(self, job_id: str) -> None:
        """异步取消 Shell Job。"""
        # 被谁调：arun.stop；每次取消一次
        # 参数：job_id: str —— 同 cancel
        # 返回：None
        # 怎么做：asyncio.to_thread(self.cancel, job_id)——docker exec 是阻塞调用，不能占事件循环
        # 例：取消 3 个并发 job → 三个 cancel 各占一个线程，事件循环继续处理其他请求
        await asyncio.to_thread(self.cancel, job_id)

    def cleanup(self, job_id: str, *, remove_log: bool = False) -> None:
        """清除 Shell Job 控制文件，并按需移除未公开的日志文件。"""
        # 被谁调：DockerSandboxBackend.run_shell 的 finally（必然执行）；测试也直调
        # 参数：
        #   job_id: str —— 定位日志和控制文件
        #   remove_log: bool —— True 连日志一起删（输出没被截断时）；False 只删控制文件
        # 返回：None（删除失败不抛，容器没了也无所谓）
        # 怎么做：_paths 得 log/control → 组路径列表（control 必删，log 看开关）→ backend._operation()
        #         里以 root+privileged 跑 rm -f。控制文件是本次 job 的临时状态，留着只占 staging；
        #         日志被截断时模型还要按 output_path 二次 read，所以那种情况不能删
        # 例：输出 2KB → remove_log=True，两个文件都没了；输出 300KB → 日志保留，模型可翻页
        log_path, control_path = self._paths(job_id)
        paths = [control_path, *([log_path] if remove_log else [])]
        with self._backend._operation():
            self._backend._container.exec_run(
                ["rm", "-f", "--", *paths],
                user="0",
                privileged=True,
                workdir=SANDBOX_DATA_ROOT,
            )

    async def acleanup(self, job_id: str, *, remove_log: bool = False) -> None:
        """异步清除 Shell Job 控制文件，并按需移除日志文件。"""
        # 被谁调：run_shell 的 finally；每次 shell 调用一次
        # 参数：job_id / remove_log —— 同 cleanup
        # 返回：None
        # 怎么做：asyncio.to_thread(self.cleanup, job_id, remove_log=remove_log)
        # 例：清理时容器刚好被删 → 线程里抛 NotFound，被 run_shell 的 except 记日志，不影响返回结果
        await asyncio.to_thread(self.cleanup, job_id, remove_log=remove_log)

    def _paths(self, job_id: str) -> tuple[str, str]:
        """生成受控日志路径和模型不可见的控制路径。

        日志放在工作区的 large_tool_results 下，会话 UID 可读，模型要能按路径二次读取；
        控制文件放在 staging 下，属主是 root、权限 700，模型既看不到也改不了——
        否则模型可以自己写一个 status=finished exit_code=0 骗过调用方。
        """
        # 被谁调：cancel、cleanup、_run_unlocked；每个 job 至少两次（执行时 + 清理时）
        # 参数：job_id: str —— 日志和控制文件的公共文件名
        # 返回：tuple[str, str] —— (日志绝对路径, 控制文件绝对路径)
        # 怎么做：日志放 workspace/large_tool_results/shell_jobs/<job>.log：属主是会话 UID，模型能按
        #         路径再 read；控制文件放 <staging>/shell_jobs/<job>.json：staging 属主 root、700，
        #         模型既看不到也写不进去——否则它能自己写一个 status=finished exit_code=0 骗过调用方
        # 例：/data/<cid>/large_tool_results/shell_jobs/job_1a2b3c4d.log 与
        #      /data/.dataagent-staging/<cid>/100321/shell_jobs/job_1a2b3c4d.json
        relative_log_path = f"large_tool_results/shell_jobs/{job_id}.log"
        return (
            posixpath.join(self._backend.workspace_dir, relative_log_path),
            posixpath.join(self._backend._staging_dir, "shell_jobs", f"{job_id}.json"),
        )

    def _read_control(self, control_path: str) -> dict[str, object] | None:
        """以 root 身份读取模型不可见的 Shell Job 控制文件。"""
        # 被谁调：_run_unlocked（包装进程结束后读终态）；每个 job 一次
        # 参数：control_path: str —— _paths 算出的控制文件路径
        # 返回：dict[str, object] | None —— 解析后的控制内容；文件不存在、读失败、不是 JSON 对象都返回 None
        # 怎么做：以 root+privileged 跑 timeout 60 cat -- <path>；退出码非 0 → None；json.loads 失败或
        #         结果不是 dict → None。返回 None 就是"拿不到权威状态"，由上层决定 interrupted/failed
        # 例：包装脚本在写控制文件前崩了 → cat 非 0 → None；此时 stdout 诊断文本才是唯一线索
        result = self._backend._container.exec_run(
            [
                "timeout",
                "--signal=KILL",
                str(self._backend._internal_command_timeout_seconds),
                "cat",
                "--",
                control_path,
            ],
            user="0",
            privileged=True,
            workdir=SANDBOX_DATA_ROOT,
        )
        if result.exit_code != 0:
            return None
        raw_output = result.output or b""
        output = (
            raw_output.decode("utf-8", errors="replace")
            if isinstance(raw_output, bytes)
            else str(raw_output)
        )
        try:
            parsed = json.loads(output)
        except json.JSONDecodeError:
            return None
        return parsed if isinstance(parsed, dict) else None

    def _run_unlocked(
        self,
        job_id: str,
        command: str,
        started_callback: Callable[[], None] | None,
    ) -> ShellResult:
        """启动包装进程并持续监控到业务命令终态。

        为什么不直接 exec 用户命令：需要有人负责 setuid 降权、建目录、建进程组、
        落控制文件和日志。这些都写在容器内的包装脚本里（03_05 的 scripts.py），
        宿主只负责送 payload、收 stdout、最后读控制文件。
        """
        # 被谁调：run（已持有租约与容器，故方法名带 unlocked）；每次 shell 调用一次
        # 参数：
        #   job_id: str —— 日志与控制文件名
        #   command: str —— 命令文本
        #   started_callback: Callable[[], None] | None —— 看到启动标记后回调一次
        # 返回：ShellResult —— 以控制文件为准的三态结果；包装进程状态不可用时降级 interrupted
        # 怎么做：
        #   1. _paths 得 log/control；组 payload（workspace/staging/job_id/command/uid/gid/模式/umask/上限）
        #      再 base64：命令里有引号换行中文也不怕转义
        #   2. exec_create 起 python3 -c _SHELL_JOB_WRAPPER_SCRIPT <payload>：user=0、privileged，
        #      环境变量把 HOME/TMP/缓存指到工作区；exec_start(stream=True) 必须一条条读完
        #   3. stdout 只留前 16KB 诊断；看到启动标记就抹掉标记并回调
        #   4. 读完 exec_inspect 取包装进程退出码；再 _read_control 拿权威状态
        #   5. 控制文件 None → interrupted（跑过）或 failed（没跑起来），带诊断文本
        #   6. status=failed → failed + error；status!=finished 或 exit_code 非 int → interrupted
        #   7. finished：读日志前 80KB+1，超了就再 tail 读 40KB，拼成 头+标记+尾；读失败 output 置空
        #   8. 包装进程 ExitCode 为 None → interrupted；否则按 exit_code 是否 0 定 completed/failed
        # 例：输出 300KB → 回给模型约 40KB 头 + 标记 + 40KB 尾，output_inline_truncated=True，
        #      output_truncated 由控制文件里的标记决定（日志本身是否被 50MB 截断）
        log_path, control_path = self._paths(job_id)
        backend = self._backend
        payload = base64.b64encode(
            json.dumps(
                {
                    "workspace": backend.workspace_dir,
                    "staging": backend._staging_dir,
                    "job_id": job_id,
                    "command": command,
                    "owner_uid": backend._execution_uid,
                    "owner_gid": backend._execution_gid,
                    "file_mode": backend._file_mode,
                    "directory_mode": backend._directory_mode,
                    "umask": backend._umask,
                    "max_file_bytes": backend._max_file_bytes,
                },
                separators=(",", ":"),
            ).encode()
        ).decode()
        docker_client = backend._container.client
        if docker_client is None:
            return ShellResult(
                status="failed",
                error="Docker 容器客户端不可用",
            )
        api_client = docker_client.api
        # 只留前 16KB 的诊断输出：包装脚本在启动前报的错都在这段里，
        # 留全量没有意义，用户命令的输出是写日志文件的，不走 stdout
        diagnostics = bytearray()
        started = False
        started_notified = False
        started_marker = _SHELL_JOB_STARTED_MARKER.encode()
        output_stream: object | None = None
        try:
            created = api_client.exec_create(
                backend._container.id,
                ["python3", "-c", _SHELL_JOB_WRAPPER_SCRIPT, payload],
                stdout=True,
                stderr=True,
                user="0",
                privileged=True,
                environment={
                    "HOME": f"{backend.workspace_dir}/.home",
                    "UV_CACHE_DIR": f"{backend.workspace_dir}/.cache/uv",
                    "XDG_CACHE_HOME": f"{backend.workspace_dir}/.cache",
                    "TMPDIR": f"{backend.workspace_dir}/.tmp",
                    "TMP": f"{backend.workspace_dir}/.tmp",
                    "TEMP": f"{backend.workspace_dir}/.tmp",
                },
                workdir=backend.workspace_dir,
            )
            exec_id = created["Id"]
            output_stream = api_client.exec_start(exec_id, stream=True, demux=False)
            started = True
            # exec_start(stream=True) 返回的是生成器，必须一条条读完：
            # 不读会导致 HTTP 连接既不关闭也不释放，容器那边的写端最终被阻塞
            for raw_chunk in output_stream:
                if len(diagnostics) < 16_384:
                    diagnostics.extend(raw_chunk[: 16_384 - len(diagnostics)])
                if not started_notified and started_marker in diagnostics:
                    started_notified = True
                    diagnostics = bytearray(
                        bytes(diagnostics).replace(started_marker, b"").strip()
                    )
                    if started_callback is not None:
                        started_callback()
            inspected = api_client.exec_inspect(exec_id)
        except Exception as exc:  # noqa: BLE001
            detail = backend._sanitize_output(str(exc).strip())
            return ShellResult(
                status="interrupted" if started else "failed",
                error=detail or type(exc).__name__,
            )
        finally:
            if output_stream is not None:
                close_exec_stream(output_stream)

        control = self._read_control(control_path)
        # 控制文件才是权威状态。stdout 里只有启动标记和包装脚本的崩溃信息，
        # 业务命令的退出码、是否被截断都写在控制文件里
        if control is None:
            diagnostic_text = diagnostics.decode("utf-8", errors="replace").strip()
            detail = backend._sanitize_output(diagnostic_text)
            return ShellResult(
                status="interrupted" if started else "failed",
                error=detail or "Shell Job 未产生可读取的最终状态",
            )
        control_status = control.get("status")
        exit_code = control.get("exit_code")
        normalized_exit_code = exit_code if isinstance(exit_code, int) else None
        output_truncated = control.get("output_truncated") is True
        if control_status == "failed":
            raw_error = control.get("error")
            return ShellResult(
                status="failed",
                exit_code=normalized_exit_code,
                output_truncated=output_truncated,
                error=backend._sanitize_output(
                    raw_error if isinstance(raw_error, str) else None
                ),
            )
        if control_status != "finished" or normalized_exit_code is None:
            return ShellResult(
                status="interrupted",
                exit_code=normalized_exit_code,
                output_truncated=output_truncated,
                error="Shell Job 最终状态无效",
            )

        output_bytes, read_exit_code = backend._read_limited_file_bytes_unlocked(
            log_path,
            _INLINE_OUTPUT_BYTES + 1,
        )
        inline_truncated = len(output_bytes) > _INLINE_OUTPUT_BYTES
        if inline_truncated:
            # 头尾各留一半再拼：报错通常在末尾，表头和数据形状在开头，
            # 掐中间比直接截尾更有用
            head_bytes = (_INLINE_OUTPUT_BYTES + 1) // 2
            tail_bytes = _INLINE_OUTPUT_BYTES - head_bytes
            tail_output, tail_exit_code = backend._read_limited_file_bytes_unlocked(
                log_path,
                tail_bytes,
                from_end=True,
            )
            output_bytes = (
                output_bytes[:head_bytes]
                + _OUTPUT_TRUNCATION_MARKER
                + tail_output[-tail_bytes:]
            )
            if tail_exit_code != 0:
                read_exit_code = tail_exit_code
        output = output_bytes.decode("utf-8", errors="replace")
        if read_exit_code != 0:
            output = ""
        if inspected.get("ExitCode") is None:
            return ShellResult(
                status="interrupted",
                exit_code=normalized_exit_code,
                output=output,
                output_inline_truncated=inline_truncated,
                output_truncated=output_truncated,
                error="Shell Job 包装进程状态不可用",
            )
        return ShellResult(
            status="completed" if normalized_exit_code == 0 else "failed",
            exit_code=normalized_exit_code,
            output=output,
            output_inline_truncated=inline_truncated,
            output_truncated=output_truncated,
        )