# 文件：app/sandbox/scripts.py
"""容器内的 Shell 执行、进程组取消与文件操作脚本。

本模块只有 5 个模块级名字：1 个标记常量 + 4 段 Python 源码字符串。
宿主侧不执行它，只把这些字符串当 -c 的参数交给 docker exec，
由容器里的 python3 编译执行；容器内不存在与它对应的 .py 文件。
"""

# 宿主侧靠这一行判断"命令真的起来了"。
# 它之前的输出属于沙箱自身（降权失败、目录属主不对），之后才是用户命令的输出，
# 所以必须独占一行且立即 flush，不能被缓冲吞掉
_SHELL_JOB_STARTED_MARKER = "__DATAAGENT_SHELL_JOB_STARTED__"

# =============================================================================
# ① 执行命令的主脚本
# 调用方：shell_runner._run_unlocked，以 root 身份启动
# 参数：sys.argv[1] = base64(json) 的 payload
# 退出码：用户命令的退出码原样透传（0~255）；被信号杀转 128+signal；自身异常固定 125
# =============================================================================
_SHELL_JOB_WRAPPER_SCRIPT = r"""
import base64
import json
import os
import secrets
import signal
import stat
import subprocess
import sys
import time

# 唯一的入参：base64 之后的 JSON。不能直接从命令行拿原始命令，
# 因为引号、换行、中文会被 Docker API 的参数解析再解释一遍
payload = json.loads(base64.b64decode(sys.argv[1]).decode())
workspace = payload["workspace"]        # /data/<conversation_id>，会话工作区
staging = payload["staging"]            # /data/.dataagent-staging，模型看不到的暂存区
job_id = payload["job_id"]              # 本次执行的任务 id，日志和控制文件都以它命名
command = payload["command"]            # 用户命令原文，交给 /bin/sh -lc
owner_uid = int(payload["owner_uid"])    # 会话 UID，工作区与产物都必须归它
owner_gid = int(payload["owner_gid"])
file_mode = int(payload["file_mode"])            # 0o600，产物只有属主可读写
directory_mode = int(payload["directory_mode"])  # 0o700，目录只有属主可进入
max_file_bytes = int(payload["max_file_bytes"])  # 日志上限，默认 50MB，超了就截断
control_name = f"{job_id}.json"
# 三个资源先置 None：except / finally 里要判断"有没有成功创建"，
# 不加这个判断会在建目录阶段就失败时抛 UnboundLocalError，把真实异常吃掉
control_fd = None
log_fd = None
process = None


def open_owned_directory(parent_fd, name):
    # 在 parent_fd 下建一个子目录并返回它的 fd，属主/权限都对齐会话 UID。
    # 全程用 dir_fd + O_NOFOLLOW 走相对路径：中途有人把某一级换成软链，
    # open 会直接 ELOOP 失败，而不是写到软链指向的别处去
    try:
        os.mkdir(name, mode=directory_mode, dir_fd=parent_fd)
    except FileExistsError:
        # 已存在是正常情况（第二次执行同一个会话的命令），继续往下校验属主
        pass
    child_fd = os.open(
        name,
        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
        dir_fd=parent_fd,
    )
    child_stat = os.fstat(child_fd)
    if not stat.S_ISDIR(child_stat.st_mode):
        raise OSError("shell job log directory is invalid")
    if child_stat.st_uid != owner_uid or child_stat.st_gid != owner_gid:
        # 属主不对就改回来：用户代码可能自己建过这个目录
        os.fchown(child_fd, owner_uid, owner_gid)
    os.fchmod(child_fd, directory_mode)
    return child_fd


def write_control(data):
    # 写控制文件。宿主侧可能随时来读，所以必须原子：
    # 先写一个随机名的临时文件，再用 os.replace 换名。
    # 直接原地写会出现"读到半截 JSON"的窗口
    temporary_name = f".{job_id}.{secrets.token_hex(8)}.tmp"
    temporary_fd = os.open(
        temporary_name,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
        0o600,
        dir_fd=control_fd,
    )
    try:
        # 紧凑分隔符：控制文件越小，宿主轮询时读得越快
        content = json.dumps(data, separators=(",", ":")).encode()
        # os.write 可能只写一部分，必须循环到写完
        view = memoryview(content)
        while view:
            count = os.write(temporary_fd, view)
            view = view[count:]
    finally:
        os.close(temporary_fd)
    os.replace(
        temporary_name,
        control_name,
        src_dir_fd=control_fd,
        dst_dir_fd=control_fd,
    )


def demote_child():
    # 作为 Popen 的 preexec_fn：在 fork 之后、exec 之前执行，作用是降权。
    # 顺序绝对不能换：setuid 一成功就再也改不了附加组，
    # 先 setuid 会把 root 的附加组留在进程里，等于降权白做
    os.setgroups([])
    os.setgid(owner_gid)
    os.setuid(owner_uid)
    os.umask(int(payload["umask"]))


def process_group_alive(pgid):
    # 判断整个进程组是否还有活着的成员。容器里没有 ps，只能读 /proc。
    # /proc/<pid>/stat 格式是 "pid (comm) state ppid pgrp ..."，
    # comm 里可能有空格和括号，所以从最后一个 ')' 之后开始切字段
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            with open(f"/proc/{entry.name}/stat", "r") as stat_file:
                stat_line = stat_file.read()
            fields = stat_line[stat_line.rfind(")") + 2:].split()
            # fields[0]=state、fields[2]=pgrp；Z 是僵尸（已退出等回收），不算活着。
            # 必须按进程组判而不是只看主进程：用户命令可能是 sh -c "a & b"，
            # 主 sh 退了子进程还在写文件
            if len(fields) >= 3 and int(fields[2]) == pgid and fields[0] != "Z":
                return True
        except (FileNotFoundError, PermissionError, ValueError):
            # 进程在这一瞬间退出了，/proc 里已经没了，跳过
            continue
    return False


try:
    # ---- 第一步：验工作区 ----
    # 工作区必须是真实目录、属主必须是会话 UID。否则用户可能把自己指向别人的
    # 工作区，把命令输出写进别人的会话
    workspace_fd = os.open(
        workspace,
        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
    )
    try:
        workspace_stat = os.fstat(workspace_fd)
        if (
            not stat.S_ISDIR(workspace_stat.st_mode)
            or workspace_stat.st_uid != owner_uid
            or workspace_stat.st_gid != owner_gid
        ):
            raise PermissionError("shell job workspace owner is invalid")
        # ---- 第二步：建日志目录 ----
        # <workspace>/large_tool_results/shell_jobs/<job_id>.log
        # 日志放在工作区里（而不是 staging），因为要回给模型看
        large_results_fd = open_owned_directory(workspace_fd, "large_tool_results")
        try:
            logs_fd = open_owned_directory(large_results_fd, "shell_jobs")
            try:
                log_fd = os.open(
                    f"{job_id}.log",
                    os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW,
                    file_mode,
                    dir_fd=logs_fd,
                )
                # 建完再 chown 一次：mkdir 的 mode 会被 umask 削，
                # 而新建文件的属主是当前进程（root），所以两个都要显式设
                os.fchown(log_fd, owner_uid, owner_gid)
                os.fchmod(log_fd, file_mode)
            finally:
                # fd 用完立刻关，逐层往回关，避免执行十分钟里一直占着
                os.close(logs_fd)
        finally:
            os.close(large_results_fd)
    finally:
        os.close(workspace_fd)

    # ---- 第三步：建控制目录 ----
    # <staging>/shell_jobs/ 属主必须是 root、权限 0700：
    # 模型只能访问自己的工作区，碰不到 staging，
    # 于是也就没法伪造一个"我成功了"的控制文件
    control_fd = os.open(
        staging,
        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
    )
    try:
        os.mkdir("shell_jobs", mode=0o700, dir_fd=control_fd)
    except FileExistsError:
        pass
    shell_control_fd = os.open(
        "shell_jobs",
        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
        dir_fd=control_fd,
    )
    os.close(control_fd)
    control_fd = shell_control_fd
    control_stat = os.fstat(control_fd)
    if control_stat.st_uid != 0 or control_stat.st_gid != 0:
        raise PermissionError("shell job control directory owner is invalid")
    os.fchmod(control_fd, 0o700)

    # ---- 第四步：降权起子进程 ----
    # start_new_session=True：新进程组 + 新会话，pgid == process.pid，
    # 取消时才能 killpg 一锅端；不给的话子进程和 wrapper 同组，会连自己一起杀
    # stderr 并进 stdout：容器里只维护一个输出通道，日志就是完整现场
    # preexec_fn=demote_child：fork 之后 exec 之前把身份从 root 降到会话 UID
    process = subprocess.Popen(
        ["/bin/sh", "-lc", command],
        cwd=workspace,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        preexec_fn=demote_child,
    )
    # 先把 pgid 告诉宿主，宿主才能取消；顺序不能反——
    # 反了会出现"命令已经在跑但宿主不知道 pid"的窗口，取消不掉
    write_control({"status": "running", "pgid": process.pid})
    # 打印启动标记：宿主在输出里看到它，说明沙箱本身没问题
    print("__DATAAGENT_SHELL_JOB_STARTED__", flush=True)
    # ---- 第五步：边读边写日志 ----
    retained = 0
    output_truncated = False
    while True:
        # 64KB 一块地读，不能 read() 全读：几十 MB 的输出会把容器内存吃满
        chunk = process.stdout.read(65536)
        if not chunk:
            break
        remaining = max_file_bytes - retained
        if remaining > 0:
            written = chunk[:remaining]
            view = memoryview(written)
            while view:
                count = os.write(log_fd, view)
                view = view[count:]
            retained += len(written)
        if len(chunk) > max(remaining, 0):
            # 超了上限只标记、不报错：命令照跑完，上层看 output_truncated 决定怎么说
            output_truncated = True
    exit_code = process.wait()
    # 主进程退了还要等整个进程组：后台子进程可能还在往 stdout 写，
    # 这时候关日志会截断尾部（比如 nohup 起的任务最后几行）
    while process_group_alive(process.pid):
        time.sleep(0.05)
    # 终态以控制文件为准，宿主不解析 stdout：退出码、是否截断都写在这里
    write_control(
        {
            "status": "finished",
            "pgid": process.pid,
            "exit_code": exit_code,
            "output_truncated": output_truncated,
        }
    )
except BaseException as error:
    # 连 KeyboardInterrupt / SystemExit 一起接：wrapper 中途被打断也必须留下 failed，
    # 否则宿主只能靠超时判断，分不清是命令崩了还是沙箱崩了
    if control_fd is not None:
        try:
            write_control(
                {
                    "status": "failed",
                    "pgid": process.pid if process is not None else None,
                    "exit_code": None,
                    "output_truncated": False,
                    "error": f"{type(error).__name__}: {error}",
                }
            )
        except BaseException:
            # 控制文件都写不进去，只能放弃：再抛异常会盖掉原始错误
            pass
    if process is not None and process.poll() is None:
        # 子进程可能已经在跑用户命令了，必须一起收掉，
        # 否则 wrapper 退出了它还在后台写文件
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
    # 125 是"沙箱内部错误"的约定码，和用户命令自己的 1/2/127 区分开
    sys.exit(125)
finally:
    if log_fd is not None:
        os.close(log_fd)
    if control_fd is not None:
        os.close(control_fd)

# 退出码归一到 0~255：被信号杀死时 Python 给的是负数，按 Shell 惯例转成 128+signal
sys.exit(exit_code if 0 <= exit_code <= 255 else 128 + abs(exit_code))
""".strip()


# =============================================================================
# ② 取消脚本
# 调用方：shell_runner.cancel，以 root 身份启动（要杀别人的进程，低 UID 做不到）
# 参数：sys.argv[1] = 控制文件路径；sys.argv[2] = 宽限秒数
# 任何"看起来不该杀"的情况都 exit 0 静默退出：取消是尽力而为，不能误杀
# =============================================================================
_CANCEL_SHELL_JOB_SCRIPT = r"""
import json
import os
import signal
import sys
import time

control_path = sys.argv[1]
grace_seconds = float(sys.argv[2])


def process_group_alive(pgid):
    # 和执行脚本里的同名函数逻辑一致：扫 /proc 找 pgrp == pgid 且非僵尸的进程。
    # 复制一份而不共享，是因为四段脚本各自独立运行，容器里没有公共模块
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            with open(f"/proc/{entry.name}/stat", "r") as stat_file:
                stat_line = stat_file.read()
            fields = stat_line[stat_line.rfind(")") + 2:].split()
            if len(fields) >= 3 and int(fields[2]) == pgid and fields[0] != "Z":
                return True
        except (FileNotFoundError, PermissionError, ValueError):
            continue
    return False


try:
    control_fd = os.open(control_path, os.O_RDONLY | os.O_NOFOLLOW)
except FileNotFoundError:
    # 控制文件不存在 = 任务还没真正起来（或已经被清理），没什么可杀
    sys.exit(0)
try:
    with os.fdopen(control_fd, "r") as control_file:
        state = json.load(control_file)
except (OSError, ValueError):
    # 文件写坏了也只说明状态未知，不冒进杀进程
    sys.exit(0)

if state.get("status") != "running":
    # 只有 running 才有 pgid 可杀；finished/failed 说明主流程已经收过尾了
    sys.exit(0)
pgid = state.get("pgid")
if not isinstance(pgid, int) or pgid <= 1:
    # pgid=0 会杀整个会话（包括 wrapper 自己），pgid=1 会杀 init，都不合法
    sys.exit(0)

try:
    # 第一级：SIGTERM，让程序有机会清理（比如 pandas 写 CSV 写到一半，要收尾才能不损坏文件）
    os.killpg(pgid, signal.SIGTERM)
except ProcessLookupError:
    # 刚刚自己退出了，正是想要的结果
    sys.exit(0)

# 轮询等进程组消失，最多等 grace_seconds
deadline = time.monotonic() + grace_seconds
while time.monotonic() < deadline:
    if not process_group_alive(pgid):
        sys.exit(0)
    time.sleep(0.05)

try:
    # 第二级：SIGKILL，兜底。ignore SIGTERM 的程序只能这么收
    os.killpg(pgid, signal.SIGKILL)
except ProcessLookupError:
    pass
# 再等一轮确认，等不及就直接返回——反正已经发了 SIGKILL，内核迁移到不可中断睡眠也就这样了
deadline = time.monotonic() + grace_seconds
while time.monotonic() < deadline:
    if not process_group_alive(pgid):
        sys.exit(0)
    time.sleep(0.05)
""".strip()


# =============================================================================
# ③ 上传落地脚本
# 调用方：archive._put_archive，以 root 身份启动（只有它能改属主）
# 参数：sys.argv[1] = base64(json) 的 payload
# 上传分两步：宿主写文件到暂存区（root 属主，宿主能随便写）→
# 本脚本 chown 成会话 UID 再搬进工作区。这样宿主机永远不需要知道、也不需要
# 使用会话的 UID，权限边界只由容器内的 root 脚本维护
# =============================================================================
_COMMIT_UPLOAD_SCRIPT = """
import base64
import json
import os
import stat
import sys

payload = json.loads(base64.b64decode(sys.argv[1]).decode())
root = payload["root"]                          # 工作区根目录 /data/<conversation_id>
source = payload["source"]                      # 暂存区里的临时文件绝对路径
owner_uid = int(payload["owner_uid"])
owner_gid = int(payload["owner_gid"])
file_mode = int(payload["file_mode"])
directory_mode = int(payload["directory_mode"])
# 目标路径是相对工作区的，拆成各级目录逐段走，任何一级都不允许是软链
parts = payload["relative_target"].split("/")
source_fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW)
try:
    if not stat.S_ISREG(os.fstat(source_fd).st_mode):
        raise OSError("暂存文件无效")
    # 先改属主再搬：搬过去之后再 chown 也会有短暂窗口期里属主是 root，
    # 用户代码这个瞬间读不到自己的文件
    os.fchown(source_fd, owner_uid, owner_gid)
    os.fchmod(source_fd, file_mode)
finally:
    os.close(source_fd)
root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
# 从工作区开始逐级下钻，directory_fd 始终指向"当前这一级目录"
directory_fd = os.dup(root_fd)
try:
    root_stat = os.fstat(root_fd)
    if (
        not stat.S_ISDIR(root_stat.st_mode)
        or root_stat.st_uid != owner_uid
        or root_stat.st_gid != owner_gid
    ):
        raise PermissionError("工作区所有者无效")
    for component in parts[:-1]:
        created = False
        try:
            os.mkdir(component, mode=directory_mode, dir_fd=directory_fd)
            created = True
        except FileExistsError:
            pass
        next_fd = os.open(
            component,
            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
            dir_fd=directory_fd,
        )
        if created:
            # 自己建的目录要显式改属主（新建时属主是 root）
            os.fchown(next_fd, owner_uid, owner_gid)
            os.fchmod(next_fd, directory_mode)
        next_stat = os.fstat(next_fd)
        if next_stat.st_uid != owner_uid or next_stat.st_gid != owner_gid:
            # 已存在的目录属主不是会话 UID，说明路径被占了，直接拒绝
            raise PermissionError("目标目录所有者无效")
        os.close(directory_fd)
        directory_fd = next_fd
    # os.replace 在同目录内是原子的：要么看到旧文件、要么看到新文件，
    # 不会有"文件写了一半"的中间态被用户代码读到
    os.replace(
        source,
        parts[-1],
        src_dir_fd=None,
        dst_dir_fd=directory_fd,
    )
finally:
    os.close(directory_fd)
    os.close(root_fd)
""".strip()


# =============================================================================
# ④ 大文件编辑脚本
# 调用方：backend._edit_file，以会话 UID 运行（只碰自己工作区里的文件，不需要 root）
# 参数：sys.argv[1] = base64(json) 的 payload
# old/new 两段文本由宿主先写进容器的临时文件再传路径进来：文本可能几十 KB，
# 放命令行会因为参数长度上限被截断
# 输出固定是 print(json.dumps(...))，宿主按里面的 error 字段分支处理
# =============================================================================
_LARGE_EDIT_SCRIPT = """
import base64
import json
import os
import stat
import sys

payload = json.loads(base64.b64decode(sys.argv[1]).decode())
try:
    with open(payload["old"], "rb") as old_file:
        old = old_file.read().decode("utf-8")
    with open(payload["new"], "rb") as new_file:
        new = new_file.read().decode("utf-8")
    target_stat = os.stat(payload["target"])
    if not stat.S_ISREG(target_stat.st_mode):
        # 目录、设备文件一律不碰
        print(json.dumps({"error": "not_a_file"}))
        sys.exit(0)
    with open(payload["target"], "rb") as target_file:
        content = target_file.read().decode("utf-8")

    # 三种换行组合各准备一份：用户给的 old 片段和文件本身的换行符可能不一致
    # （一个来自 Git checkout 的 LF 文件，一个来自粘贴的 CRLF 文本）
    old_crlf = old.replace("\\r\\n", "\\n").replace("\\n", "\\r\\n")
    old_lf = old.replace("\\r\\n", "\\n")
    new_crlf = new.replace("\\r\\n", "\\n").replace("\\n", "\\r\\n")
    new_lf = new.replace("\\r\\n", "\\n")
    count = 0
    matched_old, matched_new = old, new
    # 按"原样 → CRLF → LF"的顺序试，第一个能匹配上的就用它，
    # 并用同一套换行规则生成替换文本，避免替换后文件换行符被搞混
    for candidate_old, candidate_new in (
        (old, new),
        (old_crlf, new_crlf),
        (old_lf, new_lf),
    ):
        candidate_count = content.count(candidate_old)
        if candidate_count:
            matched_old = candidate_old
            matched_new = candidate_new
            count = candidate_count
            break
    if count == 0:
        # 找不到原文，最常见的原因是 old 片段前导空白/换行对不上
        print(json.dumps({"error": "string_not_found"}))
    elif count > 1 and not payload["replace_all"]:
        # 命中多处但没开 replace_all：报出命中次数让上层去提问，
        # 不做"猜你要改哪个"这种擅自决定
        print(json.dumps({"error": "multiple_occurrences", "count": count}))
    else:
        # replace_all 时全改，否则只改第一处
        updated = (
            content.replace(matched_old, matched_new)
            if payload["replace_all"]
            else content.replace(matched_old, matched_new, 1)
        )
        updated_bytes = updated.encode("utf-8")
        # 替换后可能变大（new 比 old 长），超过上限就拒绝写，别把工作区撑爆
        if len(updated_bytes) > payload["max_file_bytes"]:
            print(json.dumps({"error": "file_too_large"}))
            sys.exit(0)
        with open(payload["target"], "wb") as target_file:
            target_file.write(updated_bytes)
        print(json.dumps({"count": count}))
except FileNotFoundError:
    print(json.dumps({"error": "file_not_found"}))
except PermissionError:
    # 目标文件不归当前 UID，或者父目录没有写权限
    print(json.dumps({"error": "permission_denied"}))
except UnicodeDecodeError:
    # 二进制文件（xlsx、png）用 utf-8 解不开，明确告诉上层"这不是文本"
    print(json.dumps({"error": "not_a_text_file"}))
finally:
    # 无论成败都删临时文件：它们留在工作区里会污染用户的目录列表
    for path in (payload["old"], payload["new"]):
        try:
            os.remove(path)
        except OSError:
            pass
""".strip()