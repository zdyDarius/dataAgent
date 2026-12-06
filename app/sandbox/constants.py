# 文件：app/sandbox/constants.py
"""Docker 沙箱的资源限制与生命周期参数。"""

from app.shared.config.app_config import cfg

# 同一 Docker 主机上的独立部署应使用不同命名空间。
# 它进容器名的前缀，也是 Redis 锁键的一部分：两套环境共用一个 Docker 时互不干扰
DEPLOYMENT_NAMESPACE = "local"
# 归属租约与短锁使用的 Redis，来自 conf/app_config.yaml 的 sandbox.redis_url。
OWNERSHIP_REDIS_URL = cfg.sandbox.redis_url.get_secret_value()
OWNERSHIP_LOCK_TIMEOUT_SECONDS = 60
OWNERSHIP_WAIT_TIMEOUT_SECONDS = 60
# 操作租约 60 秒、每 20 秒续一轮：公网 Redis 抖一次不该让整轮分析作废，
# 租期要留出一次失败的余量；代价是进程崩溃后容器最多多占 30 秒才可回收
OWNERSHIP_LEASE_SECONDS = 60

# 沙箱镜像：自带 python3、常用科学计算库，不含任何业务代码
IMAGE = "dataagent-sandbox:latest"
# 禁网：Agent 生成的代码不允许访问外部，也切断了数据外泄通道
NETWORK_MODE = "none"
# 单容器资源上限：内存 2G、2 个 CPU、最多 256 个进程
# NANO_CPUS 的单位是 10^-9 个 CPU，2_000_000_000 = 2 核（Docker API 的约定纳核）
MEMORY_LIMIT = "2g"
NANO_CPUS = 2_000_000_000
# PID 上限防 fork 炸弹：没有它，一个 while True: fork() 能把宿主机拖死
PIDS_LIMIT = 256
INTERNAL_COMMAND_TIMEOUT_SECONDS = 60
# 单个文件 50MB、单会话总容量 1GB：两个限制服务的对象不同，一个防大文件，一个防堆积
MAX_FILE_BYTES = 50 * 1024 * 1024
MAX_USER_STORAGE_BYTES = 1024 * 1024 * 1024
VOLUME_DRIVER = "local"
# local 驱动不支持硬配额；支持配额的驱动可引用 {max_user_storage_bytes}。
VOLUME_DRIVER_OPTIONS: dict[str, str] = {}

# 同时最多 8 个运行中的容器：超了就让请求排队或复用空闲容器
MAX_RUNNING_CONTAINERS = 8
# 空闲 10 分钟停容器（保留数据卷）、空闲 1 小时删容器、每 60 秒扫一次
# 停与删分开：停只是省 CPU，删才释放容器名；数据卷两者都不动
IDLE_STOP_SECONDS = 600
IDLE_REMOVE_SECONDS = 3600
CLEANUP_INTERVAL_SECONDS = 60
CLEANUP_FAILURE_ALERT_THRESHOLD = 3
STOP_CONTAINERS_ON_SHUTDOWN = True