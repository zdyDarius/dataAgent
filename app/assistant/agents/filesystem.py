# 文件：app/assistant/agents/filesystem.py
"""Agent 文件系统装配：容器工作区 + 只读技能目录 → 一棵逻辑文件树。"""

from pathlib import PurePosixPath

from deepagents import FilesystemMiddleware
from deepagents.backends import CompositeBackend, FilesystemBackend
from deepagents.backends.protocol import BackendProtocol
from deepagents.middleware.filesystem import FilesystemPermission, FsToolName

from app.assistant.agents.resources import ASSISTANT_RESOURCES_DIR
from app.sandbox.backend import DockerSandboxBackend
from app.sandbox.paths import SandboxReadonlyMount
from app.shared.contracts.analysis import AgentType

_AGENT_SKILLS_MOUNT_ROOT = "/skills"


def agent_skills_mount_path(agent_type: AgentType) -> str:
    """返回角色的技能挂载点：Agent 文件树里的逻辑路径，不是磁盘路径。

    参数：
        agent_type: AgentType —— 角色名，目前只有 "analyst" 用到
    返回：
        str —— 形如 "/skills/analyst/" 的逻辑挂载点
    步骤：
        1. 常量 "/skills" + 角色名 + "/" 拼成 f-string
        2. 尾斜杠统一带上：下面的权限规则要拼成 "/skills/analyst/**"，
           两处写法对齐，读代码能一眼看出是同一个前缀
    """
    return f"{_AGENT_SKILLS_MOUNT_ROOT}/{agent_type}/"


def build_agent_filesystem(
    backend: DockerSandboxBackend,
    *,
    tools: list[FsToolName] | None = None,
    skill_mount: SandboxReadonlyMount | None = None,
) -> FilesystemMiddleware:
    """把一个角色的文件系统装成中间件：容器工作区 + 可选只读技能目录。

    参数：
        backend: DockerSandboxBackend —— 本会话的容器后端，提供 workspace_dir
        tools: list[FsToolName] | None —— 开放的文件工具；None = 读写改三件套，
            Planner 只传 ["read_file"]
        skill_mount: SandboxReadonlyMount | None —— 技能目录的宿主路径 + 挂载点；
            None 表示这个角色没有技能（planner/explorer/reviewer 都传 None）
    返回：
        FilesystemMiddleware —— .backend 是拼好的 CompositeBackend，
            create_deep_agent 直接拿它当 backend
    步骤：
        1. 从 backend 取容器工作区 workspace_dir，同时留作 artifacts_root
        2. skill_mount 不为空时，加一条路由、一条禁写规则
        3. CompositeBackend 用 default + routes 拼成一棵逻辑树
        4. 把 workspace_dir 填进 system_prompt，连同 tools、permissions 装中间件
    """
    # 示例："/data/6f1d1f11-8f2a-4a5e-9d31-1c0d3b7b7a11"
    # = "/data/" + 会话 UUID，四个角色共用同一个目录
    workspace_dir = backend.workspace_dir
    permissions: list[FilesystemPermission] = []
    routes: dict[str, BackendProtocol] = {}
    if skill_mount is not None:
        # ── ① 只有 analyst 进这块；其余三个角色 skill_mount=None，两个容器留空
        #
        # ── ② 两个"地址"不是一回事，别混：
        #   skill_mount.source  宿主机真实目录（Path，构造时已 resolve 成绝对路径）
        #     /app/resources/assistant/analyst/skills    ← 文件真实住在这里
        #   skill_mount.target  逻辑挂载点（PurePosixPath）
        #     /skills/analyst/   ← 容器和宿主机上都没有这个目录，它只是个名字
        #
        # ── ③ mount_path 不是地址，是 CompositeBackend 的前缀键；
        #   target 是 PurePosixPath，构造时已吃掉重复斜杠和尾斜杠，
        #   末尾补一个 "/"：下面权限要拼成 "/skills/analyst/**"，
        #   少了斜杠只匹配目录本身，子文件拦不住
        mount_path = f"{skill_mount.target}/"
        routes[mount_path] = FilesystemBackend(
            # ── ④ 同一个文件，两侧的名字对一遍：
            #   Agent 读： /skills/analyst/analysis/SKILL.md
            #             = mount_path + "analysis/SKILL.md"
            #   实际打开： .../resources/assistant/analyst/skills/analysis/SKILL.md
            #             = source + "analysis/SKILL.md"
            #   CompositeBackend 先剥掉 "/skills/analyst/"，再把剩下的转进来
            root_dir=skill_mount.source,
            # virtual_mode：把 source 当虚拟根，剥剩下的 "/analysis/SKILL.md"
            # 直接拼到 source 下；顺带挡住 ".." 和 "~" 穿越
            virtual_mode=True,
        )
        permissions.append(
            FilesystemPermission(
                operations=["write"],
                paths=[f"{mount_path}**"],  # "/skills/analyst/**"
                mode="deny",  # 技能只读：LLM 写被中间件拦，shell 也碰不到宿主目录
            )
        )
    resolved_backend = CompositeBackend(
        # ── ⑤ 两棵树拼成一棵：default 兜底其余路径，routes 按前缀分流
        default=backend,  # 容器那半边：/data/6f1d… 读写都走容器
        routes=routes,  # 本机那半边：/skills/analyst/ 走 FilesystemBackend
        artifacts_root=workspace_dir,  # 交付产物以它为根（用户能下载的文件）
    )
    # ── ⑥ system_prompt 里的 {workspace_dir} 会插值成真实路径，不是占位符
    return FilesystemMiddleware(
        backend=resolved_backend,
        system_prompt=f"""## 沙箱路径

当前会话工作目录是 `{workspace_dir}`。

- 文件工具和 `shell` 使用同一套容器路径：相对路径从当前会话工作目录解析，绝对路径直接使用。
- 所有 Agent 共用当前会话目录；写入或编辑文件时只能修改该目录，避免覆盖其他任务的同名文件。
- 跨 Agent 传递文件使用完整绝对路径。
- 内置技能位于只读 `/skills/...`。

## 文件交付

- 交付文件必须已写入当前会话目录并确认存在，使用工具返回或经 shell 确认的完整绝对路径。
- 每个交付标记独占一行：`[[DATAAGENT_ARTIFACT:<absolute_path>]]`。不要放在列表、表格或代码块中，文件用途在正文另行说明。
""",
        # Planner 传 ["read_file"]（只读）；三个 Specialist 不传 → 默认读写改三件套
        tools=tools if tools is not None else ["read_file", "write_file", "edit_file"],
        _permissions=permissions,
    )