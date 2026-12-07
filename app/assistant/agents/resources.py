# 文件：app/assistant/agents/resources.py
"""随应用加载的静态提示词与技能资源路径。"""

from pathlib import Path

from app.shared.contracts.analysis import AGENT_TYPES

# parents[3]：resources.py 位于 app/assistant/agents/ 下，往上三层才是项目根，
# 再进 resources/assistant。用 __file__ 推导而不是相对 cwd，
# 保证从任何目录启动都能找到资源
ASSISTANT_RESOURCES_DIR = (
    Path(__file__).resolve().parents[3] / "resources" / "assistant"
)

# 键是角色名：planner 加三个 Specialist。AGENT_TYPES 是唯一来源，
# 新增一个角色只需在这里加目录并在 contracts 里加字面量，不用改装配代码
SYSTEM_PROMPTS = {
    role: (ASSISTANT_RESOURCES_DIR / role / "prompt.md")
    .read_text(encoding="utf-8")
    .strip()
    for role in ("planner", *AGENT_TYPES)
}
# 两个常量都在导入期求值：提示词是随代码发布的静态资源，缺文件应该在启动时
# 立刻炸掉，而不是等第一次对话跑到一半才发现 prompt.md 没打进去
TITLE_PROMPT = (ASSISTANT_RESOURCES_DIR / "title.md").read_text(encoding="utf-8")