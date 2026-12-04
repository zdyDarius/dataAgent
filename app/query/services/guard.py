# 文件：app/query/services/guard.py
"""只读分析 SQL 的安全校验服务
静态检查，不连接数据库、无IO；相同SQL的校验结果固定，可缓存、可单元测试
"""
from typing import cast

import sqlglot
from sqlglot import Expr, exp
from sqlglot.errors import ParseError

from app.query.models.validation import (
    QueryValidationResult,
)

# 黑名单：禁止的节点类型（增删改、锁、hint、变量赋值等）
FORBIDDEN_NODE_TYPES = (
    exp.DDL,
    exp.DML,
    exp.Command,
    exp.Into,
    exp.Lock,
    exp.Hint,
    exp.Parameter,
    exp.SessionParameter,
    exp.Placeholder,
    exp.PropertyEQ,
)

# 黑名单：有副作用的危险函数
FORBIDDEN_FUNC_NAMES = {
    "benchmark",
    "get_lock",
    "load_file",
    "master_pos_wait",
    "release_all_locks",
    "release_lock",
    "sleep",
    "sys_exec",
    "sys_eval",
}


class QueryGuardService:
    """SQL只读校验入口类
    调用链路：执行器 execution_handler.execute → QueryGuardService.check()
    """
    def check(self, sql: str) -> QueryValidationResult:
        """SQL校验总入口
        1. 先解析SQL，校验单条语句
        2. 单独处理SHOW语句：仅放行 SHOW TABLES
        3. 其余SQL走只读语法检查
        4. 校验全部通过，返回Doris方言归一化后的SQL；存在报错则返回错误信息
        """
        expression, issues = self._parse_single_query(sql)

        # 解析失败，直接返回结果
        if expression is None:
            return QueryValidationResult(
                valid=not issues, normalized_sql=None, issues=issues
            )

        # 处理SHOW语句：只允许查看表列表
        if isinstance(expression, exp.Show):
            if str(expression.this).casefold() != "tables":
                issues.append("目录查询仅允许 SHOW TABLES")
        else:
            # 普通查询，执行只读语法检查
            issues.extend(self._check_readonly(expression))

        # 校验全部合法，输出归一化SQL
        return QueryValidationResult(
            valid=not issues,
            normalized_sql=expression.sql(dialect="doris", pretty=False) if not issues else None,
            issues=issues,
        )

    @staticmethod
    def _parse_single_query(sql: str) -> tuple[Expr | None, list[str]]:
        """解析SQL，强制只允许1条有效语句
        过滤空输入、语法错误、多条SQL注入
        """
        # 空SQL直接拦截
        if not sql.strip():
            return None, ["SQL 语句不能为空"]
        try:
            parsed = sqlglot.parse(sql, read="doris")
        except ParseError as e:
            return None, [f"SQL 语法解析失败:{e}"]

        # 过滤空节点（新版sqlglot末尾分号不会单独生成节点，这里兼容边界脏输入）
        statements = [s for s in parsed if s is not None]

        # 禁止多条SQL
        if len(statements) != 1:
            return None, ["仅允许执行单条 SQL 语句"]

        return statements[0], []

    @staticmethod
    def _check_readonly(expression: Expr) -> list[str]:
        """只读SQL核心校验
        两层校验：1. 语句必须是查询类型 2. 遍历语法树拦截危险节点、危险函数
        """
        issues: list[str] = []

        # 第一层：顶层必须是查询语句（SELECT / WITH / UNION）
        if not isinstance(expression, exp.Query):
            issues.append("仅允许执行 SELECT 或 WITH 只读查询语句")
            return issues

        forbidden_keys = set()
        # 第二层：递归遍历整棵语法树，包含CTE、子查询内部
        for node in expression.walk():
            # 命中黑名单节点，记录
            if isinstance(node, FORBIDDEN_NODE_TYPES):
                forbidden_keys.add(node.key)

        if forbidden_keys:
            issues.append(f"查询包含禁止的节点: {', '.join(sorted(forbidden_keys))}")

        # 第三层：扫描所有函数，拦截带副作用的危险函数
        # casefold 统一大小写，Sleep / SLEEP / sleep 都能匹配拦截
        func_nodes = expression.find_all(exp.Func)
        hit_funcs = {f.name.casefold() for f in func_nodes} & FORBIDDEN_FUNC_NAMES
        if hit_funcs:
            issues.append(f"查询包含禁止的函数: {', '.join(sorted(hit_funcs))}")

        return issues