# 文件：app/query/services/executor.py
"""受控只读查询执行与会话产物写入。"""

import base64
import csv
import json
import re
import tempfile
import unicodedata
from contextlib import aclosing
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from io import TextIOWrapper
from typing import Any, TextIO
from uuid import UUID, uuid4

from app.query.errors import QueryResultShapeError
from app.query.models.execution import (
    AnalysisQueryResult,
    QueryExecutionOptions,
)
from app.query.repositories.doris import DorisQueryRepository
from app.sandbox.manager import DockerSandboxManager

# 样例文本截断上限，样例只给模型预览，避免占用上下文
_SAMPLE_STRING_MAX_CHARS = 512


class AnalysisQueryService:
    """流式执行已通过校验的SQL，写入沙箱会话。
    采用临时文件落盘，内存只保留少量预览样例，支持百万行大数据，不会撑爆内存。
    """

    def __init__(
        self,
        query_repo: DorisQueryRepository,
        artifact_store: DockerSandboxManager,
        options: QueryExecutionOptions,
    ) -> None:
        """初始化只读查询服务。"""
        self._query_repo = query_repo
        self._artifact_store = artifact_store
        self._options = options

    async def execute(
        self,
        user_id: int,
        conversation_id: UUID,
        sql: str,
        *,
        purpose: str,
    ) -> AnalysisQueryResult:
        """执行已校验SQL，生成CSV并上传沙箱，返回结果摘要。
        purpose：模型生成的描述，用来生成文件名
        """
        normalized = purpose.strip()
        # 文件名清洗：中文、字母、数字保留，连续符号合并成单个下划线
        # 销售 # GVM -> 销售_GVM
        stem = re.sub(r"[\W_]+", "_", normalized).strip("_") or "query_result"
        # 追加uuid，防止同名查询覆盖旧文件
        relative_path = f"{stem}_{uuid4().hex}.csv"

        # 同时管理两个资源：底层二进制临时文件 + 上层文本包装流
        # w+b：底层二进制模式，给上传接口提供原生字节流；换行、编码交给TextIOWrapper统一管控
        with (
            tempfile.TemporaryFile(mode="w+b") as temporary_file,
            TextIOWrapper(temporary_file, encoding="utf-8", newline="") as csv_file,
        ):
            # 流式写CSV，同时收集列名、总行数、预览样例
            summary = await self._execute_to_csv(csv_file, sql)
            # 把TextIOWrapper缓冲区数据刷到底层二进制文件
            csv_file.flush()
            # 光标挪回文件开头，否则上传读到空内容
            temporary_file.seek(0)
            # 上传到沙箱工件存储
            artifact_path = await self._artifact_store.write_artifact(
                user_id,
                conversation_id,
                relative_path,
                temporary_file,
            )

        return AnalysisQueryResult(
            path=artifact_path,
            columns=summary.columns,
            row_count=summary.row_count,
            sample=summary.sample,
        )

    async def _execute_to_csv(
        self,
        csv_file: TextIO,
        sql: str,
    ) -> "_QuerySummary":
        """
        流式拉取Doris结果写入CSV，内存只保留固定条数预览样例。
        csv库基础说明：
            csv.writer：CSV写入器对象，自动处理逗号、引号转义，不用自己拼接csv字符串
            writerow(可迭代对象)：写入一行，序列里每一项对应CSV一个单元格，自动换行
        这里流程：
            1. 初始化csv.writer
            2. 遍历流式批次，第一批先写表头
            3. 逐行调用writerow写入数据
            4. 顺便收集少量预览样例
        """
        writer = csv.writer(csv_file, lineterminator="\n")
        column_names: tuple[str, ...] | None = None
        sample: list[dict[str, Any]] = []
        row_count = 0

        # aclosing说明：stream返回的是【异步生成器】，普通生成器退出自动回收；
        # 异步生成器必须手动调用aclose()才能释放数据库游标、连接资源；
        # aclosing 就是保证无论正常结束还是异常报错，都会执行aclose，防止连接泄漏
        async with aclosing(self._query_repo.stream(sql, self._options)) as batches:
            async for batch in batches:
                if column_names is None:
                    # 第一批数据确定表头，校验列名不能大小写重复
                    column_names = batch.column_names
                    # writerow( () [] 迭代器器都可以 只要是可迭代对象都可以)
                    writer.writerow(_csv_value(name) for name in column_names)
                elif batch.column_names != column_names:
                    # 流式过程中列结构不能变，否则CSV无法解析
                    raise QueryResultShapeError("流式查询各批次返回的列结构不一致")

                for row in batch.rows:
                    writer.writerow(_csv_value(value) for value in row)
                    # 样例数量没到上限，才存入内存
                    if len(sample) < self._options.sample_rows:
                        sample.append(
                            {
                                name: _summary_value(value)
                                for name, value in zip(column_names, row, strict=True)
                            }
                        )
                    row_count += 1

        # 没有拿到任何字段元数据，查询异常
        if column_names is None:
            raise QueryResultShapeError("数据库未返回有效的结果元数据")

        return _QuerySummary(
            columns=list(column_names), row_count=row_count, sample=sample
        )


@dataclass(frozen=True, slots=True)
class _QuerySummary:
    """写入完成后的内存摘要，只存给模型预览的信息。"""
    columns: list[str]
    row_count: int
    sample: list[dict[str, Any]]


def _summary_value(value: Any) -> Any:
    """预览样例格式化：基础类型原样保留，长文本截断，专供模型看。"""
    if value is None or isinstance(value, (int, float, bool)):
        return value
    rendered = _text_value(value)
    if len(rendered) <= _SAMPLE_STRING_MAX_CHARS:
        return rendered
    return f"{rendered[:_SAMPLE_STRING_MAX_CHARS]}…"


def _csv_value(value: Any) -> Any:
    """
    处理写入CSV文件的单元格数据，**完整数据不截断**，核心防御Excel公式注入。
    处理规则：
        None -> 空字符串；bool转为小写true/false；字符串做公式转义；其余类型交给 _text_value
    调用依赖：向下调用 _escape_csv_formula（字符串防护）、_text_value（统一文本渲染）
    示例：
        None → ""
        True → "true"
        "=1+2" → "'=1+2"
        datetime(2026,1,1) → "2026-01-01T00:00:00"
    """
    if value is None:
        return ""
    if isinstance(value, str):
        return _escape_csv_formula(value)
    if isinstance(value, bool):
        return "true" if value else "false"
    return _text_value(value)


def _text_value(value: Any) -> str:
    """公共转换：日期、小数、嵌套字典列表统一转为稳定文本。"""
    converted = _json_value(value)
    if isinstance(converted, (dict, list)):
        return json.dumps(converted, ensure_ascii=False, separators=(",", ":"))
    return str(converted)


def _escape_csv_formula(value: str) -> str:
    """CSV公式注入防护：字符串以 = + - @ 开头，前面加单引号，避免Excel执行恶意公式。"""
    for character in value:
        if character.isspace() or unicodedata.category(character).startswith("C"):
            continue
        return f"'{value}" if character in "=+-@" else value
    return value


def _json_value(value: Any) -> Any:
    """统一转成JSON兼容类型，保证所有数据都能正常序列化。"""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return str(value)