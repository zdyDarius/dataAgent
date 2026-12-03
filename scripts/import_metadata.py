# 文件：scripts/import_metadata.py
"""全量重建元数据索引，或按水位增量更新字段取值索引。"""

import argparse
from pathlib import Path

from loguru import logger

from app.metadata.runtime import metadata_import_service
from app.metadata.services.index import parse_metadata_yaml
from app.shared.async_runtime import run_async
from app.shared.config.app_config import CONFIG_DIR


async def run(*, full: bool, path: Path | None = None) -> None:
    """全量先校验 YAML，增量直接使用已导入的目录和水位。"""
    # 被谁调：main 用 run_async(run(full=..., path=...)) 调，每次脚本运行一次；
    #         往下游它进 metadata_import_service() 抢锁建资源，再调 index_service 的
    #         import_full / import_incremental_values
    # 参数：
    #   full: bool —— 是否全量模式，来自 main 解析的 --full / --incremental（互斥且必填）
    #   path: Path | None —— 全量模式的 YAML 路径，来自 --config；None 时用默认
    #         CONFIG_DIR / "meta_config.yaml"；增量模式下忽略
    # 返回：None；成败通过异常传播表达——锁被占抛 RuntimeError、YAML 格式错抛校验异常，
    #       都由 main 捕获后转成退出码 1
    # 怎么做：
    # 1. full=True → 读 YAML、parse_metadata_yaml 校验（此时还没抢锁，错了不碰数据库）
    # 2. 进 metadata_import_service()，这里才抢锁、建连接
    # 3. config 有值走 import_full，否则走 import_incremental_values
    # 例：--full      → config=MetaConfig(tables 45, metrics 114) → import_full
    #     --incremental → config=None → import_incremental_values（只补取值索引）
    config = None
    if full:
        # 全量：先在进服务之前把 YAML 读出来校验，格式错就不用连数据库了
        path = path or CONFIG_DIR / "meta_config.yaml"
        config = parse_metadata_yaml(path.read_bytes())
        logger.info("YAML 格式校验通过 file={}", path)
    # 锁与资源的生命周期都由这个上下文管，进来就抢锁
    async with metadata_import_service() as index_service:
        if config is not None:
            await index_service.import_full(config)
        else:
            await index_service.import_incremental_values()


def main() -> None:
    """选择导入模式，失败时返回非零退出码。"""
    # 被谁调：模块底部 if __name__ == "__main__" 入口——`python -m scripts.import_metadata`
    #         由人工 / crontab / CI 触发，每次进程运行一次；它是 04 篇调用链最外层，
    #         往下是 run → metadata_import_service → import_full / import_incremental_values
    # 参数/返回：无命令行入参（argparse 从 sys.argv 读）；无正常返回值——
    #       成功安静退出（0），失败 logger.exception 后 SystemExit(1)
    # 怎么做：
    # 1. argparse 建互斥且必填的模式组（--full / --incremental）+ 可选 --config
    # 2. parse_args 拿到参数
    # 3. run_async 执行 run()
    # 4. 任何异常 → 记完整堆栈 → SystemExit(1)
    # 例：uv run python -m scripts.import_metadata --full --config conf/meta_config.yaml
    #     失败退出码 1，crontab / CI 据此判失败
    parser = argparse.ArgumentParser(description=__doc__)
    # 互斥且必填：要么 --full 要么 --incremental，不能都不给也不能都给
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--full",
        action="store_true",
        help="读取 YAML，全量重建目录及字段、指标、字段取值索引",
    )
    mode.add_argument(
        "--incremental", action="store_true", help="按水位增量更新字段取值索引"
    )
    parser.add_argument(
        "--config", type=Path, help="全量导入的 YAML 路径，默认 conf/meta_config.yaml"
    )
    args = parser.parse_args()
    try:
        run_async(run(full=args.full, path=args.config))
    except Exception:  # noqa: BLE001 - 脚本边界统一记录错误并返回失败退出码
        # 脚本边界：日志留完整堆栈，但退出码必须是 1，crontab / CI 才判得出失败
        logger.exception(
            "元数据导入失败 mode={}", "full" if args.full else "incremental"
        )
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()