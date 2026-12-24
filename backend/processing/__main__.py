"""只运行离线清洗和素材统计，正式数据在完整校验后切换。"""

import argparse
import sys

from ..common.bootstrap import environment
from ..common.snapshot import exclusive
from .manifest import check, inputs, rebuild


def execute(runtime, *, verify=False, force=False):
    data, stage = runtime.data, runtime.temp
    if stage == data or any(path.resolve() != path for path in (data, stage, data / "clean", data / "materials")):
        raise RuntimeError("需要独立的本地暂存目录。")
    with exclusive(data):
        source = inputs(data)
        if not force:
            try:
                state = check(data, source)
            except (RuntimeError, OSError, ValueError) as exc:
                if verify:
                    raise
                print(f"需要重新清洗。{exc}", flush=True)
            else:
                print("清洗校验通过，已有结果可用。")
                return state
        print("正在离线清洗冻结归档。", flush=True)
        with runtime.spark() as spark:
            state = rebuild(spark, data, stage, source)
        print("清洗及素材统计完成。")
        return state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="只校验，失败返回非零状态码")
    mode.add_argument("--force", action="store_true", help="强制重新清洗")
    args = parser.parse_args()
    try:
        with environment() as runtime:
            state = execute(runtime, verify=args.check, force=args.force)
            for name, table in state["tables"].items():
                print(f"{name}  {table['rows']:,} 条  {len(table['files'])} 个文件")
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"清洗未完成。{exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
