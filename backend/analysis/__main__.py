"""运行一次分析：校验清洗清单，从 data/clean/ 计算全部已实现接口的结果，写到 data/results/。"""

import argparse
import sys

from ..common.bootstrap import environment
from ..common.snapshot import exclusive
from .job import load, run


def execute(runtime):
    data = runtime.data
    with exclusive(data):
        with runtime.spark() as spark:
            tables, as_of, clean = load(spark, data)
            print("清洗清单校验通过，开始分析。", flush=True)
            return run(data, tables, as_of, clean=clean)


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    try:
        with environment() as runtime:
            index = execute(runtime)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"分析未完成。{exc}", file=sys.stderr)
        return 1
    print(f"分析完成，数据截至 {index['data_as_of']}，结果写在 data/results/：")
    for code, entry in index["results"].items():
        print(f"  {code}  {entry['file']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
