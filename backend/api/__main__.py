"""启动只读 API，只监听 127.0.0.1:8765。结果文件与分析清单不一致时拒绝启动。"""

import argparse
import sys

import uvicorn

from ..common.bootstrap import DATA
from .app import create_app

HOST, PORT = "127.0.0.1", 8765


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    try:
        app = create_app(DATA)
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        print(f"API 未启动。{exc}", file=sys.stderr)
        return 1
    print(f"API 已启动：http://{HOST}:{PORT}/api/v1/overview ，按 Ctrl+C 退出。", flush=True)
    uvicorn.run(app, host=HOST, port=PORT, log_level="warning")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
