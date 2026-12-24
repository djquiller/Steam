"""启动只读 API 和大屏，只监听 127.0.0.1:8765。结果文件与分析清单不一致时拒绝启动。"""

import argparse
import sys
import threading
import time
import webbrowser

import uvicorn

from ..common.bootstrap import DATA
from .app import create_app

HOST, PORT = "127.0.0.1", 8765


def _open_when_ready(server, url):
    """服务开始监听后用默认浏览器打开大屏；启动失败时不打开。"""
    while not server.started:
        if server.should_exit:
            return
        time.sleep(0.1)
    webbrowser.open(url)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--open", action="store_true", help="启动后用默认浏览器打开大屏")
    args = parser.parse_args()
    try:
        app = create_app(DATA)
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        print(f"API 未启动。{exc}", file=sys.stderr)
        return 1
    url = f"http://{HOST}:{PORT}/"
    print(f"大屏：{url}  接口：{url}api/v1/overview  按 Ctrl+C 退出。", flush=True)
    server = uvicorn.Server(uvicorn.Config(app, host=HOST, port=PORT, log_level="warning"))
    if args.open:
        threading.Thread(target=_open_when_ready, args=(server, url), daemon=True).start()
    server.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
