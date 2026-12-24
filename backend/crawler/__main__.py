"""在独立目录按顺序采完一轮。默认只查看状态，只有 collect 会联网。"""

import argparse
from contextlib import nullcontext

import httpx

from ..common.bootstrap import environment
from .collect import execute
from .overnight import keep_awake


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", nargs="?", default="status",
                        choices=("status", "collect"),
                        help="查看状态或执行全量采集")
    parser.add_argument("--name", default="final", help="同名续采，新名称开始独立一轮")
    parser.add_argument("--overnight", action="store_true", help="采集期间阻止空闲睡眠，临时断网后自动续采")
    parser.add_argument("--interval", type=float, default=0,
                        help="Steam 和 SteamCharts 请求最小间隔（秒），仅能延长原限速，续采默认沿用")
    args = parser.parse_args()
    if not 0 <= args.interval <= 86400:
        parser.error("请求间隔应在 0 到 86400 秒之间。")
    unattended = args.overnight and args.action == "collect"
    with environment() as runtime, keep_awake() if unattended else nullcontext():
        execute(runtime, args.name, args.action, args.interval, unattended)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit("已中断，使用同一批次名再次启动可继续。") from None
    except httpx.HTTPError:
        raise SystemExit("下载失败，请检查网络后续采。") from None
    except (RuntimeError, ValueError, FileNotFoundError) as exc:
        raise SystemExit(str(exc)) from None
