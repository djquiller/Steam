"""访问被拒时暂停。夜间模式另外负责断网重试的判断和保持唤醒。"""

import ctypes
from contextlib import contextmanager
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx


def check_access(response):
    # 拒绝访问或限流时保留当前游标，避免逐款跳过整批游戏。
    if response.status_code in (401, 403, 429, 451):
        raise RuntimeError(f"HTTP {response.status_code}，采集已暂停。请检查访问许可和限流要求。")


@contextmanager
def keep_awake():
    # 仅在当前线程声明系统仍在使用，允许屏幕熄灭，不改电源计划。
    set_state = ctypes.windll.kernel32.SetThreadExecutionState
    continuous, system_required = 0x80000000, 0x00000001
    if not set_state(continuous | system_required):
        print("无法请求 Windows 保持唤醒，请检查电源设置。", flush=True)
    try:
        yield
    finally:
        set_state(continuous)


class RetryLater(RuntimeError):
    def __init__(self, reason, minimum=0):
        super().__init__(reason)
        self.minimum = minimum


def retry_after(value):
    if value.isdigit():
        return int(value)
    try:
        return max(0, int((parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds()) + 1)
    except (ValueError, TypeError, OverflowError):
        return 0


def overnight_response(response):
    # 不对拒绝访问自动重试。限流时等待服务端给定的最短时间。
    if response.status_code in (408, 429, 502, 503, 504):
        raise RetryLater(f"HTTP {response.status_code}", retry_after(response.headers.get("Retry-After", "")))
    check_access(response)


def overnight_get(client, url):
    # 在通用采集器把连续网络错误记为跳页之前暂停，保持本页游标不动。
    try:
        return client.get(url)
    except httpx.TransportError:
        raise RetryLater("网络连接中断") from None
