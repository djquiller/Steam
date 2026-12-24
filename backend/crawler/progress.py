"""采集进度的统计、终端显示和日志。"""

import shutil
import sys
import time
import unicodedata
from dataclasses import replace
from datetime import UTC, datetime

from ..common.clock import utc
from .manifest import STAGES
from .providers import fronkon


CONTENT = {
    "steam_morelike": ("matches", "款", "相似关系"),
    "steam_review_histogram": ("rollups", "款", "评测时间段"),
    "steamcharts": ("months", "款", "月记录"),
    "steam_events": ("events", "页", "公告"),
    "steam_curators": ("ratings", "页", "推荐"),
}


def log_event(data, message):
    with (data / "crawler/crawler.log").open("a", encoding="utf-8") as output:
        print(utc(datetime.now(UTC)), message, file=output)


def progress(ledger, name):
    batches = list(ledger.batches(name))
    if not batches:
        return {}
    last = batches[-1]
    return dict(started_at=batches[0]["started_at"], finished_at=last["ended_at"],
                status=last["status"], progress=last["progress"], error=last["error"],
                failed_pages=sum(b["failed_pages"] for b in batches),
                **{key: sum(b[key] for b in batches)
                   for key in ("requests", "failures", "new_records")})


def sync_progress(ledger, name, state):
    row = state["sources"][name]
    row.update(progress(ledger, name))
    return row


def restore_count(crawler, name, row):
    """旧版清单缺少内容数或进程被中止时，按本地归档重建计数。"""
    if name in CONTENT and "content_count" not in row:
        field = CONTENT[name][0]
        row["content_count"] = sum(len(item.get(field, [])) for item in crawler.records(name))


def count_content(crawler, source, row):
    if source.name not in CONTENT:
        return source
    field = CONTENT[source.name][0]
    restore_count(crawler, source.name, row)

    def parse(body):
        page = source.parse(body)
        row["content_count"] += sum(len(item.get(field, [])) for item in page.rows)
        return page

    return replace(source, parse=parse)


def columns(text):
    return sum(2 if unicodedata.east_asian_width(c) in ("F", "W") else 1 for c in text)


def task_line(name, row, status, width):
    index = list(STAGES).index(name) + 1
    prefix = f"[{index}/{len(STAGES)}] {STAGES[name]} "
    # 末页写入、文件校验完成之前不能显示 100%。
    fraction = 1 if status in ("完成", "已跳过") else min(row.get("progress") or 0, 0.999)
    suffix = f" {fraction:6.1%} {status}"
    if name == "steamspy" and status == "下载中":
        suffix += f" {row['received'] / 2**20:.1f}/{fronkon.LFS_SIZE / 2**20:.1f} MiB"
    elif row.get("new_records") is not None:
        if name in CONTENT:
            _, unit, label = CONTENT[name]
            suffix += f" {row['new_records']:,} {unit}"
            if "content_count" in row:
                suffix += f" {label} {row['content_count']:,} 条"
        else:
            suffix += f" {row['new_records']:,} 条"
        if row.get("failed_pages"):
            suffix += f" 跳过 {row['failed_pages']} 页"
        if row.get("requests") and columns(prefix + suffix) + 28 <= width:
            suffix += f" 请求 {row['requests']:,} 次"
    size = max(5, min(24, width - columns(prefix + suffix) - 3))
    filled = int(fraction * size)
    return prefix + "[" + "#" * filled + "-" * (size - filled) + "]" + suffix


class TaskBar:
    """终端原地刷新，重定向到日志时只写起止和分钟进度。"""

    def __init__(self, name):
        self.name = name
        self.terminal = sys.stdout.isatty()
        self.previous = ""
        self.next_update = 0

    def draw(self, row, status="采集中", *, final=False):
        now = time.monotonic()
        if not final and now < self.next_update:
            return
        self.next_update = now + (0.2 if self.terminal else 60)
        width = shutil.get_terminal_size().columns if self.terminal else 100
        line = task_line(self.name, row, status, width)
        if self.terminal:
            if line == self.previous and not final:
                return
            padding = " " * max(0, columns(self.previous) - columns(line))
            print("\r" + line + padding, end="\n" if final else "", flush=True)
            self.previous = line
        else:
            print(line, flush=True)
