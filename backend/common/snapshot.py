"""冻结归档的互斥锁、输入签名和分析时钟。"""

import hashlib
import json
import msvcrt
import os
from contextlib import contextmanager
from datetime import datetime

from .results import SOURCES


@contextmanager
def exclusive(data):
    """与采集、清洗和分析互斥，不接管其他进程。"""
    with (data / "crawler.lock").open("a+b") as crawler, (data / "batch.lock").open("a+b") as batch:
        try:
            for file in (crawler, batch):
                file.seek(0)
                msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            raise RuntimeError("采集、清洗或分析仍在运行，请等它退出后再操作冻结数据。") from None
        yield


def signature(data):
    # 不依赖文件总数或最新时间，补入保留旧时间戳的归档也会触发重算。
    # 开头是正式批次冻结时写入的固定前缀。改动它会让已冻结的清单全部失效，契约升级时也不要改。
    digest = hashlib.sha256(b"schema 9.2.0\n")

    def visit(root, prefix):
        # Windows 的目录项已带大小和修改时间，不必逐个打开海量小文件。
        with os.scandir(root) as entries:
            for item in sorted(entries, key=lambda entry: entry.name):
                name = prefix + "/" + item.name
                if item.is_dir(follow_symlinks=False):
                    visit(item.path, name)
                elif item.is_file():
                    stat = item.stat()
                    digest.update(f"{name}\0{stat.st_size}:{stat.st_mtime_ns}\n".encode())

    for source in SOURCES:
        folder = data / "raw" / source["id"]
        if folder.is_dir():
            visit(folder, "raw/" + folder.name)
    return digest.hexdigest()


def snapshot_time(data, digest):
    """正式分析和展示采用清单的结束时间，录制样本沿用其测试时钟。"""
    manifest = data / "crawler/manifest.json"
    if not manifest.exists():
        return None
    state = json.loads(manifest.read_bytes())
    if state["status"] != "frozen" or state["signature"] != digest:
        raise RuntimeError("正式批次尚未冻结或签名不一致，请核对原始层。")
    return datetime.fromisoformat(state["finished_at"])
