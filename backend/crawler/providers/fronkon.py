"""匿名导入固定版本的 SteamSpy 估算，原始层只发布八列。"""

import csv
import gzip
import hashlib
import io
import json
import os
import re
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from .catalog import project as sanitize
from ..core.schedule import Queue
from ...common.clock import utc
from ..core.transport import AGENT, anonymous_client


DATASET = "FronkonGames/steam-games-dataset"
REVISION = "6acd6844251afcc943146b3c8d482c9e571062fd"
LINK = f"https://huggingface.co/datasets/{DATASET}"
URL = f"{LINK}/resolve/{REVISION}/games.csv"
# 来自 /api/datasets/{DATASET}/revision/{REVISION}?blobs=true 的 games.csv.lfs。
LFS_SIZE = 534404091
LFS_SHA256 = "b1e863f73ed8ee8380811b785128f27ce19e139ac7583da8d014800e36546d44"
CUTOFF = "2026-12-13T00:00:00Z"
COLUMNS = {
    "AppID": "appid", "Name": "name_en", "Estimated owners": "owners", "Peak CCU": "ccu",
    "Positive": "positive", "Negative": "negative",
    "Average playtime forever": "average_forever", "Median playtime forever": "median_forever",
}
FIELDS = {name: str if name in ("owners", "name_en") else int for name in COLUMNS.values()}


def folder(data):
    # 原始层的 steamspy 目录只放这一份导入：games.jsonl.gz 和 manifest.json，修订号记在 manifest 里。
    return data / "raw/steamspy"


def receipt(data):
    path = folder(data)
    if not (path / "manifest.json").is_file():
        return None
    info = json.loads((path / "manifest.json").read_bytes())
    if (info["revision"] != REVISION or info["size"] != LFS_SIZE or info["sha256"] != LFS_SHA256
            or not (path / "games.jsonl.gz").is_file() or info["rows"] <= 0):
        raise ValueError("FronkonGames 导入记录不完整或版本不符")
    return info


@contextmanager
def download(client, url=None):
    # 主站和文件 CDN 分别检查 robots、等待主机令牌。签名链接只在内存里用一次。
    direct = url is None
    if direct:
        url = URL
    target = urlsplit(url)
    host = target.hostname
    if (not host or target.scheme != "https" or target.netloc != host
            or (not direct and not host.endswith(".cdn.hf.co"))):
        raise ValueError("下载跳转不属于 Hugging Face 文件主机")
    queue = Queue(host, [])
    rules = client.get(f"https://{host}/robots.txt")
    if rules.status_code not in (200, 404):
        raise RuntimeError("无法确认 Hugging Face 的 robots 规则")
    queue.update_rules(rules, datetime.now(UTC))
    if not queue.robots.can_fetch(AGENT, url):
        raise RuntimeError("robots 不允许访问数据文件")
    time.sleep(queue.interval)
    with client.stream("GET", url, headers={"Accept-Encoding": "identity"}, timeout=120) as response:
        if response.is_redirect and direct:
            with download(client, response.headers.get("location", "")) as chunks:
                yield chunks
        elif response.status_code == 200:
            yield response.iter_bytes(256 * 1024)
        else:
            raise RuntimeError(f"下载失败，HTTP {response.status_code}")


class CheckedStream(io.RawIOBase):
    """在 CSV 解码之前校验原始字节，不把含联系方式的整文件写入磁盘。"""

    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.pending = memoryview(b"")
        self.digest = hashlib.sha256()
        self.size = 0

    def readable(self):
        return True

    def readinto(self, buffer):
        if not self.pending:
            chunk = next(self.chunks, b"")
            self.digest.update(chunk)
            self.size += len(chunk)
            if self.size > LFS_SIZE:
                raise ValueError("games.csv 超过 LFS 文件大小")
            self.pending = memoryview(chunk)
        count = min(len(buffer), len(self.pending))
        buffer[:count] = self.pending[:count]
        self.pending = self.pending[count:]
        return count


def number(value):
    if not re.fullmatch(r"[0-9]+(?:\.0+)?", value.strip()):
        raise ValueError("估算值不是非负整数")
    return int(value.partition(".")[0])


def project(reader):
    if not reader.fieldnames or any(reader.fieldnames.count(key) != 1 for key in COLUMNS):
        raise ValueError("games.csv 的必需列缺失或重复")
    seen = set()
    for row in reader:
        try:
            appid = number(row["AppID"])
            if not appid:
                raise ValueError
            if appid in seen:
                continue
            seen.add(appid)
            low, high = map(number, row["Estimated owners"].replace(",", "").split("-"))
            if low > high:
                raise ValueError
            item = {name: number(row[key]) for key, name in COLUMNS.items() if FIELDS[name] is int}
            name = sanitize(row["Name"] or "", str).strip() or None
            yield dict(item, name_en=name, owners=f"{low} .. {high}")
        except (ValueError, AttributeError):
            raise ValueError(f"games.csv 第 {reader.line_num} 行的编号、估算区间或数值无效") from None


def publish(data, temp, chunks):
    stream = CheckedStream(chunks)
    destination = folder(data)
    with TemporaryDirectory(dir=temp) as work:
        staged = Path(work) / "fronkon"
        staged.mkdir()
        count = 0
        previous = csv.field_size_limit(64 * 1024 * 1024)
        try:
            with (io.TextIOWrapper(io.BufferedReader(stream), encoding="utf-8-sig", newline="") as source,
                  gzip.open(staged / "games.jsonl.gz", "wt", encoding="utf-8") as output):
                for item in project(csv.DictReader(source)):
                    print(json.dumps(item, separators=(",", ":")), file=output)
                    count += 1
        finally:
            csv.field_size_limit(previous)
        digest = stream.digest.hexdigest()
        if stream.size != LFS_SIZE or digest != LFS_SHA256 or not count:
            raise ValueError("games.csv 文件大小或 SHA-256 与 LFS 不符，或没有有效记录")
        info = dict(dataset=DATASET, revision=REVISION, size=stream.size, sha256=digest,
                    rows=count, has_names=True, imported_at=utc(datetime.now(UTC)))
        (staged / "manifest.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
        destination.parent.mkdir(parents=True, exist_ok=True)
        # 旧导入先移进临时目录，新导入发布失败时放回原处。
        previous_import = Path(work) / "previous"
        if destination.exists():
            os.replace(destination, previous_import)
        # Windows 防护软件可能短暂占用刚写完的文件。只重试同盘发布，不重复下载。
        for attempt in range(21):
            try:
                os.rename(staged, destination)
                break
            except PermissionError:
                if attempt == 20:
                    if previous_import.exists():
                        os.replace(previous_import, destination)
                    raise
                time.sleep(0.05)
    return info


def _measured(chunks, on_progress):
    received = 0
    for chunk in chunks:
        received += len(chunk)
        on_progress(received, LFS_SIZE)
        yield chunk


def run(data, temp, *, on_progress=None, on_response=None):
    from ...pipeline.frozen_run import publish_meta

    info = receipt(data)
    if not info or not info.get("has_names"):
        with anonymous_client() as client:
            if on_response is not None:
                client.event_hooks["response"].append(on_response)
            with download(client) as chunks:
                if on_progress is not None:
                    chunks = _measured(chunks, on_progress)
                info = publish(data, temp, chunks)
    publish_meta(data)
    return info
