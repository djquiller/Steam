"""数据来源表，以及采集状态文件的写出。"""

import json
import os
import time
from pathlib import Path
from tempfile import NamedTemporaryFile

from .bootstrap import ROOT


CONTRACTS = ROOT / "contracts"
PUBLIC = CONTRACTS / "public"
SOURCES = json.loads((PUBLIC / "sources.json").read_text(encoding="utf-8"))["sources"]


def write_result(data: Path, code: str, body: dict) -> Path:
    """同目录原子替换。旧文件在新文件完全关闭且替换成功前始终可读。"""
    folder = data / "results"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{code}.json"

    blob = json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    stream = NamedTemporaryFile(dir=folder, suffix=".tmp", delete=False)
    temp = Path(stream.name)
    try:
        with stream:
            stream.write(blob)
        for attempt in range(21):
            try:
                os.replace(temp, target)
                return target
            except PermissionError:
                if attempt == 20:
                    raise
                time.sleep(0.05)
    finally:
        temp.unlink(missing_ok=True)
