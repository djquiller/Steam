"""采集来源的顺序，以及本批清单的创建、续用和保存。"""

import json
import sqlite3
import time
from contextlib import closing
from datetime import UTC, datetime

from ..common.clock import utc


# 目录先采完并固定追踪池。其余按预计耗时升序，同为逐款单页的来源沿用固定顺序。
# 字典和 Fronkon 整表先于逐款请求，最后采集需要多页翻取的公告和鉴赏家。
STAGES = {
    "steam_catalog": "商店目录",
    "steam_tags": "标签和分类字典",
    "steamspy": "Fronkon Games 固定版",
    "steam_appdetails": "游戏详情",
    "steam_morelike": "更多类似",
    "steam_review_histogram": "历史评测直方图",
    "steamcharts": "历史月度在线",
    "steam_events": "历史更新公告",
    "steam_curators": "鉴赏家",
}
MANIFEST = "crawler/manifest.json"


def earliest(root):
    path = root / "crawler/ledger.sqlite3"
    manifest = root / MANIFEST
    first = json.loads(manifest.read_bytes()).get("first_ever_collected_at") if manifest.exists() else None
    if path.is_file():
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            stamp = db.execute("SELECT min(started_at) FROM batches").fetchone()[0]
            return min(filter(None, (first, stamp)), default=None)
    return first


def save(data, state):
    temp = data / (MANIFEST + ".tmp")
    temp.parent.mkdir(parents=True, exist_ok=True)
    temp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    # Windows 读者或防护软件可能短暂持有清单，只重试原子替换，不重复采集。
    for attempt in range(21):
        try:
            temp.replace(data / MANIFEST)
            return
        except PermissionError:
            if attempt == 20:
                raise
            time.sleep(0.05)


def load(data):
    path = data / MANIFEST
    if not path.exists():
        return None
    state = json.loads(path.read_bytes())
    if state["batch_name"] != data.name or state["sources"].keys() != STAGES.keys():
        raise RuntimeError("采集清单与当前目录或数据源不符。")
    # 旧版断点仍按来源名复用，已经冻结的批次保留原采集顺序。
    if not state["finished_at"]:
        state["sources"] = {name: state["sources"][name] for name in STAGES}
    return state


def start(root, data):
    state = load(data)
    if state:
        if not (data / "crawler/ledger.sqlite3").is_file() and any(state["sources"].values()):
            raise RuntimeError("本轮账本丢失，请先恢复账本。")
        return state
    if any((data / name).exists() for name in ("crawler/ledger.sqlite3", "raw", "clean", "results")):
        raise RuntimeError("目录已有数据但没有本轮清单，拒绝混入旧数据。")
    started = utc(datetime.now(UTC))
    state = dict(batch_name=data.name, first_ever_collected_at=earliest(root) or started,
                 started_at=started, finished_at=None, status="collecting",
                 sources={name: {} for name in STAGES})
    save(data, state)
    return state
