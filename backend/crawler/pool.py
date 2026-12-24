"""用第一轮完整目录的已发行游戏建立固定追踪池。"""

from dataclasses import dataclass
from datetime import datetime
from heapq import nsmallest

from .providers.catalog import CATALOG
from ..common.clock import utc


@dataclass(frozen=True)
class PoolConfig:
    initial: int = 2000

    def __post_init__(self):
        if type(self.initial) is not int or not 1 <= self.initial <= 2000:
            raise ValueError("追踪池规模须为 1–2000。")


def released(row):
    release = row.get("release", {})
    date = release.get("steam_release_date")
    return (row.get("type") == 0 and row.get("success") == 1
            and not release.get("is_coming_soon", row.get("is_coming_soon"))
            and not release.get("is_preorder")
            and (date is None or date <= datetime.fromisoformat(row["requested_at"]).timestamp()))


class Pool:
    def __init__(self, ledger, config, now):
        self.ledger = ledger
        self.config = config
        self.db = ledger.db
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS pool_members (
                appid INTEGER UNIQUE, joined_at TEXT NOT NULL, reason TEXT NOT NULL
            );
            DELETE FROM pool_members WHERE reason='top100';
            DROP TABLE IF EXISTS pool_candidates;
        """)
        self.ids = [m["appid"] for m in self.members()]
        self.update(CATALOG.name, now)

    def members(self):
        return [dict(row) for row in self.db.execute("SELECT * FROM pool_members ORDER BY rowid")]

    def update(self, source, now):
        if self.ids or source != CATALOG.name:
            return
        latest = self.db.execute("""
            SELECT round_id FROM batches WHERE source=? AND status='success'
            ORDER BY id DESC LIMIT 1
        """, (source,)).fetchone()
        if not latest:
            return
        rows = self.ledger.records(source, latest["round_id"])
        scores = {
            row["appid"]: row.get("reviews", {}).get("summary_filtered", {}).get("review_count", 0)
            for row in rows if released(row)
        }
        initial = nsmallest(self.config.initial, scores, key=lambda i: (-scores[i], i))
        with self.db:
            self.db.executemany("INSERT INTO pool_members VALUES (?, ?, 'reviews')",
                                [(i, utc(now)) for i in initial])
        self.ids.extend(initial)
