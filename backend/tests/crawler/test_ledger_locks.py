"""用独立的 SQLite 连接复现进度库长读、抢写和恢复。"""

import asyncio
import sqlite3
import time
from contextlib import closing, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event

from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.catalog import CATALOG
from backend.crawler.core.sources import API
from backend.processing.raw import snapshot


SAMPLES = Path(__file__).parents[1] / "samples"
START = datetime(2026, 12, 15, 8, tzinfo=UTC)
BATCHES = "SELECT round_id, status, cursor, ended_at FROM batches WHERE source=? ORDER BY id DESC LIMIT 5"


def test_long_reader_keeps_its_snapshot_while_daemon_writes(tmp_path):
    path = tmp_path / "crawler/ledger.sqlite3"
    path.parent.mkdir()
    # 模拟升级前使用回滚日志的已有进度库。
    with closing(sqlite3.connect(path)) as old:
        old.execute("PRAGMA journal_mode=DELETE")
        old.execute("CREATE TABLE heartbeats (at TEXT PRIMARY KEY)")
        with old:
            old.execute("INSERT INTO heartbeats VALUES ('2026-12-15T07:59:00Z')")

    now = START
    pages = Replay(SAMPLES / "pool/catalog_00.json", SAMPLES / "pool/catalog_01.json")
    uri = path.as_uri() + "?mode=ro"
    with (Crawler(tmp_path, sources=[CATALOG], get=pages, now=lambda: now) as crawler,
          closing(sqlite3.connect(uri, uri=True)) as reader):
        reader.execute("BEGIN")
        assert reader.execute(BATCHES, (CATALOG.name,)).fetchall() == []
        started = time.monotonic()
        asyncio.run(crawler.run(once=True))
        with closing(sqlite3.connect(uri, uri=True)) as fresh:
            assert fresh.execute(BATCHES, (CATALOG.name,)).fetchone()[1:3] == ("running", "1000")
        time.sleep(10)
        now += timedelta(minutes=1)
        asyncio.run(crawler.run(once=True))
        assert time.monotonic() - started >= 10
        assert reader.execute(BATCHES, (CATALOG.name,)).fetchall() == []
        assert reader.execute("SELECT count(*) FROM heartbeats").fetchone() == (1,)
        with snapshot(None, tmp_path) as frozen:
            assert frozen.db.execute("SELECT count(*) FROM latest").fetchone()[0] == 1780
        reader.rollback()
        assert reader.execute(BATCHES, (CATALOG.name,)).fetchone()[1:] == (
            "success", None, "2026-12-15T08:01:00Z")
        assert reader.execute("SELECT count(*) FROM heartbeats").fetchone() == (3,)


def test_locked_reservation_and_heartbeat_resume_in_same_daemon(tmp_path):
    now = START
    pages = Replay(SAMPLES / "pool/catalog_00.json", SAMPLES / "pool/catalog_01.json")

    async def exercise(crawler, writer):
        nonlocal now
        await crawler.run(once=True)
        now += timedelta(minutes=1)
        writer.execute("BEGIN IMMEDIATE")
        daemon = asyncio.create_task(crawler.run())
        try:
            await asyncio.sleep(0.6)
            assert not daemon.done()
            assert crawler.ledger.calls("2026-12-15") == 1
            assert crawler.ledger.last(CATALOG.name)["cursor"] == "1000"
            writer.rollback()
            async with asyncio.timeout(5):
                while (crawler.ledger.heartbeat != "2026-12-15T08:01:00Z"
                       or crawler.ledger.last(CATALOG.name)["status"] != "success"):
                    await asyncio.sleep(0.05)
            assert not daemon.done()
            assert crawler.ledger.calls("2026-12-15") == 2
            assert len(list(crawler.records(CATALOG.name))) == 1780
        finally:
            daemon.cancel()
            with suppress(asyncio.CancelledError):
                await daemon

    with (Crawler(tmp_path, sources=[CATALOG], get=pages, now=lambda: now) as crawler,
          closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as writer):
        asyncio.run(exercise(crawler, writer))


def test_lock_after_http_retries_save_without_another_request(tmp_path):
    sent, release = Event(), Event()
    replay = Replay(SAMPLES / "steam_tags/tags.json")

    def get(url):
        sent.set()
        assert release.wait(timeout=5)
        return replay(url)

    async def exercise(crawler, writer):
        task = asyncio.create_task(crawler.step(API))
        try:
            assert await asyncio.to_thread(sent.wait, 5)
            writer.execute("BEGIN IMMEDIATE")
        finally:
            release.set()
        await task
        assert not list(crawler.records("steam_tags"))
        writer.rollback()
        await crawler.run(once=True)
        batch, = crawler.ledger.batches("steam_tags")
        assert (batch["status"], batch["requests"], batch["new_records"]) == ("running", 1, 446)
        assert len(list(crawler.records("steam_tags"))) == 446
        assert not list((tmp_path / "crawler/staging").iterdir())

    with (Crawler(tmp_path, get=get, now=lambda: START) as crawler,
          closing(sqlite3.connect(tmp_path / "crawler/ledger.sqlite3")) as writer):
        asyncio.run(exercise(crawler, writer))
