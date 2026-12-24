"""SteamSpy 分页、失败后续采、恢复及结果表。"""

import asyncio
import json
from datetime import UTC, datetime, timedelta

import httpx

from backend.processing.cleaning import clean
from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.steamspy import STEAMSPY
from backend.tests.helpers import SAMPLES


SPY = SAMPLES / "steamspy/first.json"
NOW = datetime(2026, 12, 17, 4, tzinfo=UTC)


def test_estimates(spark, tmp_path):
    now = NOW
    spy_calls = []

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        spy_calls.append((now, url))
        if len(spy_calls) == 1:
            return httpx.Response(429)
        if len(spy_calls) == 2:
            return Replay(SPY)(url)
        return httpx.Response(200, json=[])

    options = dict(sources=[STEAMSPY], now=lambda: now, get=get)

    def step(source):
        asyncio.run(crawler.step(source.host))

    with Crawler(tmp_path, **options) as crawler:
        step(STEAMSPY)
        for second in (59, 60, 119, 120):
            now = NOW + timedelta(seconds=second)
            step(STEAMSPY)
        assert [t for t, _ in spy_calls] == [NOW + timedelta(seconds=i) for i in (60, 120)]
        assert crawler.ledger.last("steamspy")["cursor"] == "1"

    with Crawler(tmp_path, **options) as crawler:
        for second in (179, 180, 240, 300):
            now = NOW + timedelta(seconds=second)
            step(STEAMSPY)
        assert len(spy_calls) == 3 and spy_calls[-1][1].endswith("page=1")
        assert crawler.ledger.last("steamspy")["status"] == "success"
        assert len(list(crawler.records("steamspy"))) == 1000

    from backend.dataset.package import package, raw_sample

    folder = tmp_path / "Steam"
    result = clean(spark, tmp_path, archive=lambda raw: raw_sample(raw, folder, 1))
    tables = result.tables
    dota, = tables["steamspy"].where("appid=570").collect()
    assert (dota.owners_low, dota.owners_mid, dota.owners_high) == (200000000, 350000000, 500000000)
    assert (dota.ccu, dota.average_forever, dota.average_2weeks) == (785471, 62121, 1910)
    package(tmp_path, result, folder, result.archive_note)
    assert not (folder / "clean/steamspy").exists()
    assert not (folder / "raw/steamspy").exists()
    assert not (folder / "materials/steamspy_samples.csv").exists()
    assert "steamspy,steamspy,owners_mid" in (folder / "aggregates.csv").read_text(encoding="utf-8")


def test_recording_fields():
    data = json.loads(SPY.read_bytes())
    assert set(data) == {"status", "body"} and data["status"] == 200
    for key, row in data["body"].items():
        assert str(row["appid"]) == key
        assert set(row) == {"appid", "ccu", "positive", "negative", "owners", "average_forever", "average_2weeks"}
