"""历史月表的请求、断点和清洗。"""

import asyncio
import json
from datetime import UTC, datetime, timedelta

import httpx

from backend.processing.cleaning import clean
from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.steamcharts import HOST, History
from backend.tests.helpers import SAMPLES


NOW = datetime(2026, 12, 17, 10, 30, tzinfo=UTC)
MONTHLY = SAMPLES / "steamcharts/monthly.json"


def test_history_resume_and_monthly_only(spark, tmp_path):
    now = NOW
    calls = []

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        calls.append(url)
        return Replay(MONTHLY)(url) if url.endswith("/570") else httpx.Response(404)

    def open_crawler():
        source = History([570, 1], lambda: now).source()
        return Crawler(tmp_path, sources=[source], get=get, now=lambda: now)

    with open_crawler() as c:
        for i in (0, 1, 2):
            now = NOW + timedelta(seconds=i)
            asyncio.run(c.step(HOST))
        assert len(calls) == 1 and c.ledger.last("steamcharts")["cursor"]
    with open_crawler() as c:
        for i in (3, 4, 6, 8):
            now = NOW + timedelta(seconds=i)
            asyncio.run(c.step(HOST))
        first, second = c.records("steamcharts")
        assert first["months"][0]["month"] == "2026-11"
        assert first["months"][-1] == {"month": "2012-07", "avg_players": 52721.05, "peak_players": 75041}
        assert second["status"] == "未收录"
    now += timedelta(days=40)
    with open_crawler() as c:
        asyncio.run(c.step(HOST))
    assert calls == [f"https://{HOST}/app/570", f"https://{HOST}/app/1"]

    result = clean(spark, tmp_path)
    assert "players" not in result.tables
    assert result.tables["monthly_players"].where("month='2012-07'").first().avg_players == 52721.05
    from backend.dataset.package import package
    folder = tmp_path / "Steam"
    package(tmp_path, result, folder, "测试")
    assert not (folder / "clean/monthly_players").exists()
    assert "steamcharts" in (folder / "aggregates.csv").read_text(encoding="utf-8")


def test_month_table_recording(tmp_path):
    now = NOW
    html = """<html><script>secret</script><table><tr><td class="month-cell">November 2026</td>
    <td>1,234.56</td><td>ignored</td><td>ignored</td><td>2,345</td></tr></table></html>"""
    record = tmp_path / "sample.json"

    def get(url):
        return httpx.Response(404) if url.endswith("robots.txt") else httpx.Response(200, text=html)

    with Crawler(tmp_path, sources=[History([570], lambda: now).source()], get=get,
                   now=lambda: now, record=record) as crawler:
        asyncio.run(crawler.step(HOST))
        now += timedelta(seconds=2)
        asyncio.run(crawler.step(HOST))
    assert json.loads(record.read_bytes()) == {
        "status": 200, "body": [{"month": "November 2026", "avg": 1234.56, "peak": 2345}]}
    sample = json.loads(MONTHLY.read_bytes())
    assert set(sample) == {"status", "body"} and sample["status"] == 200
    assert all(set(r) == {"month", "avg", "peak"} for r in sample["body"])
