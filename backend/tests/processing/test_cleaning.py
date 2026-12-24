"""只从 HTTP 边界输入，检查落盘的清洗表。"""

import asyncio
from datetime import date, datetime, timedelta

import httpx
import pyarrow.parquet as pq
import pytest

from backend.dataset.archive_check import report
from backend.crawler.engine import Crawler
from backend.crawler.providers.catalog import CATALOG
from backend.crawler.core.sources import API
from backend.pipeline.sample_replay import CATALOGS, CLOCK
from backend.processing.cleaning import clean
from backend.processing.raw import snapshot


def table(data, name):
    path = data / "clean" / name
    assert any(path.glob("date=*/*.parquet"))
    return pq.read_table(path).to_pylist()


def test_clean_partitions_from_recordings(pipeline):
    data = pipeline.data
    games = table(data, "games")
    assert len(games) == 1780
    assert all(g["name"] and g["name_en"] is None for g in games)
    assert any(t["name"] == "策略" for g in games for t in g["tags"] if t["tagid"] == 9)
    reviews = table(data, "reviews")
    assert len(reviews) == len(games)
    assert {r["requested_at"] for r in reviews} == {"2026-12-16T04:00:00Z"}
    prices = table(data, "prices")
    assert {p["source"] for p in prices} == {CATALOG.name}
    assert {r["source"] for r in reviews} == {CATALOG.name}
    assert not any((data / "clean" / name).exists() for name in ("charts", "top_names", "achievements"))
    batches = table(data, "batches")
    spy, = [b for b in batches if b["source"] == "steamspy"]
    assert spy["status"] == "success" and spy["successes"] == 3
    catalog, = [b for b in batches if b["source"] == CATALOG.name]
    assert (catalog["status"], catalog["new_records"]) == ("success", len(games))
    calls, = table(data, "api_calls")
    assert calls["count"] == 2 + len(CATALOGS) and calls["date"] == "2026-12-16"


def test_omitted_free_flag_counts_as_paid_in_acceptance(pipeline, capsys):
    # 目录录制样本中的 281520 省略了免费标记，清洗口径和验收统计应一致。
    game, = [r for r in table(pipeline.data, "games") if r["appid"] == 281520]
    assert game["is_free"] is False
    with snapshot(None, pipeline.data) as raw:
        report(raw)
    lines = capsys.readouterr().out.splitlines()
    line, = [line for line in lines if "（steam_catalog）" in line]
    assert "is_free 0.00%" in line


def test_clean_values_from_recordings(pipeline):
    # 期望数由两页录制目录按运行约定第 3 节独立算出，不取自管线输出。
    games = {g["appid"]: g for g in table(pipeline.data, "games")}
    reviews = {r["appid"]: r for r in table(pipeline.data, "reviews")}
    prices = table(pipeline.data, "prices")
    assert sum(p["original_price"] is not None for p in prices) == 1773
    assert sum(bool(g["publishers"]) and g["publishers"] == g["developers"] for g in games.values()) == 1208
    for supported, count, with_zh in [(True, 513, 95), (False, 284, 6)]:
        rows = [reviews[i] for i, g in games.items()
                if g["supports_zh"] is supported and reviews[i]["review_count"] >= 50]
        assert len(rows) == count
        assert sum(r["zh_review_count"] is not None for r in rows) == with_zh
    recent = [g for g in games.values() if g["release_date"] and g["release_date"] > date(2023, 12, 16)]
    assert len(recent) == 1679
    assert sum(9 in [t["tagid"] for t in g["tags"][:5]] for g in recent) == 990


def test_zero_release_timestamps_are_missing(spark, tmp_path):
    # 太平洋时间 2024 年元旦零点，三款同在这一年的第一周。
    first = int(datetime.fromisoformat("2024-01-01T08:00:00Z").timestamp())
    releases = [
        (10000, {"steam_release_date": 0}),
        (10000, {"original_steam_release_date": 0}),
        (10000, {"steam_release_date": 0, "original_steam_release_date": 0}),
        (10000, {}),
        (100, {"steam_release_date": 0, "original_steam_release_date": first}),
        (100, {"steam_release_date": first, "original_steam_release_date": 0}),
        (500, {"steam_release_date": first}),
    ]
    rows = [
        {"id": i, "appid": i, "name": f"游戏{i}", "type": 0, "success": 1,
         "release": release, "reviews": {"summary_filtered": {"review_count": count, "percent_positive": 80}}}
        for i, (count, release) in enumerate(releases, 1)
    ]
    response = httpx.Response(200, json={"response": {
        "metadata": {"start": 0, "count": len(rows), "total_matching_records": len(rows)},
        "store_items": rows,
    }})
    with Crawler(tmp_path, sources=[CATALOG], get=lambda _: response, now=lambda: CLOCK) as crawler:
        asyncio.run(crawler.step(API))

    clean(spark, tmp_path)
    dates = {g["appid"]: g["release_date"] for g in table(tmp_path, "games")}
    assert all(dates[i] is None for i in (1, 2, 3, 4))
    assert {dates[i] for i in (5, 6, 7)} == {date(2024, 1, 1)}


@pytest.fixture
def partial_catalog(tmp_path):
    # 北京时间和 UTC 都已跨年，Steam 商店按太平洋时间仍显示前一年。
    first = int(datetime.fromisoformat("2024-01-01T07:59:59Z").timestamp())
    stamp = CLOCK + timedelta(hours=12)
    release = {"steam_release_date": first + 86400, "original_steam_release_date": first,
               "original_release_date": 1}

    def game(appid, reviews, **other):
        return dict({
            "id": appid, "appid": appid, "name": f" 游戏{appid} ", "success": 1,
            "type": 0, "release": release,
            "reviews": {"summary_filtered": {"review_count": reviews, "percent_positive": 80}},
        }, **other)

    def catalog(rows, *, more=False):
        return httpx.Response(200, json={"response": {
            "metadata": {"start": 0, "count": len(rows), "total_matching_records": len(rows) + more},
            "store_items": rows,
        }})

    tags = [{"tagid": i, "weight": 9 if i == 7 else 8} for i in range(7, 0, -1)]
    studio = {"name": "Blue Sky"}
    day1 = [
        game(1, 9000, tags=tags, basic_info={"developers": [
            {"name": "  BLUE\u3000\tSky "}, {"name": "blue sky"}, {"name": "  "},
        ]}, best_purchase_option={"final_price_in_cents": "-125", "discount_pct": 110}),
        game(2, 50, basic_info={"publishers": [studio]}, supported_languages=[{
            "elanguage": 6, "subtitles": True,
        }]),
        game(3, 501, basic_info={"developers": [studio]}, is_free=True),
        game(4, 0, name=" \t "),
        game(5, 9999, release={}),
        game(6, 100, release={"is_coming_soon": True}),
        game(7, 100, release={"is_preorder": True}),
        game(8, 100, release={"steam_release_date": int(stamp.timestamp()) + 864000}),
        game(9, 100, type=11),
    ]
    day2 = [dict(day1[0], tags=tags[::-1], reviews=game(1, 10)["reviews"],
                 best_purchase_option={"final_price_in_cents": "1999"}),
            dict(day1[1], name="改名"), *day1[2:]]
    day3 = [dict(day2[0], reviews=game(1, 99999)["reviews"])]
    # 模拟升级前的两轮完整目录和一轮中断目录，不通过新调度器触发周期采集。
    from backend.crawler.core.transport import decode
    from backend.crawler.core.schedule import planned
    with Crawler(tmp_path, sources=[CATALOG], get=lambda _: None) as c:
        for reply in (catalog(day1), catalog(day2), catalog(day3, more=True)):
            batch = c.ledger.start(CATALOG.name, *planned(stamp), stamp)
            batch = c.ledger.reserve(CATALOG, batch, stamp, 1)
            c.ledger.save(CATALOG, batch, decode(CATALOG, reply, None), stamp, stamp)
            c.ledger.publish()
            stamp += timedelta(days=1)


def test_versions_and_latest_complete_round(spark, tmp_path, partial_catalog):
    result = clean(spark, tmp_path)
    games = {g["appid"]: g for g in table(tmp_path, "games")}
    assert sorted(games) == [1, 2, 3, 4, 5] and len(table(tmp_path, "games")) == 5
    assert {g["date"] for g in games.values()} == {"2026-12-18"}
    assert {c["date"] for c in table(tmp_path, "api_calls")} == {
        "2026-12-16", "2026-12-17", "2026-12-18"}
    reviews = {r["appid"]: r for r in table(tmp_path, "reviews")}
    prices = {p["appid"]: p for p in table(tmp_path, "prices")}
    assert sorted(reviews) == sorted(prices) == [1, 2, 3, 4, 5]
    assert len(table(tmp_path, "reviews")) == len(table(tmp_path, "prices")) == 5
    assert reviews[1]["review_count"] == 10 and games[1]["release_date"] == date(2023, 12, 31)
    assert games[1]["name"] == "游戏1" and games[2]["name"] == "改名" and games[4]["name"] == "未知游戏（4）"
    assert games[1]["developers"] == games[2]["publishers"] == ["Blue Sky"]
    assert [t["tagid"] for t in games[1]["tags"]] == [7, 1, 2, 3, 4, 5, 6]
    assert games[1]["supports_zh"] is None and games[2]["supports_zh"] is True
    assert prices[3]["original_price"] == 0 and prices[2]["original_price"] is None
    assert reviews[4]["positive_rate"] is None and reviews[5]["zh_review_count"] is None
    assert games[5]["release_date"] is None
    assert result.anomalies["prices"]["negative_price"] == 0
    from backend.dataset.package import raw_sample
    with snapshot(None, tmp_path) as raw:
        raw_sample(raw, tmp_path / "export", 10**10)
    assert len(list((tmp_path / "raw").rglob("*.gz"))) == 3
    page, = (tmp_path / "export/raw").rglob("*.gz")
    assert page.parent.name == "date=2026-12-17"

    def contents():
        return {name: sorted(map(str, table(tmp_path, name))) for name in result.tables}

    before = contents()
    again = clean(spark, tmp_path)
    assert contents() == before and result.anomalies == again.anomalies
