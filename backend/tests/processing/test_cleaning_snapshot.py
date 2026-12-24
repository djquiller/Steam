"""核对冻结批次补采后的清洗结果，包括成功空页和缺页。"""

import json

import pytest

from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.updates import update_sources
from backend.common.snapshot import signature
from backend.processing.cleaning import clean
from backend.tests.helpers import archive


def frozen_events(data):
    with Crawler(data, get=Replay()) as crawler:
        ledger = crawler.ledger
        _, events = update_sources([1, 2, 3], ledger.db)
        archive(ledger, events, [
            dict(appid=1, page="", events=[]),
            dict(appid=2, page="", events=[dict(gid="10", published=1609459200)]),
            dict(appid=3, page="", events=[dict(gid="20", published=1609459200)]),
        ])
        batch = ledger.last("steam_events")
    end = "2026-12-22T07:15:44Z"
    info = dict(started_at=batch["started_at"], finished_at=end, status="success", requests=5,
                failures=2, failed_pages=1, new_records=3, error="http_500")
    state = dict(status="frozen", finished_at=end, signature=signature(data),
                 sources={"steam_events": info},
                 repair={"steam_events": dict(round_id=batch["round_id"], ids=[2, 3], remaining=[2])})
    path = data / "crawler/manifest.json"
    path.write_text(json.dumps(state), encoding="utf-8")
    return path, state


def test_repaired_event_coverage(spark, tmp_path):
    _, state = frozen_events(tmp_path)
    result = clean(spark, tmp_path)
    # 1 确认无公告，2 仍缺下一页，3 已补齐。缺页不抹去采到的明细。
    assert set(result.event_ids) == {1, 3}
    assert {r.gid for r in result.tables["events"].collect()} == {"10", "20"}
    assert "year" not in result.tables["events"].columns
    assert {str(r.date) for r in result.tables["events"].collect()} == {"2021-01-01"}
    assert len(list((tmp_path / "clean/events/year=2021").glob("*.parquet"))) == 1
    batch, = result.tables["batches"].collect()
    assert batch.ended_at == state["finished_at"]
    assert (batch.requests, batch.failures, batch.successes, batch.failed_pages) == (5, 2, 3, 1)


def test_mismatched_ledger_stops_before_overwriting(spark, tmp_path):
    path, state = frozen_events(tmp_path)
    state["sources"]["steam_events"]["new_records"] += 1
    path.write_text(json.dumps(state), encoding="utf-8")
    with pytest.raises(RuntimeError, match="steam_events"):
        clean(spark, tmp_path)
    assert not (tmp_path / "clean").exists()
