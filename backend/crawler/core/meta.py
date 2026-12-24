"""采集引擎按心跳生成采集状态，写到 results/meta.json。"""

from datetime import datetime, timedelta

from ...common.results import SOURCES
from .schedule import next_run, paused
from ...common.clock import BEIJING, utc


LEVELS = {"none": "正常", "level1": "一级降级", "level2": "二级降级"}
SOURCE_IDS = [entry["id"] for entry in SOURCES]


def successful(batch):
    return batch["status"] == "success" and batch["successes"] > 0 and not batch["parse_failed"]


def _source_row(name, source, batches, today, now, level, *, frozen=False):
    last = batches[-1] if batches else None
    finished = next((b for b in reversed(batches) if b["status"] != "running"), None)
    success = next((b for b in reversed(batches) if successful(b)), None)
    if success:
        last = finished = success
    status = "not_started"
    if finished:
        status = "ok" if successful(finished) else "failing"
    elif last:
        status = "ok"
    if last and last["status"] == "running" and (last["retry_at"] or (last["failures"] and not last["successes"])):
        status = "failing"
    if not frozen and source and source.enabled() and paused(source, level) and not success:
        status = "degraded"
    due = next_run(source, last, now, level) if source and not frozen and not success else None
    current = progress = None
    if source and last and not successful(last):
        current = last["round_id"]
        progress = 1.0 if successful(last) else next((
            b["progress"] for b in reversed(batches)
            if b["round_id"] == current and b["progress"] is not None
        ), 0.0)
    return {
        "source": name, "status": status, "last_success_at": success["ended_at"] if success else None,
        "records_total": sum(b["new_records"] for b in batches), "records_today": today.get(name, 0),
        "current_round": current, "round_progress": progress, "next_run_at": utc(due) if due else None,
    }


def _kpi(key, label, value, unit=None, fmt="integer", detail=None):
    return {"key": key, "label": label, "value": value, "format": fmt,
            "unit": unit, "delta": None, "detail": detail}


def _block(key, title, rows, stamp, note=None):
    return {
        "id": "meta." + key, "title": title, "sources": SOURCE_IDS, "sample_size": len(rows),
        "data_as_of": stamp, "coverage": None, "note": note,
        "series": [{"name": title, "data": rows}],
    }


def metadata(ledger, sources, pool_size, now, *, frozen=False, imported=None):
    stamp = utc(now)
    beat = ledger.heartbeat
    since = now - timedelta(days=7)
    level = ledger.degradation(now)
    today = ledger.records_today(now)
    rows = []
    for name in SOURCE_IDS:
        source = sources.get(name)
        batches = list(ledger.batches(name))
        row = _source_row(name, source, batches, today, now, level, frozen=frozen)
        rows.append(row)
        if name == "steamspy" and imported:
            at = datetime.fromisoformat(imported["imported_at"])
            same_day = at.astimezone(BEIJING).date() == now.astimezone(BEIJING).date()
            row.update(status="ok", last_success_at=imported["imported_at"], records_total=imported["rows"],
                       records_today=imported["rows"] if same_day else 0, current_round=None,
                       round_progress=None, next_run_at=None)
    events = [
        {key: event[key] for key in ("time", "level", "description")}
        for event in reversed(ledger.degradation_events())
        if datetime.fromisoformat(event["time"]) >= since
    ]
    kpis = [
        _kpi("daemon_heartbeat_at", "采集引擎心跳", beat, fmt="datetime"),
        _kpi("api_calls_today", "今日 API 调用（UTC 日）", ledger.calls(stamp[:10]), "次"),
        _kpi("api_degradation", "降级状态", LEVELS[level], fmt="text"),
        _kpi("records_today", "今日新增记录", sum(r["records_today"] for r in rows), "条"),
        _kpi("pool_size", "追踪池规模", pool_size, "款"),
    ]
    blocks = [
        _block("sources", "数据源状态", rows, stamp),
        _block("degradation", "降级事件", events, stamp, "最近 7 天"),
    ]
    return {
        "generated_at": stamp, "data_as_of": stamp, "status": "ok", "notice": None, "sources": SOURCES,
        "data": {"kpis": kpis, "blocks": blocks},
    }
