"""按固定顺序采完一批，验收后冻结。"""

import asyncio
import json
import re
import sys
import time
from dataclasses import replace
from datetime import datetime, timedelta
from functools import partial

import httpx

from ..common.clock import utc
from ..common.snapshot import exclusive, signature, snapshot_time
from ..dataset import archive_check
from ..processing.raw import snapshot
from .engine import Crawler, SOURCES
from .manifest import MANIFEST, STAGES, load, save, start
from .overnight import RetryLater, check_access, overnight_get, overnight_response
from .pool import PoolConfig, released
from .progress import TaskBar, count_content, log_event, restore_count, sync_progress
from .providers import fronkon
from .providers.recommendations import ReviewDateError


def protect_curator_dates(source):
    def sanitize(body):
        try:
            return source.sanitize(body)
        except ReviewDateError as exc:
            # 终止本次请求，阻止通用错误处理把整组记为已跳过。
            raise RuntimeError("鉴赏家日期格式未知，已保留当前页，停止后续请求。") from exc

    return replace(source, sanitize=sanitize)


async def stage(crawler, name, state, bar):
    ledger = crawler.ledger
    source = crawler.sources[name]
    if name == "steam_curators":
        source = protect_curator_dates(source)
    previous_count = state["sources"][name].get("new_records")
    row = sync_progress(ledger, name, state)
    if previous_count != row.get("new_records"):
        row.pop("content_count", None)
    source = count_content(crawler, source, row)
    # 每次只给本主机队列一个可选来源，保留限速令牌、退避和 robots 缓存。
    queue = crawler.queues[source.host]
    queue.sources = [source]
    last = ledger.last(name)
    previous_failure = last["id"] if last and last["status"] == "failed" else None
    if not ledger.completed(name):
        bar.draw(row)
    report_at = 0
    while not ledger.completed(name) or queue.writes:
        previous_start = queue.started_at
        await crawler.step(source.host)
        batch = ledger.last(name)
        if batch and batch["status"] == "failed" and batch["id"] != previous_failure:
            raise RuntimeError(f"{STAGES[name]}采集失败，原因为 {batch['error']}。请检查后续采。")
        if batch and (not last or batch["requests"] != last["requests"] or batch["id"] != last["id"]):
            sync_progress(ledger, name, state)
            last = batch
        if time.monotonic() >= report_at:
            await crawler.heartbeat()
            save(ledger.data, state)
            report_at = time.monotonic() + 5
        if not ledger.completed(name) or queue.writes:
            bar.draw(row, "等待重试" if batch and batch["retry_at"] else "采集中")
            # 直接等到下一次允许发送的时刻，避免每页额外等待一轮轮询。
            delay = 0.25
            if queue.started_at and not queue.writes:
                remaining = queue.interval - (crawler.now() - queue.started_at).total_seconds()
                if remaining > 0 or previous_start != queue.started_at:
                    delay = max(0, min(remaining, 5))
            await asyncio.sleep(delay)


def import_estimates(crawler, runtime, state, bar, response_hook):
    data = crawler.ledger.data
    row = state["sources"]["steamspy"]
    row.setdefault("started_at", utc(crawler.now()))
    if not fronkon.receipt(data):
        row.update(progress=0, received=0, status="running")
        bar.draw(row, "下载中")
    save(data, state)
    report_at = time.monotonic() + 5

    def update(received, total):
        nonlocal report_at
        row.update(received=received, progress=received / total)
        bar.draw(row, "下载中" if received < total else "校验中")
        if time.monotonic() >= report_at:
            save(data, state)
            report_at = time.monotonic() + 5

    info = fronkon.run(data, runtime.temp, on_progress=update, on_response=response_hook)
    row.update(status="success", finished_at=info["imported_at"], progress=1,
               revision=info["revision"], new_records=info["rows"], sha256=info["sha256"])


async def collect_source(crawler, runtime, state, name, bar, overnight):
    ledger = crawler.ledger
    data = ledger.data
    attempts = 0
    previous = None
    while True:
        try:
            if name == "steamspy":
                import_estimates(crawler, runtime, state, bar, overnight_response if overnight else None)
            else:
                await stage(crawler, name, state, bar)
                sync_progress(ledger, name, state)
            return
        except (RetryLater, httpx.TransportError) as error:
            if not overnight:
                raise
            if name != "steamspy":
                sync_progress(ledger, name, state)
            row = state["sources"][name]
            # 一旦有新页入账，就重新计算连续失败次数。整文件下载按完整校验计。
            marker = row.get("new_records", 0)
            attempts = attempts + 1 if marker == previous else 1
            previous = marker
            reason = str(error) if isinstance(error, RetryLater) else "网络连接中断"
            limited = reason == "HTTP 429"
            if attempts > (3 if limited else 56):
                raise RuntimeError(f"{reason} 连续发生，已暂停并保留进度。") from None
            backoff = min(3600 if limited else 900, (900 if limited else 60) * 2 ** (attempts - 1))
            delay = max(backoff, getattr(error, "minimum", 0))
            if delay > 86400:
                raise RuntimeError("服务端要求等待超过一天，已暂停。") from None
            state.update(status="waiting", retry_at=utc(crawler.now() + timedelta(seconds=delay)))
            save(data, state)
            log_event(data, f"{STAGES[name]} {reason}，等待 {delay} 秒后重试")
            bar.draw(row, f"{reason}，{delay} 秒后重试", final=True)
            await asyncio.sleep(delay)
            state.pop("retry_at")
            state["status"] = "collecting"
            save(data, state)


async def collect(runtime, data, state, interval, overnight=False):
    with Crawler(data, sources=SOURCES, pool=PoolConfig()) as crawler:
        crawler.client.event_hooks["response"].append(overnight_response if overnight else check_access)
        if overnight:
            crawler.get = partial(overnight_get, crawler.client)
        if state.get("retry_at"):
            remaining = (datetime.fromisoformat(state["retry_at"]) - crawler.now()).total_seconds()
            if remaining > 0:
                print(f"上次暂停仍在等待期内，{remaining:.0f} 秒后继续。", flush=True)
                await asyncio.sleep(remaining)
            state.pop("retry_at")
        for queue in crawler.queues.values():
            queue.interval = max(queue.interval, interval)
        ledger = crawler.ledger
        for name in STAGES:
            bar = TaskBar(name)
            # 账本和导入收据才是完成凭据。已完成的来源不再进入请求队列。
            row = state["sources"][name]
            done = fronkon.receipt(data) if name == "steamspy" else ledger.completed(name)
            if done and row.get("status") == "success" and row.get("finished_at"):
                if name != "steam_catalog" or (crawler.pool.ids and state.get("released_game_count")
                                                and state.get("catalog_count", 0) >= 10_000):
                    restore_count(crawler, name, row)
                    bar.draw(row, "已跳过", final=True)
                    continue
            state["current_source"] = name
            state["status"] = "collecting"
            save(data, state)
            try:
                await collect_source(crawler, runtime, state, name, bar, overnight)
                if name == "steam_catalog":
                    state["catalog_count"] = state["sources"][name]["new_records"]
                    state["tracking_pool_size"] = len(crawler.pool.ids)
                    if not crawler.pool.ids or state["catalog_count"] < 10_000:
                        raise RuntimeError("目录未达到一万条或追踪池为空，停止后续采集。")
                    if "released_game_count" not in state:
                        state["released_game_count"] = sum(
                            1 for row in crawler.records(name) if released(row))
            except (Exception, asyncio.CancelledError, KeyboardInterrupt):
                if name != "steamspy":
                    sync_progress(ledger, name, state)
                bar.draw(state["sources"][name], "暂停", final=True)
                raise
            bar.draw(state["sources"][name], "完成", final=True)
            save(data, state)
            log_event(data, f"{STAGES[name]} 完成，保存 {state['sources'][name]['new_records']} 条")
        if not crawler.complete() or not fronkon.receipt(data):
            raise RuntimeError("采集尚未完成，不能冻结。")
        if not any(row.get("ratings") for row in crawler.records("steam_curators")):
            raise RuntimeError("鉴赏家推荐记录为空，不能冻结。")
        # 从旧版顺序续采时，最后完成的来源可能不是当前顺序的最后一项。
        end = max(datetime.fromisoformat(row["finished_at"]) for row in state["sources"].values())
        state["finished_at"] = utc(end)
        state["duration_seconds"] = (end - datetime.fromisoformat(state["started_at"])).total_seconds()
        state["current_source"] = None
        state["status"] = "checking"
        save(data, state)
        ledger.beat(end)


def verify(data, state):
    with snapshot(None, data) as raw:
        if not archive_check.report(raw):
            raise RuntimeError("本轮数据验收未通过。")
    state["failed_pages"] = sum(row.get("failed_pages", 0) for row in state["sources"].values())
    state["signature"] = signature(data)
    state["status"] = "frozen"
    save(data, state)
    print(f"本轮已冻结。各来源合计跳过 {state['failed_pages']} 页，详见采集清单。", flush=True)


def execute(runtime, name, action, interval=0, overnight=False):
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,39}", name):
        raise ValueError("批次名只能使用小写英文、数字、下划线和短横线，以字母或数字开头。")
    data = runtime.data / "pending" / name
    if data.resolve() != data:
        raise ValueError("采集路径不能使用目录链接。")
    if action == "status":
        state = load(data)
        if not state and (runtime.data / MANIFEST).is_file():
            official = json.loads((runtime.data / MANIFEST).read_bytes())
            snapshot_time(runtime.data, signature(runtime.data))
            with snapshot(None, runtime.data) as raw:
                counts = dict(raw.db.execute("SELECT source,count(*) FROM latest GROUP BY source"))
                if raw.imported:
                    counts["steamspy"] = raw.imported["rows"]
                expected = {key: row["new_records"] for key, row in official["sources"].items()}
                if counts != expected or set(counts) != set(STAGES):
                    raise RuntimeError("正式账本与清单不一致，请检查批次是否配套。")
            print(f"正式批次 {official['batch_name']} 已冻结，结束于 {official['finished_at']}，"
                  f"仍缺 {official['failed_pages']} 个对象。")
            print(f"待验收批次 {name} 尚未启动。")
            return
        if sys.stdout.isatty():
            if state:
                print(f"批次 {name}  开始 {state['started_at']}  结束 {state['finished_at'] or '—'}")
            else:
                print(f"批次 {name} 尚未启动。")
            for source in STAGES:
                row = state["sources"][source] if state else {}
                status = "完成" if row.get("status") == "success" else "等待"
                if state and source == state.get("current_source"):
                    status = "下载中" if source == "steamspy" and "received" in row else "采集中"
                    if state["status"] == "paused":
                        status = "暂停"
                    elif state["status"] == "waiting":
                        status = "等待重试"
                TaskBar(source).draw(row, status, final=True)
        else:
            print(json.dumps(state, ensure_ascii=False, indent=2) if state else "该批次尚未启动。")
        return
    if action == "collect":
        data.mkdir(parents=True, exist_ok=True)
        with exclusive(runtime.data), exclusive(data):
            state = start(runtime.data, data)
            if not state["finished_at"]:
                # 续采不指定间隔时沿用本轮设置。外部整文件下载独立执行原有限速。
                interval = interval or state.get("interval_seconds", 2)
                state["interval_seconds"] = interval
                try:
                    log_event(data, "启动或恢复采集")
                    asyncio.run(collect(runtime, data, state, interval, overnight))
                except (Exception, KeyboardInterrupt) as exc:
                    state["status"] = "paused"
                    save(data, state)
                    reason = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
                    log_event(data, f"采集暂停，{reason}")
                    raise
            if state["status"] != "frozen":
                verify(data, state)
                log_event(data, f"验收完成，数据已冻结，跳过 {state['failed_pages']} 页")
    else:
        raise ValueError("未知采集操作。")
    if not state or state["status"] != "frozen":
        raise RuntimeError("当前批次尚未冻结，请完成采集并验收。")
    if state["signature"] != signature(data):
        raise RuntimeError("冻结后的数据或契约版本已变化，请核对归档。")
    print(f"本轮目录 data/pending/{name}/", flush=True)
