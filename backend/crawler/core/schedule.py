"""按主机调度，每发完一条请求都重新选任务。"""

from collections import deque
from datetime import UTC, datetime, timedelta
from functools import partial
from urllib.robotparser import RobotFileParser

from .sources import API, STORE
from ...common.clock import BEIJING


INTERVALS = {API: 1, STORE: 1.5, "steamcharts.com": 2, "steamspy.com": 60}


def paused(source, level):
    return source.host == API and level == "level2"


def planned(now):
    return now, now.astimezone(BEIJING).date().isoformat()


def next_run(source, last, now, level):
    if not source.enabled() or (last and last["status"] == "success"):
        return None
    due = now
    if last and last["status"] == "failed":
        due = max(due, datetime.fromisoformat(last["ended_at"]) + timedelta(minutes=15))
    elif last and last["retry_at"]:
        due = max(due, datetime.fromisoformat(last["retry_at"]))
    if paused(source, level):
        tomorrow = now.astimezone(UTC) + timedelta(days=1)
        due = max(due, tomorrow.replace(hour=0, minute=0, second=0, microsecond=0))
    return due


class Queue:
    def __init__(self, host, sources):
        self.host = host
        self.interval = INTERVALS.get(host, 2)
        self.sources = sources
        self.active = self.since = None
        self.waiting = {}
        self.in_flight = False
        self.writes = deque()
        self.started_at = None
        self.robots = RobotFileParser()
        self.expires = None

    def defer(self, operation, *args, **kwargs):
        self.writes.append(partial(operation, *args, **kwargs))

    def flush(self):
        # 只移除已提交的操作。发布或建池遇锁时不能回头再写一次整页。
        while self.writes:
            self.writes[0]()
            self.writes.popleft()

    def needs_rules(self, now):
        return self.host != API and (self.expires is None or now >= self.expires)

    def update_rules(self, response, now):
        self.robots = RobotFileParser()
        if response.status_code == 404:
            self.robots.allow_all = True
        else:
            self.robots.parse(response.text.splitlines())
        self.expires = now + timedelta(hours=12)

    def store_request(self, ready, now):
        self.waiting = {s.name: self.waiting.get(s.name, now) for s, *_ in ready}
        oldest = min(ready, key=lambda r: self.waiting[r[0].name])
        selected = oldest if now - self.waiting[oldest[0].name] >= timedelta(seconds=30) else ready[0]
        self.waiting[selected[0].name] = now
        return selected

    def next_request(self, ledger, now):
        if self.in_flight:
            return None
        # 令牌在派发前持久化，实际发起请求还要等工作线程就绪。
        if self.started_at and now < self.started_at + timedelta(seconds=self.interval):
            return None
        if not ledger.available(self.host, now):
            return None
        level = ledger.degradation(now) if self.host == API else "none"
        ready = []
        for source in self.sources:
            if not source.enabled() or ledger.completed(source.name):
                continue
            last = ledger.last(source.name)
            due = next_run(source, last, now, level)
            if due is not None and due <= now:
                ready.append((source, last))
            if source.name in ("steam_catalog", "steam_tags"):
                # 目录和字典按指定顺序执行，退避期间也不越过当前来源。
                break

        if not ready:
            return None
        selected = self.store_request(ready, now) if self.host == STORE else self.pick(ready, now)
        source, batch = selected
        if not batch:
            slot, round_id = planned(now)
            batch = ledger.start(source.name, slot, round_id, now)
        elif batch["status"] == "failed":
            batch = ledger.start(source.name, datetime.fromisoformat(batch["scheduled_at"]),
                                 batch["round_id"], now, cursor=batch["cursor"])
        return source, batch

    def pick(self, ready, now):
        if ready[0][1] is None:
            self.active = None
        if self.active == ready[0][0] and now - self.since >= timedelta(minutes=15):
            # 游标在每页成功时已提交，时间片用完后先让队列中的其他任务发一次。
            self.active = None
            if len(ready) > 1:
                ready.pop(0)
        source = ready[0][0]
        if self.active != source:
            self.active, self.since = source, now
        return ready[0]
