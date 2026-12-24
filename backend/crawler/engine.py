"""采集引擎：同一主机一次只执行一页，不同主机独立运行。"""

import asyncio
import json
import logging
import sqlite3
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import httpx

from ..common.results import write_result
from .providers.catalog import CATALOG
from .providers.details import Details
from .core.ledger import Ledger
from .core.meta import metadata
from .pool import Pool, PoolConfig
from .core.schedule import Queue
from .core.sources import API, ParseError
from .providers.tags import TAGS
from .providers.steamcharts import History
from .providers.updates import update_sources
from .providers.recommendations import Curators, MoreLike
from .core.transport import AGENT, Replay, anonymous_client, decode

SOURCES = (CATALOG, TAGS)


def parse_reason(exc):
    if isinstance(exc, ParseError):
        return str(exc)
    # 库异常的消息可能包含输入值，不能原样持久化。
    return {KeyError: "缺少必需字段", TypeError: "字段类型不符", AttributeError: "对象结构不符",
            IndexError: "列表长度不符", OverflowError: "数值越界", json.JSONDecodeError: "无效 JSON",
            UnicodeDecodeError: "字符编码无效"}.get(type(exc), "字段值或格式无效")


@contextmanager
def retry_on_lock(action):
    """只让临时锁冲突留到下一次调度，其他数据库故障仍向上报告。"""
    try:
        yield
    except sqlite3.OperationalError as exc:
        # 扩展错误码的低八位是主错误码。
        code = getattr(exc, "sqlite_errorcode", 0) & 0xff
        if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise
        logging.warning("采集进度库锁冲突，%s 失败，稍后重试", action)


class Crawler:
    def __init__(self, data, *, sources=(TAGS,), get=None, record=None,
                 now=lambda: datetime.now(UTC), thresholds=(70_000, 80_000),
                 pool: PoolConfig | None = None):
        # 旧库首次切换日志模式需要独占锁，此时尚未启动事件循环。
        while True:
            with retry_on_lock("初始化"):
                self.ledger = Ledger(data, thresholds)
                try:
                    self.pool = Pool(self.ledger, pool, now()) if pool else None
                except BaseException:
                    self.ledger.db.close()
                    raise
                break
            time.sleep(1)
        if self.pool:
            sources = (*sources, History(self.pool.ids, now).source(),
                       Details(self.pool.ids).source(),
                       *update_sources(self.pool.ids, self.ledger.db),
                       Curators(self.ledger.db, now).source(), MoreLike(self.pool.ids).source())
        self.sources = {source.name: source for source in sources}
        self.queues = {host: Queue(host, [s for s in sources if s.host == host])
                       for host in {s.host for s in sources}}
        self.client = anonymous_client() if get is None else None
        self.get = self.client.get if self.client is not None else get
        self.record = record
        self.now = now
        self.next_beat = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        try:
            if self.client is not None:
                self.client.close()
        finally:
            self.ledger.db.close()

    def records(self, source):
        return self.ledger.records(source)

    async def heartbeat(self):
        now = self.now()
        if self.next_beat and now < self.next_beat:
            return
        with retry_on_lock("写心跳"):
            self.ledger.beat(now)
            size = len(self.pool.ids) if self.pool else 0
            from .providers.fronkon import receipt
            body = metadata(self.ledger, self.sources, size, now, imported=receipt(self.ledger.data))
            self.next_beat = now + timedelta(seconds=60)
            try:
                await asyncio.to_thread(write_result, self.ledger.data, "meta", body)
            except OSError:
                logging.exception("采集状态发布失败，保留上一份结果，下次心跳重试")

    def complete(self):
        return all(self.ledger.completed(name) for name in self.sources) and not self.ledger.db.execute(
            "SELECT 1 FROM pending LIMIT 1").fetchone()

    async def run(self, *, once=False):
        async def worker(host):
            while True:
                await self.step(host)
                if once:
                    return
                await asyncio.sleep(0.25)

        # 每个主机只有一个工作协程。阻塞的网络请求放在线程中，不延误其他主机和心跳。
        async with asyncio.TaskGroup() as tasks:
            for host in self.queues:
                tasks.create_task(worker(host))
            while not once:
                await self.heartbeat()
                # 锁忙时不推进心跳计划，首次心跳也可能尚未写入。
                delay = (self.next_beat - self.now()).total_seconds() if self.next_beat else 0
                await asyncio.sleep(max(1, delay))
        if once:
            await self.heartbeat()

    async def step(self, host):
        queue = self.queues[host]
        with retry_on_lock(host):
            if self.pool and host != API and not self.pool.ids:
                return
            # 请求发出前遇锁可重新调度。收到响应后只重试未完成的写入，不重复扣令牌。
            if not queue.writes:
                await self._request(queue)
            queue.flush()

    async def _request(self, queue):
        host = queue.host
        now = self.now()
        request = queue.next_request(self.ledger, now)
        if not request:
            return
        source, batch = request
        url = f"https://{host}{source.path(batch['cursor'])}"
        rules = queue.needs_rules(now)
        if rules:
            url = f"https://{host}/robots.txt"
        elif host != API and not queue.robots.can_fetch(AGENT, url):
            self.ledger.interrupt(batch, now, "robots")
            return
        batch = self.ledger.reserve(source, batch, now, queue.interval)

        def send():
            queue.started_at = self.now()
            return self.get(url)

        queue.in_flight = True
        try:
            response = await asyncio.to_thread(send)
        except (httpx.HTTPError, httpx.InvalidURL, ValueError):
            queue.defer(self.ledger.failed, source, batch, self.now(), "network", transient=True, rules=rules)
            return
        finally:
            queue.in_flight = False
        code = response.status_code
        if rules and code in (200, 404):
            queue.update_rules(response, self.now())
            queue.defer(self.ledger.rules_received, batch)
            return
        if code != 200 and not (source.name == "steamcharts" and code == 404 and not rules):
            queue.defer(self.ledger.failed, source, batch, self.now(), f"http_{code}",
                        transient=code == 429 or code >= 500, rules=rules)
            return
        try:
            page = decode(source, response, self.record, batch["cursor"])
        except (ValueError, KeyError, TypeError, OverflowError, AttributeError, IndexError) as exc:
            queue.defer(self.ledger.failed, source, batch, self.now(), "parse", reason=parse_reason(exc),
                        transient=source.name == "steamspy")
            return
        if not page.rows:
            queue.defer(self.ledger.skip, batch, page.cursor, self.now())
            return
        queue.defer(self.ledger.save, source, batch, page, queue.started_at, self.now())
        queue.defer(self.ledger.publish)
        if self.pool and page.cursor is None:
            queue.defer(self.pool.update, source.name, self.now())
