"""采集批次、去重索引和文件发布共用一个事务；只有采集引擎写入。"""

import gzip
import json
import os
import sqlite3
from datetime import datetime, timedelta
from itertools import groupby
from pathlib import Path

from .sources import API, Page, Source
from ...common.clock import BEIJING, utc


class Ledger:
    def __init__(self, data: Path, thresholds, *, readonly=False):
        self.data = data
        self.thresholds = thresholds
        if readonly:
            path = data / "crawler/ledger.sqlite3"
            self.db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
            self.db.row_factory = sqlite3.Row
            return
        self.staging = data / "crawler" / "staging"
        self.staging.mkdir(parents=True, exist_ok=True)
        # 同步等待会卡住所有主机和心跳。锁忙时把重试交回调度器。
        self.db = sqlite3.connect(data / "crawler" / "ledger.sqlite3", timeout=0.05)
        self.db.row_factory = sqlite3.Row
        try:
            self._initialize()
        except BaseException:
            self.db.close()
            raise

    def _initialize(self):
        # 只读脚本可一直持有旧快照，写入者仍能提交新的采集批次和心跳。
        mode, = self.db.execute("PRAGMA journal_mode=WAL").fetchone()
        if mode != "wal":
            raise RuntimeError("采集进度库无法启用 WAL 模式")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS batches (
                id INTEGER PRIMARY KEY, source TEXT, round_id TEXT, scheduled_at TEXT,
                started_at TEXT, ended_at TEXT, requests INTEGER DEFAULT 0,
                successes INTEGER DEFAULT 0, failures INTEGER DEFAULT 0,
                new_records INTEGER DEFAULT 0, degradation TEXT DEFAULT 'none',
                status TEXT DEFAULT 'running', cursor TEXT, error TEXT,
                retries INTEGER DEFAULT 0, retry_at TEXT, failed_pages INTEGER DEFAULT 0,
                parse_failed INTEGER DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS history ON batches(source, id);
            CREATE TABLE IF NOT EXISTS latest (
                source TEXT, round_id TEXT, business_key TEXT, file TEXT, line INTEGER,
                PRIMARY KEY (source, round_id, business_key)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS pending (file TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS api_calls (day TEXT PRIMARY KEY, count INTEGER);
            CREATE TABLE IF NOT EXISTS degradation_events (
                batch_id INTEGER REFERENCES batches(id), time TEXT, level TEXT, description TEXT
            );
            CREATE TABLE IF NOT EXISTS tokens (host TEXT PRIMARY KEY, available_at TEXT);
            CREATE TABLE IF NOT EXISTS heartbeats (at TEXT PRIMARY KEY);
            DROP TABLE IF EXISTS top_names;
            DROP TABLE IF EXISTS game_names;
        """)
        columns = {row["name"] for row in self.db.execute("PRAGMA table_info(batches)")}
        if "failed_pages" not in columns:
            self.db.execute("ALTER TABLE batches ADD COLUMN failed_pages INTEGER DEFAULT 0")
        if "parse_failed" not in columns:
            with self.db:
                self.db.execute("ALTER TABLE batches ADD COLUMN parse_failed INTEGER DEFAULT 0")
                self.db.execute("""
                    UPDATE batches SET parse_failed=1 WHERE status='running' AND error='parse'
                """)
        if "progress" not in columns:
            # 旧库只有批次总数，按批次开始日迁移。此后每页按实际采集日入账。
            self.db.executescript("""
                BEGIN;
                ALTER TABLE batches ADD COLUMN progress REAL;
                CREATE TABLE daily_records (
                    source TEXT, day TEXT, count INTEGER, PRIMARY KEY(source, day)
                );
                INSERT INTO daily_records
                    SELECT source, date(started_at, '+8 hours'), SUM(new_records)
                    FROM batches GROUP BY source, date(started_at, '+8 hours');
                COMMIT;
            """)
        if not self.db.execute("PRAGMA table_info(page_failures)").fetchone():
            # 旧版 SteamSpy 短页即停。若成功批次最后一个请求还写入了游戏，
            # 就没有读到终止空页。保留归档，撤回这类批次的成功标记。
            self.db.executescript("""
                BEGIN;
                CREATE TABLE page_failures (
                    batch_id INTEGER REFERENCES batches(id), request INTEGER, at TEXT,
                    appid INTEGER, curator_id INTEGER, part TEXT, error TEXT, reason TEXT,
                    PRIMARY KEY(batch_id, request)
                );
                UPDATE batches AS b SET status='failed', error='missing_terminal'
                WHERE source='steamspy' AND status='success' AND EXISTS (
                    SELECT 1 FROM latest AS l
                    WHERE l.source=b.source AND l.round_id=b.round_id
                      AND l.file LIKE '%-' || b.id || '-' || b.requests || '.jsonl.gz'
                );
                COMMIT;
            """)
        # 旧版月表和短期序列交错采集。若仅剩最后一款的短期页，无需再发请求。
        with self.db:
            self.db.execute("""
                UPDATE batches SET cursor=NULL,progress=1,ended_at=coalesce(ended_at,?),
                  status=CASE WHEN successes>0 AND parse_failed=0 AND failed_pages<=successes
                         THEN 'success' ELSE 'failed' END
                WHERE source='steamcharts' AND status='running' AND cursor GLOB '[0-9]*:[0-9]*'
                  AND CAST(substr(cursor,1,instr(cursor,':')-1) AS INTEGER)+1
                    =CAST(substr(cursor,instr(cursor,':')+1) AS INTEGER)
            """, (utc(datetime.now(BEIJING)),))
        self.publish()

    @property
    def heartbeat(self):
        row = self.db.execute("SELECT at FROM heartbeats ORDER BY rowid DESC LIMIT 1").fetchone()
        return row[0] if row else None

    def beat(self, now):
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO heartbeats VALUES (?)", (utc(now),))

    def batches(self, source: str):
        return self.db.execute("SELECT * FROM batches WHERE source=? ORDER BY id", (source,))

    def completed(self, source):
        return self.db.execute("""
            SELECT 1 FROM batches WHERE source=? AND status='success'
                AND successes>0 AND parse_failed=0 LIMIT 1
        """, (source,)).fetchone() is not None

    def last(self, source: str):
        return self.db.execute(
            "SELECT * FROM batches WHERE source=? ORDER BY id DESC LIMIT 1", (source,)
        ).fetchone()

    def start(self, source, slot, round_id, now, *, cursor=None):
        with self.db:
            self.db.execute("""
                INSERT INTO batches (source, scheduled_at, round_id, started_at, cursor)
                VALUES (?, ?, ?, ?, ?)
            """, (source, utc(slot), round_id, utc(now), cursor))
        return self.last(source)

    def calls(self, day):
        row = self.db.execute("SELECT count FROM api_calls WHERE day=?", (day,)).fetchone()
        return row[0] if row else 0

    def records_today(self, now):
        day = now.astimezone(BEIJING).date().isoformat()
        return dict(self.db.execute("SELECT source,count FROM daily_records WHERE day=?", (day,)))

    def degradation(self, now):
        count = self.calls(utc(now)[:10])
        first, second = self.thresholds
        return "level2" if count >= second else "level1" if count >= first else "none"

    def available(self, host, now):
        row = self.db.execute("SELECT available_at FROM tokens WHERE host=?", (host,)).fetchone()
        return not row or now >= datetime.fromisoformat(row[0])

    def degradation_events(self):
        return self.db.execute("SELECT * FROM degradation_events ORDER BY rowid").fetchall()

    def _record_level(self, batch_id, now, level):
        # 一个长批次可能跨过多个门槛，逐个保留事件，并关联触发请求的批次。
        last = self.db.execute(
            "SELECT level FROM degradation_events ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
        if level == (last["level"] if last else "none"):
            return
        description = {
            "none": "UTC 日切换，调用计数归零，恢复正常",
            "level1": "API 调用达到一级阈值，记录事件，保持原频率",
            "level2": "所有 API 任务顺延到次日",
        }[level]
        self.db.execute("INSERT INTO degradation_events VALUES (?, ?, ?, ?)",
                        (batch_id, utc(now), level, description))

    def reserve(self, source, batch, now, interval):
        # 容量为 1 的令牌桶。发送前扣除，重启后仍需等到下一枚令牌。
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO tokens VALUES (?, ?)",
                            (source.host, utc(now + timedelta(seconds=interval))))
            if source.host == API:
                self.db.execute("""
                    INSERT INTO api_calls VALUES (?, 1)
                    ON CONFLICT(day) DO UPDATE SET count=count+1
                """, (utc(now)[:10],))
            level = self.degradation(now)
            if source.host == API:
                self._record_level(batch["id"], now, level)
            # 请求发出后进程可能被中断，续采时将未收到结果的请求计作失败。
            self.db.execute("""
                UPDATE batches SET failures=requests-successes, requests=requests+1, degradation=?
                WHERE id=?
            """, (level, batch["id"]))
        return self.last(source.name)

    def failed(self, source: Source, batch, now, error, *, transient=False, reason=None, rules=False):
        retries = batch["retries"] + 1
        retry = transient and retries <= 3
        with self.db:
            if retry and source.host != API:
                self.db.execute("UPDATE tokens SET available_at=max(available_at, ?) WHERE host=?",
                                (utc(now + timedelta(seconds=2**retries)), source.host))
            target = source.target() if source.target and not rules else None
            if not retry and not rules and source.next_cursor and (target or not source.target):
                if target:
                    self.db.execute("INSERT INTO page_failures VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                                    (batch["id"], batch["requests"], utc(now), target.appid,
                                     target.curator_id, target.part, error, reason or error))
                self._advance(batch, source.next_cursor(), now, error=error, target=target)
                return
            # 已有失败页时，后续页的临时错误不能覆盖最终失败原因。
            if retry and batch["failed_pages"]:
                error = batch["error"]
            self.db.execute("""
                UPDATE batches SET failures=failures+1, status=?, ended_at=?, error=?,
                    retries=?, retry_at=?
                WHERE id=?
            """, ("running" if retry else "failed", None if retry else utc(now), error, retries,
                  utc(now + timedelta(seconds=2**retries)) if retry else None, batch["id"]))

    def interrupt(self, batch, now, error="interrupted"):
        with self.db:
            self.db.execute("""
                UPDATE batches SET status='failed', ended_at=?, error=?,
                    failures=requests-successes WHERE id=?
            """, (utc(now), error, batch["id"]))

    def rules_received(self, batch):
        # robots 请求消耗主机令牌，但不计为该来源成功采到一页。
        with self.db:
            self.db.execute("""
                UPDATE batches SET requests=requests-1, retries=0, retry_at=NULL
                WHERE id=?
            """, (batch["id"],))

    def save(self, source: Source, batch, page: Page, requested: datetime, now: datetime):
        round_id = utc(page.timestamp) if page.timestamp else batch["round_id"]
        stamp = requested.strftime("%Y%m%dT%H%M%S%fZ")
        filename = f"{stamp}-{batch['id']}-{batch['requests']}.jsonl.gz"
        folder = "raw"
        path = f"{folder}/{source.name}/date={utc(requested)[:10]}/{filename}"
        rows = {json.dumps([row[k] for k in source.key]): row for row in page.rows}
        with gzip.open(self.staging / filename, "wt", encoding="utf-8") as out:
            for row in rows.values():
                record = dict(row, source=source.name, round_id=round_id, requested_at=utc(requested))
                print(json.dumps(record, ensure_ascii=False), file=out)

        # 游标、最新版本和待发布文件一起提交。断电后只需继续发布，不再请求该页。
        with self.db:
            added = 0
            for line, key in enumerate(rows):
                identity = (source.name, round_id, key)
                inserted = self.db.execute(
                    "INSERT OR IGNORE INTO latest VALUES (?, ?, ?, ?, ?)", (*identity, path, line)
                )
                if inserted.rowcount:
                    added += 1
                else:
                    self.db.execute("""
                        UPDATE latest SET file=?, line=?
                        WHERE source=? AND round_id=? AND business_key=?
                    """, (path, line, *identity))
            self.db.execute("INSERT INTO pending VALUES (?)", (path,))
            if added:
                self.db.execute("""
                    INSERT INTO daily_records VALUES (?, ?, ?)
                    ON CONFLICT(source, day) DO UPDATE SET count=count+excluded.count
                """, (source.name, requested.astimezone(BEIJING).date().isoformat(), added))
            if page.progress is not None:
                self.db.execute("UPDATE batches SET progress=? WHERE id=?", (page.progress, batch["id"]))
            self._advance(batch, page.cursor, now, round_id=round_id, added=added,
                          target=source.target() if source.target else None)

    def skip(self, batch, cursor, now):
        with self.db:
            self._advance(batch, cursor, now)

    def _advance(self, batch, cursor, now, *, round_id=None, added=0, error=None, target=None):
        # 请求失败按次计，放弃的页只计一次。单独保留解析失败，避免被后续网络错误覆盖。
        failed = error is not None
        parse_failed = not target and (batch["parse_failed"] or error == "parse")
        failed_pages = batch["failed_pages"] + int(failed)
        if not failed and failed_pages:
            error = batch["error"]
        status = "running"
        if failed and target:
            self.db.execute("UPDATE batches SET progress=? WHERE id=?", (target.progress, batch["id"]))
        if cursor is None:
            successes = batch["successes"] + int(not failed)
            # 公告和鉴赏家按对象判定，防止一个多页对象掩盖其他对象的大面积失败。
            total = (target and target.total) or (successes + failed_pages)
            status = "failed" if parse_failed or not successes or failed_pages * 2 > total else "success"
        self.db.execute("""
            UPDATE batches SET round_id=?, successes=successes+?, failures=failures+?,
                failed_pages=?, parse_failed=?, new_records=new_records+?, cursor=?, status=?, ended_at=?,
                error=?, retries=0, retry_at=NULL
            WHERE id=?
        """, (round_id or batch["round_id"], not failed, failed, failed_pages, parse_failed, added,
              cursor, status, utc(now) if cursor is None else None, error, batch["id"]))

    def publish(self):
        for (path,) in self.db.execute("SELECT file FROM pending").fetchall():
            target = self.data / path
            target.parent.mkdir(parents=True, exist_ok=True)
            if not target.exists():
                os.rename(self.staging / target.name, target)
            with self.db:
                self.db.execute("DELETE FROM pending WHERE file=?", (path,))

    def records(self, source: str, round_id: str | None = None):
        """顺序读取各文件，仅返回每个去重键最后一次成功的记录。"""
        for line in record_lines(self.db, self.data, source, round_id):
            yield json.loads(line)


def record_lines(db, data, source, round_id=None):
    """采集引擎与批处理快照都按同一份去重索引读不可变归档。"""
    query = "SELECT file,line FROM latest WHERE source=?"
    params = [source]
    if round_id is not None:
        query += " AND round_id=?"
        params.append(round_id)
    index = db.execute(query + " ORDER BY file,line", params)
    for path, lines in groupby(index, lambda row: row["file"]):
        selected = {row["line"] for row in lines}
        with gzip.open(data / path, "rb") as stream:
            for i, line in enumerate(stream):
                if i in selected:
                    yield line
