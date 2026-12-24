"""根据已发布的采集账本生成采集状态，不启动 Spark。"""

import os
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from ..crawler.core.ledger import Ledger
from ..crawler.core.meta import metadata
from ..crawler.providers.fronkon import receipt
from ..common.results import write_result


def publish_meta(data, now=None):
    from ..processing.raw import sources

    now = now or datetime.now(UTC)
    exists = (data / "crawler/ledger.sqlite3").is_file()
    # 单独导入时可能还没有本地采集库，借用空库生成未启动行，不创建正式进度或心跳。
    temp = data / "tmp"
    temp.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=temp, prefix=f"{os.getpid()}-") as work:
        ledger = Ledger(data if exists else Path(work), (70_000, 80_000), readonly=exists)
        with closing(ledger.db):
            size = 0
            if ledger.db.execute("PRAGMA table_info(pool_members)").fetchone():
                size, = ledger.db.execute("SELECT count(*) FROM pool_members").fetchone()
            jobs = {s.name: s for s in sources(ledger.db)}
            body = metadata(ledger, jobs, size, now, frozen=True, imported=receipt(data))
            write_result(data, "meta", body)
