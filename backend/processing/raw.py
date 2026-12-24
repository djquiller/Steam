"""给一次全量分析冻结原始层索引。归档文件发布后只读，不占用采集器的写事务。"""

import json
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import types as T

from ..crawler.engine import SOURCES
from ..crawler.core.ledger import record_lines
from ..crawler.providers.details import Details
from ..crawler.providers.tags import TAGS
from ..crawler.providers.steamcharts import History
from ..crawler.providers.updates import update_sources
from ..crawler.providers.recommendations import Curators, MoreLike
from ..crawler.providers.fronkon import receipt
from ..common.snapshot import signature, snapshot_time


def sources(db):
    """仅构建来源描述，冻结和清洗均不执行采集请求。"""
    return (*SOURCES, History([], datetime.now).source(),
            *update_sources([], db), Details([]).source(),
            Curators(db, datetime.now).source(), MoreLike([]).source())


def schema(fields):
    """按采集白名单读嵌套 JSON，样本里整列缺失时也有确定类型。"""
    if isinstance(fields, dict):
        return T.StructType([T.StructField(k, schema(v)) for k, v in fields.items()])
    if isinstance(fields, list):
        return T.ArrayType(schema(fields[0]))
    return {int: T.LongType, str: T.StringType, bool: T.BooleanType, float: T.DoubleType}[fields]()


class Snapshot:
    def __init__(self, spark, data, folder, db):
        self.spark = spark
        self.data = data
        self.folder = folder
        self.db = db
        self.imported = receipt(data)
        # 在备份库内限定统一读取范围。续采的多个批次共用轮次，索引须包含此前已成功写入的页。
        names = [s.name for s in sources(db)]
        if not self.imported:
            names.append("steamspy")
        db.execute("CREATE TEMP TABLE selected(source TEXT PRIMARY KEY, round_id TEXT, id INTEGER)")
        db.execute("""
            INSERT INTO selected
            SELECT b.source,b.round_id,b.id FROM main.batches b
            JOIN (SELECT source,max(id) AS id FROM main.batches
                  WHERE status='success' AND successes>0 AND parse_failed=0
                  GROUP BY source) done USING(source,id)
            WHERE b.source IN (""" + ",".join("?" for _ in names) + ")", names)
        db.executescript("""
            CREATE TEMP VIEW batches AS SELECT b.* FROM main.batches b JOIN selected s ON b.id=s.id;
            CREATE TEMP VIEW latest AS
                SELECT l.* FROM main.latest l JOIN selected USING(source,round_id)
                WHERE l.source!='steamcharts' OR json_extract(l.business_key,'$[1]')='monthly'
        """)
        self.counts = dict(db.execute("SELECT source,count(*) FROM latest GROUP BY source"))
        if self.imported:
            self.counts["steamspy"] = self.imported["rows"]
        self.manifest = self._check_manifest()

    def _check_manifest(self):
        # 样例回放没有清单。采集器冻结前的离线验收也使用本快照，此时尚未签名。
        path = self.data / "crawler/manifest.json"
        if not path.is_file():
            return {}
        state = json.loads(path.read_bytes())
        if self.spark is None and state["status"] != "frozen":
            return {}
        snapshot_time(self.data, signature(self.data))
        sources = state["sources"]
        for name in self.counts.keys() | sources.keys():
            row = sources.get(name)
            if not row or row["status"] != "success" or row["new_records"] != self.counts.get(name, 0):
                raise RuntimeError(f"{name} 的冻结清单与归档索引不一致，请核对原始层和账本。")
        if self.imported and sources["steamspy"]["revision"] != self.imported["revision"]:
            raise RuntimeError("steamspy 的冻结清单与导入版本不一致。")
        return state

    def batch_rows(self):
        # 同轮续采和定向补采会产生多条执行记录，最后一条不能代表整轮的覆盖情况。
        for batch in self.db.execute("SELECT * FROM batches"):
            row = dict(batch)
            info = self.manifest.get("sources", {}).get(row["source"])
            if info:
                row.update(started_at=info["started_at"], ended_at=info["finished_at"],
                           successes=info["requests"] - info["failures"])
                for key in ("requests", "failures", "failed_pages", "new_records", "error"):
                    row[key] = info.get(key)
            yield row

    def pool_ids(self):
        if not self.db.execute("PRAGMA table_info(pool_members)").fetchone():
            return ()
        return tuple(r[0] for r in self.db.execute("SELECT appid FROM pool_members ORDER BY appid"))

    def complete_event_ids(self):
        # 空列表表示确认没有公告。翻页失败的游戏只保留明细，不能将缺失月份算作零次更新。
        seen = {r[0] for r in self.db.execute("""
            SELECT DISTINCT json_extract(business_key, '$[0]') FROM latest WHERE source='steam_events'
        """)}
        repair = self.manifest.get("repair", {}).get("steam_events")
        if repair is not None:
            missing = set(repair["remaining"])
        else:
            missing = {r[0] for r in self.db.execute("""
                SELECT p.appid FROM page_failures p JOIN main.batches b ON p.batch_id=b.id
                JOIN selected s USING(source,round_id) WHERE b.source='steam_events'
            """)}
        return sorted(seen - missing)

    def read(self, path, fields):
        return self.spark.read.schema(schema(fields)).option("mode", "FAILFAST").json(path.as_uri())

    def records(self, source, fields):
        # 合并成可切分的输入，避免 Spark 枚举大量小文件。
        path = self.folder / (source + ".jsonl")
        with path.open("wb") as out:
            out.writelines(record_lines(self.db, self.data, source))
        return self.read(path, dict(fields, source=str, requested_at=str, round_id=str))

    def metadata(self, table, fields, rows=None):
        path = self.folder / (table + ".jsonl")
        if rows is None:
            rows = self.db.execute(f"SELECT * FROM {table}")
        with path.open("w", encoding="utf-8") as out:
            for row in rows:
                print(json.dumps(dict(row)), file=out)
        return self.read(path, fields)

    def dictionary(self):
        names = {"tag": {}, "category": {}}
        for line in record_lines(self.db, self.data, TAGS.name):
            row = json.loads(line)
            names[row["kind"]][row["id"]] = row["name"].strip()
        return names


@contextmanager
def snapshot(spark, data):
    ledger = data / "crawler" / "ledger.sqlite3"
    if not ledger.is_file():
        raise FileNotFoundError("没有采集进度库，请先启动采集器。")
    with TemporaryDirectory(prefix="batch-") as folder, closing(
        sqlite3.connect(Path(folder) / "snapshot.sqlite3")
    ) as db:
        db.row_factory = sqlite3.Row
        with closing(sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True)) as live:
            live.backup(db, pages=512)
        # 索引提交和同盘原子发布之间可能正好做了快照。未发布的页不能冒充已采完。
        for (file,) in db.execute("SELECT file FROM pending"):
            for _ in range(50):
                if (data / file).is_file():
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("原始层尚有未发布的页，请等采集器完成发布后重试。")
        yield Snapshot(spark, data, Path(folder), db)
