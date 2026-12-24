"""清洗结果的输入指纹、校验、发布和复用。原始数据和清洗代码都没变时不重新清洗。"""

import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq
from pyspark.sql.types import StructType

from ..common.snapshot import signature, snapshot_time
from ..dataset.data_dictionary import materials
from .cleaning import Clean, clean
from .raw import snapshot
from .storage import partition, parts, read_table

TABLES = {"games", "reviews", "prices", "detail_checks", "monthly_reviews", "monthly_players",
          "steamspy", "events", "similar", "curator_reviews", "batches", "api_calls"}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def code():
    """清洗规则的指纹，包括决定字段的来源模块。改了代码就要重新清洗。"""
    here = Path(__file__).resolve().parent
    result = hashlib.sha256()
    for path in sorted([*here.glob("*.py"), *(here.parent / "crawler/providers").glob("*.py"),
                        here.parent / "common/clock.py"]):
        result.update(f"{path.name}\n{path.read_text(encoding='utf-8')}".encode())
    return result.hexdigest()


def inputs(data):
    path = data / "crawler/manifest.json"
    if not path.is_file():
        raise RuntimeError("正式采集清单不存在。")
    raw = signature(data)
    end = snapshot_time(data, raw)
    with snapshot(None, data) as source:
        return dict(code=code(), raw=raw, manifest=digest(path), finished_at=end.isoformat(),
                    records=source.counts)


def inventory(root):
    tables = {}
    for name in sorted(TABLES):
        folder = root / "clean" / name
        if not (folder / "_SUCCESS").is_file():
            raise RuntimeError(f"{name} 未写完。")
        files = parts(root, name)
        if set(files) != set(folder.rglob("*.parquet")):
            raise RuntimeError(f"{name} 存在非预期分区。")
        rows = sum(pq.read_metadata(file).num_rows for file in files)
        tables[name] = dict(rows=rows, partition=partition(name),
                            files={file.relative_to(folder).as_posix(): digest(file) for file in files})
    if not tables["games"]["rows"] or len({tables[n]["rows"] for n in ("games", "reviews", "prices")}) != 1:
        raise RuntimeError("游戏、评测、价格表为空或行数不一致。")
    return tables


def save(root, source, result):
    if set(result.tables) != TABLES:
        raise RuntimeError("正式清洗表不齐，未发布。")
    state = dict(inputs=source, created_at=datetime.now(UTC).isoformat(), tables=inventory(root),
                 schemas={name: frame.schema.jsonValue() for name, frame in result.tables.items()},
                 pool_ids=result.pool_ids, event_ids=result.event_ids, imported=result.imported,
                 anomalies=result.anomalies,
                 materials={p.name: digest(p) for p in (root / "materials").iterdir()})
    (root / "clean/manifest.json").write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    return state


def check(root, source):
    path = root / "clean/manifest.json"
    if not path.is_file():
        raise RuntimeError("尚无清洗清单。")
    state = json.loads(path.read_bytes())
    if state.get("inputs") != source or state.get("tables") != inventory(root):
        raise RuntimeError("输入或清洗表已变化。")
    expected = {f"{name}{suffix}" for name in TABLES
                for suffix in (".md", ".csv", "_samples.csv", "_anomalies.csv")}
    expected.update({"sources.csv", "sources.md"})
    if state.get("materials") != {name: digest(root / "materials" / name) for name in expected}:
        raise RuntimeError("清洗素材不完整。")
    return state


def publish(data, stage, state):
    # 只替换清洗生成的目录及同名素材，保留作者其他文件。
    clean_dir = data / "clean"
    if clean_dir.exists():
        for path in clean_dir.rglob("*"):
            relative = path.relative_to(clean_dir)
            if path.resolve() != path or relative.parts[0] not in TABLES | {"manifest.json"}:
                raise RuntimeError(f"清洗目录有未识别路径 {relative}，已停止替换。")
            if path.is_file() and path.name not in {"manifest.json", "_SUCCESS", "._SUCCESS.crc"} and not (
                    path.match("part-*.parquet") or path.match(".part-*.parquet.crc")):
                raise RuntimeError(f"清洗目录有未识别文件 {relative}，已停止替换。")
    previous = data / "clean-previous"
    if previous.exists():
        raise RuntimeError("上次切换尚未完成，请核对 clean-previous。")
    (data / "materials").mkdir(exist_ok=True)
    backup = stage / "previous-materials"
    backup.mkdir()
    moved = []
    if clean_dir.exists():
        clean_dir.rename(previous)
    try:
        for name in state["materials"]:
            dest = data / "materials" / name
            if dest.exists():
                dest.rename(backup / name)
            moved.append(name)
            (stage / "materials" / name).rename(dest)
        (stage / "clean").rename(clean_dir)
    except BaseException:
        for name in reversed(moved):
            dest = data / "materials" / name
            if (backup / name).exists():
                os.replace(backup / name, dest)
            elif not (stage / "materials" / name).exists():
                dest.unlink(missing_ok=True)
        if previous.exists():
            previous.rename(clean_dir)
        raise
    if previous.exists():
        previous.rename(stage / "previous-clean")


def rebuild(spark, data, stage, source):
    """在暂存目录清洗并统计素材，完整校验后替换正式结果。"""
    result = clean(spark, data, output=stage)
    materials(stage, result, stage / "materials")
    state = save(stage, source, result)
    if inputs(data) != source:
        raise RuntimeError("清洗期间输入发生变化，未发布。")
    check(stage, source)
    publish(data, stage, state)
    return state


def prepared(spark, data):
    """取得可直接分析的清洗表和配套素材。没有正式清单的回放数据每次重新清洗。"""
    if not (data / "crawler/manifest.json").is_file():
        result = clean(spark, data)
        materials(data, result, data / "materials")
        return result
    source = inputs(data)
    try:
        state = check(data, source)
        print("清洗校验通过，直接使用已有清洗表。", flush=True)
    except (RuntimeError, OSError, ValueError) as exc:
        print(f"需要重新清洗。{exc}", flush=True)
        temp = data / "tmp"
        temp.mkdir(exist_ok=True)
        with TemporaryDirectory(dir=temp, prefix=f"{os.getpid()}-clean-") as stage:
            state = rebuild(spark, data, Path(stage), source)
    tables = {name: read_table(spark, data, name, StructType.fromJson(schema))
              for name, schema in state["schemas"].items()}
    return Clean(tables, state["anomalies"], tuple(state["pool_ids"]), source["records"],
                 event_ids=tuple(state["event_ids"]), imported=state["imported"])
