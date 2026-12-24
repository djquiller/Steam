"""读入已校验的清洗表，算出全部已实现接口的结果，写到 data/results/。"""

import hashlib
from datetime import UTC, datetime

from pyspark.sql.types import StructType

from ..common.results import write_result
from ..processing.manifest import check, inputs
from ..processing.storage import read_table
from . import (concentration, curators, discounts, features, lifecycle, opportunity, overview, pricing,
               recommender, supply, timing)

# 已实现的接口，顺序同 api.md 第 2 节。未列出的接口由 API 返回 not_ready。
TABS = {
    "overview": overview.compute,
    "supply": supply.compute,
    "concentration": concentration.compute,
    "opportunity": opportunity.compute,
    "features": features.compute,
    "pricing": pricing.compute,
    "discounts": discounts.compute,
    "timing": timing.compute,
    "lifecycle": lifecycle.compute,
    "curators": curators.compute,
    "recommender": recommender.compute,
}
# 除响应体外还要另写一个文件的接口：compute 返回 (data, 附带文件的内容)。
EXTRA = {"recommender": recommender.GAMES}
INDEX = "analysis"


def stamp(value):
    """带 Z 的 UTC 时间，截到整秒。"""
    return value.astimezone(UTC).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def file_digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None


def with_pool(spark, tables, pool_ids):
    """追踪池以单列表 pool(appid) 的形式交给各 Tab。"""
    pool = spark.createDataFrame([(int(appid),) for appid in pool_ids], "appid long")
    return {**tables, "pool": pool}


def load(spark, data):
    """正式数据：清洗清单校验通过才读清洗表，不自动重新清洗。返回清洗表、冻结时刻和清洗清单摘要。"""
    try:
        source = inputs(data)
        state = check(data, source)
    except (RuntimeError, OSError, ValueError) as exc:
        raise RuntimeError(f"清洗表校验未通过，请先运行 backend\\scripts\\clean.cmd。{exc}") from exc
    tables = {name: read_table(spark, data, name, StructType.fromJson(schema))
              for name, schema in state["schemas"].items()}
    tables = with_pool(spark, tables, state["pool_ids"])
    return tables, datetime.fromisoformat(source["finished_at"]), file_digest(data / "clean/manifest.json")


def run(data, tables, as_of, *, clean=None, now=None):
    """先算完全部结果再写文件，中途失败不留下半套结果。analysis.json 最后写。

    clean 是所用清洗清单的 SHA-256；回放样本没有清洗清单，为 None。
    """
    generated, frozen = stamp(now or datetime.now(UTC)), stamp(as_of)

    def envelope(data):
        return {"status": "ok", "generated_at": generated, "data_as_of": frozen, "notice": None, "data": data}

    files = {}
    for code, compute in TABS.items():
        result = compute(tables)
        if code in EXTRA:
            result, extra = result
            files[EXTRA[code]] = envelope(extra)
        files[code] = envelope(result)
    results = {}
    for name, body in files.items():
        path = write_result(data, name, body)
        results[name] = {"file": path.name, "sha256": file_digest(path), "generated_at": generated}
    index = {"clean_manifest": clean, "generated_at": generated, "data_as_of": frozen, "results": results}
    write_result(data, INDEX, index)
    return index
