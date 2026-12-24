"""按冻结批次组织清洗，不启动分析和展示。"""

from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import DataFrame, functions as F

from ..crawler.providers.catalog import CATALOG, ITEM
from .catalog_tables import write_catalog
from .raw import snapshot
from .source_tables import estimates, write_monthly_players, write_recommendations, write_updates
from .storage import table_writer

BATCH = {
    "id": int, "source": str, "round_id": str, "scheduled_at": str, "started_at": str,
    "ended_at": str, "requests": int, "successes": int, "failures": int, "new_records": int,
    "degradation": str, "status": str, "failed_pages": int, "error": str,
}


@dataclass
class Clean:
    tables: dict[str, DataFrame]
    anomalies: dict[str, dict[str, int]]
    pool_ids: tuple[int, ...] = ()
    records: dict[str, int] = field(default_factory=dict)
    archive_note: str = ""
    event_ids: tuple[int, ...] = ()
    imported: dict | None = None


def clean(spark, data: Path, *, output=None, archive=None) -> Clean:
    result = Clean({}, {})
    root = output or data

    with snapshot(spark, data) as raw:
        write = table_writer(root, result)
        result.records = raw.counts
        result.imported = raw.imported
        result.pool_ids = raw.pool_ids()
        result.event_ids = tuple(raw.complete_event_ids())
        if archive is not None:
            result.archive_note = archive(raw)
        batches = raw.metadata("batches", BATCH, raw.batch_rows())
        write("batches", batches, "started_at")
        calls = raw.metadata("api_calls", {"day": str, "count": int})
        write("api_calls", calls.select(F.to_date("day").alias("date"), "count"))

        if "steamspy" in raw.counts:
            write("steamspy", estimates(raw))
        write_catalog(raw, raw.records(CATALOG.name, ITEM), result.tables, write)

        if "steamcharts" in raw.counts:
            write_monthly_players(raw, write)
        write_updates(raw, write)
        write_recommendations(raw, write)
    return result
