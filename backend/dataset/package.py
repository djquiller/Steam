"""手动导出素材或按 #45 的来源许可生成数据集压缩包。"""

import argparse
import shutil
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ..common.bootstrap import ROOT, environment
from ..processing.cleaning import clean
from ..processing.storage import parts
from ..crawler.providers.fronkon import LINK, REVISION
from .data_dictionary import DATASET_SOURCES, document, materials
from ..common.results import PUBLIC


POLICY = {
    "steam_tags": "full", "steam_catalog": "full", "steamcharts": "aggregate",
    "steam_review_histogram": "full", "steam_events": "full", "steam_appdetails": "full",
    "steamspy": "aggregate",
    "steam_curators": "full", "steam_morelike": "full",
}
LABELS = {"full": "原始层和清洗层", "aggregate": "仅聚合结果", "omit": "不包含"}
# 没有逐行来源的派生表须显式声明输入。其余表按行检查。
INPUTS = {
    "games": {"steam_catalog", "steam_tags", "steam_appdetails"},
    "detail_checks": {"steam_catalog", "steam_appdetails"},
    "api_calls": {"steam_catalog", "steam_tags"},
}


def full(source):
    return POLICY.get(source, "omit") == "full"


def copy(path, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(path, target)


def raw_sample(raw, folder, limit):
    # 归档本身已经是 gzip 文件，按实际压缩字节判定。只取快照中已发布的页。
    files = []
    sizes = Counter()
    for source, name in raw.db.execute("SELECT DISTINCT source,file FROM latest"):
        if not full(source):
            continue
        path = Path(name)
        if (len(path.parts) != 4 or path.parts[0] != "raw"
                or path.parts[1] != source or not path.match("date=????-??-??/*.jsonl.gz")):
            raise ValueError("原始层分区路径不合法")
        day = path.parent.name[5:]
        sizes[day] += (raw.data / path).stat().st_size
        files.append((day, path))
    size = sizes.total()
    sample = max(sizes) if size > limit else None
    for day, path in files:
        if sample is None or day == sample:
            copy(raw.data / path, folder / path)
    if sample:
        return f"原始层压缩后 {size:,} 字节，超过 {limit:,} 字节限制，只附 UTC {sample} 一天的样本和完整采集脚本。"
    return f"包含获准来源的原始层（压缩后 {size:,} 字节）。"


def clean_copy(root, clean_data, folder):
    included = set()
    approved = pa.array([key for key in POLICY if full(key)], type=pa.string())
    # 仅输出跨游戏的记录数和均值，不带游戏编号、单行示例或明细分区。
    measures = {"monthly_players": ("steamcharts", "avg_players"),
                "steamspy": ("steamspy", "owners_mid")}
    summaries = []
    for name, frame in clean_data.tables.items():
        tagged = "source" in frame.columns
        if not tagged and (name not in INPUTS or not all(map(full, INPUTS[name]))):
            continue
        count = total = 0
        for path in parts(root, name):
            target = folder / path.relative_to(root)
            if not tagged:
                if name == "games" and clean_data.imported:
                    # 英文名来自只允许分发聚合结果的外部数据集。
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with pq.ParquetFile(path) as file:
                        table = file.read()
                        empty = pa.nulls(len(table), type=table.schema.field("name_en").type)
                        pq.write_table(table.set_column(table.schema.get_field_index("name_en"),
                                                        "name_en", empty), target)
                else:
                    copy(path, target)
                included.add(name)
                continue
            with pq.ParquetFile(path) as file:
                for i, batch in enumerate(file.iter_batches(batch_size=65536)):
                    sources = batch.column("source")
                    if name in measures:
                        source, field = measures[name]
                        if POLICY.get(source) == "aggregate":
                            values = batch.column(field).filter(pc.equal(sources, source)).drop_null()
                            count += len(values)
                            total += pc.sum(values).as_py() or 0
                    keep = pc.is_in(sources, value_set=approved)
                    if pc.any(keep).as_py():
                        target.parent.mkdir(parents=True, exist_ok=True)
                        pq.write_table(pa.Table.from_batches([batch.filter(keep)]),
                                       target.with_name(f"{target.stem}-{i}.parquet"))
                        included.add(name)
        if count:
            summaries.append((source, name, field, count, total / count))
    with document(folder, "aggregates") as section:
        section("", "第三方来源的跨记录汇总", ["来源", "表", "字段", "有效数", "均值"], summaries)
    return included


def package(root, clean_data, folder, note):
    included = clean_copy(root, clean_data, folder)
    # 在过滤后的表上重新生成素材，避免样例和极值绕过行过滤。
    materials(folder, clean_data, folder / "materials", allowed=included)
    for pattern in (
        "scripts/*", "config/*", "common/*.py", "crawler/**/*.py", "processing/*.py",
        "pipeline/*.py", "dataset/*.py",
    ):
        for path in (ROOT / "backend").glob(pattern):
            copy(path, folder / path.relative_to(ROOT))
    copy(PUBLIC / "sources.json", folder / PUBLIC.relative_to(ROOT) / "sources.json")
    licenses = [f"- {s['name']}（{s['id']}） {LABELS[POLICY.get(s['id'], 'omit')]}。{s['license']}"
                for s in DATASET_SOURCES]
    (folder / "README.md").write_text(
        f"# Steam 数据集\n\n{note}\n\n采集脚本见 backend/crawler，清洗表见 clean，统计素材见 materials。"
        "未配置的来源不包含。第三方汇总见 aggregates.csv。\n\n"
        "SteamSpy 估算，经 FronkonGames/steam-games-dataset（MIT）获取，仅含聚合结果。"
        f"[原数据集]({LINK})，固定修订 [`{REVISION}`]({LINK}/tree/{REVISION})。\n\n"
        + "\n".join(licenses) + "\n", encoding="utf-8")
    return shutil.make_archive(str(folder), "zip", folder.parent, folder.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-raw-mib", type=int, help="打包并指定原始层压缩上限（MiB），省略时只导出素材")
    args = parser.parse_args()
    if args.max_raw_mib is not None and args.max_raw_mib <= 0:
        parser.error("上限必须大于 0")
    with environment() as runtime:
        folder = runtime.data / "exports" / datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
        target = folder / "Steam"
        packing = args.max_raw_mib is not None

        def archive(raw):
            return raw_sample(raw, target, args.max_raw_mib * 1024**2)

        with runtime.spark() as spark:
            result = clean(spark, runtime.data, output=runtime.temp, archive=archive if packing else None)
            materials(runtime.temp, result, folder / "materials")
            if packing:
                print("压缩包", package(runtime.temp, result, target, result.archive_note))
        print("完整素材（仅供本地使用）", folder / "materials")


if __name__ == "__main__":
    main()
