"""从同一轮清洗的 Parquet 和索引统计生成数据字典及示例。"""

import csv
import json
from contextlib import contextmanager

import pyarrow.compute as pc
import pyarrow.parquet as pq

from ..processing.storage import parts
from ..common.results import SOURCES

# 补采只供名称字典和数据集使用，不扩充接口信封的来源枚举。
DATASET_SOURCES = SOURCES


def display(value):
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, default=str, sort_keys=True)
    return "" if value is None else str(value)


@contextmanager
def document(folder, name):
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / f"{name}.md").open("w", encoding="utf-8") as md:
        print(f"# {name}\n", file=md)

        def section(key, title, fields, rows):
            print(f"\n## {title}\n", file=md)
            with (folder / f"{name}{key}.csv").open("w", encoding="utf-8-sig", newline="") as out:
                writer = csv.writer(out)

                def line(values):
                    cells = list(map(display, values))
                    writer.writerow(cells)
                    cells = [s.replace("|", r"\|").replace("\r", "").replace("\n", "<br>") for s in cells]
                    print("| " + " | ".join(cells) + " |", file=md)

                line(fields)
                print("|" + "---|" * len(fields), file=md)
                for row in rows:
                    line(row)

        yield section


def profile(root, name, types, anomalies, folder):
    # 日分区从目录恢复日期，年分区直接读取文件内的日期。每批只保留各列的不同值及少量样例。
    samples, count = [], 0
    seen = {key: set() for key in types}
    valid = dict.fromkeys(types, 0)
    for path in parts(root, name):
        day = path.parent.name[5:] if path.parent.name.startswith("date=") else None
        with pq.ParquetFile(path) as file:
            for batch in file.iter_batches(batch_size=8192):
                count += len(batch)
                if day is not None:
                    valid["date"] += len(batch)
                    seen["date"].add(day)
                if len(samples) < 10:
                    for row in batch.slice(0, 10 - len(samples)).to_pylist():
                        if day is not None:
                            row["date"] = day
                        samples.append([row.get(k) for k in types])
                for key, column in zip(batch.schema.names, batch.columns):
                    valid[key] += len(column) - column.null_count
                    values = column.drop_null()
                    if types[key].startswith(("array", "struct", "map")):
                        seen[key].update(map(display, values.to_pylist()))
                    else:
                        seen[key].update(pc.unique(values).to_pylist())

    def fields():
        for key, kind in types.items():
            unique = seen[key]
            yield (key, kind, valid[key], (count - valid[key]) / count if count else None,
                   len(unique), min(unique, default=None), max(unique, default=None))

    with document(folder, name) as section:
        section("", f"字段统计（共 {count:,} 条，复合类型按 JSON 文本比较）",
                ["字段名", "类型", "非空数", "缺失率", "去重数", "最小值", "最大值"], fields())
        section("_anomalies", "异常值（按规则计数）", ["规则", "异常值数量"], anomalies.items())
        section("_samples", "前 10 条示例", types, samples)


def materials(root, clean, folder, *, allowed=None):
    for name, frame in clean.tables.items():
        if allowed is None or name in allowed:
            profile(root, name, dict(frame.dtypes), clean.anomalies[name], folder)
    with document(folder, "sources") as section:
        section("", "原始层按轮次和业务键去重", ["来源", "名称", "记录数"],
                ((s["id"], s["name"], clean.records.get(s["id"], 0)) for s in DATASET_SOURCES))
