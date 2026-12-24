"""只读核对真实的去重归档，独立于 pytest 和清洗表的生成时间。"""

import json
from collections import Counter

from ..common.bootstrap import environment
from ..crawler.providers.catalog import CATALOG
from ..crawler.core.ledger import record_lines
from ..crawler.pool import released
from ..crawler.providers.tags import TAGS
from ..processing.raw import snapshot
from ..common.results import SOURCES


CORE = {CATALOG.name}
ITEM_FIELDS = ("appid", "name", "type", "release_date", "is_free", "tags",
               "supported_languages", "reviews.summary_filtered.review_count")
FIELDS = {
    CATALOG.name: ITEM_FIELDS,
    TAGS.name: ("kind", "id", "name"),
}


def present(row, field):
    if field == "is_free":
        # 商店目录和追踪池接口省略默认值 false，缺键表示不免费。
        return row.get("is_free", False) is not None
    if field == "release_date":
        release = row.get("release", {})
        return bool(release.get("steam_release_date") or release.get("original_steam_release_date"))
    value = row
    for key in field.split("."):
        if not isinstance(value, dict):
            return False
        value = value.get(key)
    if isinstance(value, (str, list, dict)):
        return bool(value.strip() if isinstance(value, str) else value)
    return value is not None  # 免费标记为 false、价格或人数为 0 都是有值。


def report(raw):
    latest, = raw.db.execute("""
        SELECT max(round_id) FROM batches WHERE source=? AND status='success'
    """, (CATALOG.name,)).fetchone()
    core = games = 0
    print("各来源按轮次和业务键去重。缺失率为所列字段缺失格数占比，括号内按字段列出。")
    for source in SOURCES:
        name = source["id"]
        fields = FIELDS.get(name, ())
        count = 0
        missing = Counter()
        for line in record_lines(raw.db, raw.data, name):
            row = json.loads(line)
            count += 1
            for field in fields:
                if not present(row, field):
                    missing[field] += 1
            if name == CATALOG.name and row["round_id"] == latest and released(row):
                games += 1
        if name == "steamspy" and raw.imported:
            count = raw.imported["rows"]
        if name in CORE:
            core += count
        rates = "无记录" if not count else "未配置字段"
        if count and fields:
            details = "、".join(f"{key} {missing[key] / count:.2%}" for key in fields)
            rates = f"{missing.total() / (count * len(fields)):.2%}（{details}）"
        print(f"{source['name']}（{name}） 记录数 {count}，缺失率 {rates}")
    print(f"最近完整目录 {latest or '尚未采完'}，type=game 且已发售的游戏数 {games}")
    passed = core >= 10_000
    print(f"自采核心数据 {core} 条，门槛 10000 条，验收{'通过' if passed else '不通过'}")
    return passed


def main():
    with environment() as runtime:
        if not (runtime.data / "crawler/ledger.sqlite3").is_file():
            raise SystemExit("没有采集进度库，自采核心数据为 0 条，验收不通过。")
        with snapshot(None, runtime.data) as raw:
            if not report(raw):
                raise SystemExit(1)


if __name__ == "__main__":
    main()
