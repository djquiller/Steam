"""⑥ 折扣节奏，口径见 contracts/api.md 5.7。"""

from pyspark.sql import functions as F

from .common import box, percent, priced_paid, quantiles, snapshot_date
from .pricing import snapshot_note

# 发售年数档：key、label、年数下限（含），顺序同 api.md 第 4 节。
BINS = [("0", "0 年", 0), ("1", "1 年", 1), ("2", "2 年", 2), ("3-4", "3–4 年", 3), ("5-7", "5–7 年", 5),
        ("8-10", "8–10 年", 8), ("11+", "11 年及以上", 11)]


def age_column(day):
    """发售年数：快照年份减发售年份，快照的月日早于发售的月日时再减 1。"""
    snap = F.lit(day).cast("date")
    early = (F.month(snap) * 100 + F.dayofmonth(snap)) < (F.month("release_date") * 100 + F.dayofmonth("release_date"))
    return F.year(snap) - F.year("release_date") - F.when(early, 1).otherwise(0)


def bin_column(age):
    """从高档往低档判断；年数不到 1 的都在 0 年档。"""
    column = None
    for key, _, low in reversed(BINS[1:]):
        column = F.when(age >= low, F.lit(key)) if column is None else column.when(age >= low, F.lit(key))
    return column.otherwise(F.lit("0"))


def compute(tables):
    day = snapshot_date(tables)
    scope = (priced_paid(tables).where(F.col("release_date").isNotNull())
             .withColumn("bin", bin_column(age_column(day))))
    sale = {r["bin"]: r for r in scope.where(F.col("discount") > 0).groupBy("bin")
            .agg(F.count("*").alias("n"), quantiles("discount").alias("box")).collect()}
    paid = {r["bin"]: r for r in scope.groupBy("bin")
            .agg(F.count("*").alias("paid"), F.count_if(F.col("discount") > 0).alias("on_sale")).collect()}
    main = [{"key": key, "label": label, "n": sale[key]["n"] if key in sale else 0,
             "box": box(sale[key]["box"]) if key in sale else None} for key, label, _ in BINS]
    side = []
    for key, label, _ in BINS:
        count, on_sale = (paid[key]["paid"], paid[key]["on_sale"]) if key in paid else (0, 0)
        side.append({"key": key, "label": label, "paid": count, "on_sale": on_sale,
                     "share": on_sale / count if count else None})
    note, _ = snapshot_note(tables)
    return {
        "main": {"n": sum(b["n"] for b in main), "bins": main, "note": note},
        "side": {"n": sum(b["paid"] for b in side), "bins": side, "note": note},
        "conclusion": conclusion(main, side, day),
    }


def conclusion(main, side, day):
    """模板见 contracts/api.md 5.7。"""
    tail = f"价格为 {day} 的单次快照，只代表这个时点。"
    shares = [b for b in side if b["share"] is not None]
    if not shares:
        return "没有有发售日期的有价付费游戏，无法比较发售年数。" + tail
    boxes = {b["key"]: b["box"] for b in main}
    high = max(shares, key=lambda b: b["share"])
    low = min(shares, key=lambda b: b["share"])
    text = f"有价付费游戏里，发售 {high['label']}的打折比例最高，为 {percent(high['share'])}"
    if boxes[high["key"]]:
        text += f"，正在打折的折扣中位数为降价 {percent(boxes[high['key']]['median'])}"
    if len(shares) > 1:
        text += f"；发售 {low['label']}的最低，为 {percent(low['share'])}"
    return text + "，促销力度可以按发售年数安排。" + tail
