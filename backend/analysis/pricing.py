"""⑤ 定价区间，口径见 contracts/api.md 5.6。"""

from pyspark.sql import functions as F

from .common import amount, box, priced_paid, quantiles, snapshot_date

# 价格档：key、label、原价下限（含），顺序同 api.md 第 4 节。免费游戏的下限为 None。
TIERS = [("free", "免费", None), ("0-10", "0–10 元", 0), ("10-30", "10–30 元", 10), ("30-50", "30–50 元", 30),
         ("50-100", "50–100 元", 50), ("100-200", "100–200 元", 100), ("200+", "200 元及以上", 200)]


def snapshot_note(tables):
    """价格快照说明，⑤ 和 ⑥ 共用。"""
    paid, on_sale = priced_paid(tables).agg(F.count("*"), F.count_if(F.col("discount") > 0)).first()
    share = f"{on_sale / paid:.1%}" if paid else "0.0%"
    return (f"价格为 {snapshot_date(tables)} 单次快照，当时 {share} 的有价付费游戏在打折，只代表这个时点。",
            snapshot_date(tables))


def tier_column():
    """价格档。付费游戏从高档往低档判断，第一个满足「原价 ≥ 下限」的就是所在档。"""
    paid = None
    for key, _, low in reversed(TIERS[1:]):
        test = F.col("original_price") >= F.lit(low)
        paid = F.when(test, F.lit(key)) if paid is None else paid.when(test, F.lit(key))
    return F.when(F.col("is_free"), F.lit("free")).otherwise(paid)


def compute(tables):
    games = tables["games"].select("appid", "is_free").join(
        tables["reviews"].select("appid", "review_count"), "appid")
    prices = tables["prices"].select("appid", "original_price")
    # 免费游戏都进 free 档；付费游戏要有原价。
    scope = games.join(prices, "appid").where(F.col("is_free") | F.col("original_price").isNotNull())
    rows = {r["tier"]: r for r in scope.groupBy(tier_column().alias("tier"))
            .agg(F.count("*").alias("n"), quantiles("review_count").alias("box")).collect()}
    tiers = [{"key": key, "label": label, "n": rows[key]["n"] if key in rows else 0,
              "box": box(rows[key]["box"]) if key in rows else None} for key, label, _ in TIERS]
    note, day = snapshot_note(tables)
    return {
        "main": {"n": sum(t["n"] for t in tiers), "tiers": tiers, "note": note},
        "side": None,
        "conclusion": conclusion(tiers, day),
    }


def conclusion(tiers, day):
    """模板见 contracts/api.md 5.6。"""
    paid = [t for t in tiers[1:] if t["box"] is not None]
    tail = f"价格为 {day} 的单次快照，只代表这个时点。"
    if not paid:
        return "没有有价付费游戏，无法比较价格档。" + tail
    high = max(paid, key=lambda t: t["box"]["median"])  # 同值取靠前的档
    low = min(paid, key=lambda t: t["box"]["median"])
    text = f"有价付费游戏里，原价 {high['label']}的游戏单款评测数中位数最高，为 {amount(high['box']['median'])}"
    if len(paid) > 1:
        text += f"，{low['label']}最低，为 {amount(low['box']['median'])}，定价可以参考 {high['label']}这一档"
    return text + "；" + tail
