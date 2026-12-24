"""页头指标卡，口径见 contracts/api.md 5.1。"""

from pyspark.sql import functions as F

from .common import counted, median, priced_paid, ratio, snapshot_date, top_shares

KPIS = {  # key：label、format、unit，顺序同 api.md 5.1
    "games": ("游戏总数", "integer", "款"),
    "free_share": ("免费游戏占比", "ratio", None),
    "paid_on_sale_share": ("付费游戏打折比例", "ratio", None),
    "paid_median_price": ("付费游戏原价中位数", "cny", "元"),
    "top1_review_share": ("前 1% 游戏评测占比", "ratio", None),
}


def compute(tables):
    games, free = tables["games"].agg(F.count("*"), F.count_if(F.col("is_free"))).first()
    paid, on_sale, price = priced_paid(tables).agg(
        F.count("*"), F.count_if(F.col("discount") > 0), median("original_price")).first()
    (_, top, share), = top_shares(tables, [10])
    snapshot = f"价格快照 {snapshot_date(tables)}，有价付费游戏 {counted(paid)} 款"
    values = {
        "games": (games, None),
        "free_share": (ratio(free, games), None),
        "paid_on_sale_share": (ratio(on_sale, paid), snapshot),
        "paid_median_price": (price, snapshot),
        "top1_review_share": (share, f"前 {counted(top)} 款游戏"),
    }
    return {"kpis": [
        {"key": key, "label": label, "value": values[key][0], "format": format_, "unit": unit,
         "detail": values[key][1]}
        for key, (label, format_, unit) in KPIS.items()
    ]}
