"""各 Tab 共用的取数和统计。口径见 contracts/api.md 第 4 节。"""

from pyspark.sql import functions as F


def counted(value):
    """给用户看的整数带千位分隔符。"""
    return f"{value:,}"


def change(value):
    """相对变化写成「增长 x%」或「减少 x%」，保留 1 位小数。"""
    return f"增长 {value:.1%}" if value >= 0 else f"减少 {-value:.1%}"


def ratio(part, whole):
    return part / whole if whole else None


def amount(value):
    """文字里的中位数等非负数：整数带千位分隔符，否则保留 1 位小数。"""
    return f"{value:,.0f}" if float(value).is_integer() else f"{value:,.1f}"


def percent(value):
    return f"{value:.1%}"


def median(column):
    """精确中位数，线性插值，与运行约定第 3 节一致。"""
    return F.expr(f"percentile(CAST({column} AS DOUBLE), 0.5)")


def middle(values):
    """驱动端的精确中位数，偶数个时取中间两个的平均；没有值时为 None。"""
    values = sorted(values)
    half = len(values) // 2
    if not values:
        return None
    return values[half] if len(values) % 2 else (values[half - 1] + values[half]) / 2


BOX = (0.05, 0.25, 0.5, 0.75, 0.95)  # 箱线的五个分位数，见 api.md 3.5


def quantiles(column):
    """箱线用的五个精确分位数，返回数组列。"""
    return F.expr(f"percentile(CAST({column} AS DOUBLE), array({', '.join(map(str, BOX))}))")


def box(values):
    """五个分位数组成箱线对象；组里没有游戏时为 null。"""
    return dict(zip(("low", "q1", "median", "q3", "high"), values)) if values else None


def primary_tag():
    """主要标签：清洗表的标签已按权重降序、tagid 升序排好，取第 1 个；没有标签时为 null。"""
    return F.get("tags", 0)


def tag(tagid, name):
    return {"tagid": tagid, "name": name}


def with_reviews(tables, *columns):
    """games 表接上评测数和好评率。"""
    return tables["games"].select("appid", *columns).join(
        tables["reviews"].select("appid", "review_count", "positive_rate"), "appid")


def priced_paid(tables):
    """有价付费游戏：is_free 为 false 且原价不为 null，带上价格快照的字段。"""
    prices = tables["prices"].select("appid", "original_price", "discount", F.col("date").alias("price_date"))
    return (tables["games"].where(F.col("is_free") == F.lit(False))
            .join(prices, "appid").where(F.col("original_price").isNotNull()))


def snapshot_date(tables):
    """价格快照日期，即 prices 表的 date。本批只有一天。"""
    dates = [row[0] for row in tables["prices"].select("date").distinct().collect()]
    if len(dates) != 1:
        raise RuntimeError(f"价格快照应只有一天，实际有 {len(dates)} 天。")
    return dates[0].isoformat()


def top_shares(tables, thousandths):
    """评测数前 p% 的游戏的评测数之和占全部评测的比例，p 以千分之一为单位给出。

    游戏按评测数降序、appid 升序排列，前 p% 取前 ⌈N × p⌉ 款。返回 [(p, 款数, 占比)]。
    同评测数的游戏谁先谁后不影响和，所以只需各评测数的游戏数：由 Spark 分组计数，
    驱动端按评测数降序累加，不必把全部游戏挪到一个分区里排名。
    """
    reviews = tables["games"].select("appid").join(tables["reviews"].select("appid", "review_count"), "appid")
    groups = sorted(reviews.groupBy("review_count").count().collect(), reverse=True)
    n = sum(games for _, games in groups)
    total = sum(value * games for value, games in groups)
    # 整数运算取上整，避免 N × 0.1 之类的浮点误差多取一款。
    ks = {i: -(-n * i // 1000) for i in thousandths}
    sums, taken, running = {}, 0, 0
    pending = sorted(set(ks.values()))
    for value, games in groups:
        while pending and pending[0] <= taken + games:
            k = pending.pop(0)
            sums[k] = running + value * (k - taken)
        taken, running = taken + games, running + value * games
    for k in pending:  # 只有 k 为 0 或没有游戏时剩下
        sums[k] = running
    return [(i / 1000, ks[i], sums[ks[i]] / total if total else 0.0) for i in thousandths]
