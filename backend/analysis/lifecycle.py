"""⑧ 运营周期，口径见 contracts/api.md 5.9。"""

from pyspark.sql import functions as F

from .common import change, median, percent

MONTHS = 36
OFFSETS = range(-3, 7)
YEAR = 12  # 结论引用发售后第 12 个月
LINES = [("free", "免费", True), ("paid", "付费", False)]
MAIN_NOTE = "只含追踪池里月度在线从发售月开始的游戏；缺失月份不计入，不插值。"
SIDE_NOTE = "第 −1 个月记为 1；同一游戏同月多次大版本更新算一次。"


def month_number(text):
    """yyyy-MM 换成连续的月序号，相减就是月份偏移。"""
    return F.substring(text, 1, 4).cast("int") * 12 + F.substring(text, 6, 2).cast("int")


def compute(tables):
    pool = tables["pool"].join(tables["games"].select("appid", "is_free", "release_date"), "appid")
    players = (tables["monthly_players"].join(pool.select("appid"), "appid")
               .select("appid", month_number("month").alias("m"), "avg_players"))
    main = curve(pool, players)
    side = rebound(tables, pool, players)
    return {"main": main, "side": side, "conclusion": conclusion(main, side)}


def curve(pool, players):
    released = pool.where(F.col("release_date").isNotNull()).select(
        "appid", "is_free", (F.year("release_date") * 12 + F.month("release_date")).alias("release"))
    stats = players.groupBy("appid").agg(F.min("m").alias("first"), F.max("avg_players").alias("peak"))
    chosen = (released.join(stats, "appid")
              .where((F.col("first") == F.col("release")) & (F.col("peak") > 0)).cache())
    sizes = {r["is_free"]: r["count"] for r in chosen.groupBy("is_free").count().collect()}
    rows = (players.join(chosen, "appid")
            .select("is_free", (F.col("m") - F.col("release")).alias("month"),
                    (F.col("avg_players") / F.col("peak")).alias("share"))
            .where(F.col("month").between(0, MONTHS))
            .groupBy("is_free", "month").agg(F.count("*").alias("n"), median("share").alias("median")).collect())
    chosen.unpersist()
    points = {(r["is_free"], r["month"]): r for r in rows}
    lines = []
    for key, label, free in LINES:
        line = []
        for month in range(MONTHS + 1):
            row = points.get((free, month))
            line.append({"month": month, "median": row["median"] if row else None, "n": row["n"] if row else 0})
        lines.append({"key": key, "label": label, "n": sizes.get(free, 0), "points": line})
    return {"n": sum(sizes.values()), "lines": lines, "note": MAIN_NOTE}


def rebound(tables, pool, players):
    """大版本更新所在月按 published_at 的 UTC 年月；第 −1 个月没有月度在线或为 0 的更新不计。"""
    updates = (tables["events"].where(F.col("update_type") == "major").join(pool.select("appid"), "appid")
               .select("appid", month_number(F.date_format("published_at", "yyyy-MM")).alias("u")).distinct())
    # 两边都来自追踪池，列改名后按名字连接，避免同源列在连接条件里分不清。
    online = players.select(F.col("appid").alias("pid"), "m", "avg_players")
    same = F.col("appid") == F.col("pid")
    base = (updates.join(online, same & (F.col("m") == F.col("u") - 1))
            .where(F.col("avg_players") > 0)
            .select("appid", "u", F.col("avg_players").alias("base")).cache())
    n, games = base.agg(F.count("*"), F.countDistinct("appid")).first()
    rows = (base.join(online, same & F.col("m").between(F.col("u") + OFFSETS[0], F.col("u") + OFFSETS[-1]))
            .select((F.col("m") - F.col("u")).alias("offset"), (F.col("avg_players") / F.col("base")).alias("ratio"))
            .groupBy("offset").agg(F.count("*").alias("n"), median("ratio").alias("median")).collect())
    base.unpersist()
    found = {r["offset"]: r for r in rows}
    points = [{"offset": o, "median": found[o]["median"] if o in found else None, "n": found[o]["n"] if o in found else 0}
              for o in OFFSETS]
    return {"n": n, "games": games, "points": points, "note": SIDE_NOTE}


def conclusion(main, side):
    """模板见 contracts/api.md 5.9。"""
    parts = []
    for line in main["lines"][::-1]:  # 先付费、后免费
        point = line["points"][YEAR]
        if point["median"] is not None:
            parts.append(f"{line['label']}游戏为 {percent(point['median'])}")
    if parts:
        text = (f"追踪池里月度在线从发售月开始的游戏，发售后第 {YEAR} 个月的月均在线中位数只剩历史最高的一部分，"
                + "，".join(parts))
    else:
        text = f"追踪池里没有发售后第 {YEAR} 个月仍有月度在线的游戏"
    month = next(p for p in side["points"] if p["offset"] == 0)
    if month["median"] is None:
        return text + "；没有可比较的大版本更新。"
    judge = ("更新能拉回一部分玩家，值得规划持续的大版本更新" if month["median"] > 1
             else "更新对在线人数的拉动有限")
    return text + f"；大版本更新当月的月均在线中位数比前一个月{change(month['median'] - 1)}，{judge}。"
