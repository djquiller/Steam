"""② 市场集中度，口径见 contracts/api.md 5.3。"""

from pyspark.sql import functions as F

from .common import counted, percent, top_shares

MARKS = (10, 100)  # 前 1% 和前 10%，以千分之一为单位
TOP = 15
NOTE = "多个发行商的游戏，每个发行商各计全额。"


def compute(tables):
    shares = top_shares(tables, range(1001))
    total = tables["reviews"].join(tables["games"].select("appid"), "appid").agg(F.sum("review_count")).first()[0]
    marks = [{"top": top, "games": games, "share": share} for top, games, share in shares if round(top * 1000) in MARKS]

    reviews = tables["games"].select("appid", "publishers").join(
        tables["reviews"].select("appid", "review_count"), "appid")
    with_publisher = reviews.where(F.size("publishers") > 0)
    # 字符串比较按 UTF-8 字节，与 Unicode 码位顺序一致。
    publishers = (with_publisher.select(F.explode("publishers").alias("name"), "review_count")
                  .groupBy("name").agg(F.sum("review_count").alias("reviews"), F.count("*").alias("games"))
                  .orderBy(F.desc("reviews"), "name").limit(TOP).collect())
    rows = [{"name": name, "reviews": value, "games": games} for name, value, games in publishers]
    return {
        "main": {"n": shares[-1][1], "total_reviews": total or 0,
                 "points": [{"top": top, "share": share} for top, _, share in shares],
                 "marks": marks, "note": None},
        "side": {"n": with_publisher.count(), "publishers": rows, "note": NOTE},
        "conclusion": conclusion(marks, rows),
    }


def conclusion(marks, publishers):
    """模板见 contracts/api.md 5.3。"""
    first, tenth = marks
    judge = ("流量高度集中在头部，新品要靠差异化和推广争取曝光" if first["share"] >= 0.5
             else "流量没有集中在少数头部游戏，长尾游戏也能分到关注")
    text = (f"评测数前 1% 的 {counted(first['games'])} 款游戏拿走了 {percent(first['share'])} 的评测，"
            f"前 10% 拿走了 {percent(tenth['share'])}，{judge}")
    if publishers:
        top = publishers[0]
        text += (f"；评测总数最多的发行商是{top['name']}，{counted(top['games'])} 款游戏共 "
                 f"{counted(top['reviews'])} 条评测")
    return text + "。"
