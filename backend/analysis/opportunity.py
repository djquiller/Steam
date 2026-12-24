"""③ 赛道机会，口径见 contracts/api.md 5.4。"""

from pyspark.sql import functions as F

from .common import amount, counted, median, middle, primary_tag, tag, with_reviews

MIN_GAMES = 500
LISTED = 3  # 结论里至多列出的机会标签数


def compute(tables):
    primary = primary_tag()
    rows = (with_reviews(tables, primary.alias("primary"))
            .where(F.col("primary").isNotNull())
            .groupBy(F.col("primary.tagid").alias("tagid"), F.col("primary.name").alias("name"))
            .agg(F.count("*").alias("games"), median("review_count").alias("median_reviews"),
                 median("positive_rate").alias("median_positive_rate"))
            .where(F.col("games") >= MIN_GAMES)
            .orderBy(F.desc("games"), "tagid").collect())
    tags = [{"tag": tag(r["tagid"], r["name"]), "games": r["games"], "median_reviews": r["median_reviews"],
             "median_positive_rate": r["median_positive_rate"]} for r in rows]
    split = ({"games": middle([t["games"] for t in tags]),
              "median_reviews": middle([t["median_reviews"] for t in tags])} if tags else None)
    return {
        "main": {"n": sum(t["games"] for t in tags), "tags": tags, "split": split, "note": None},
        "side": None,
        "conclusion": conclusion(tags, split),
    }


def conclusion(tags, split):
    """模板见 contracts/api.md 5.4。"""
    if not tags:
        return f"没有游戏数不少于 {MIN_GAMES} 的主要标签，无法划分象限。"
    games, reviews = split["games"], split["median_reviews"]
    chances = sorted((t for t in tags if t["games"] < games and t["median_reviews"] > reviews),
                     key=lambda t: (-t["median_reviews"], t["tag"]["tagid"]))
    crowded = [t for t in tags if t["games"] > games and t["median_reviews"] < reviews]
    head = f"在 {len(tags)} 个游戏数不少于 {MIN_GAMES} 的主要标签里，"
    if chances:
        names = "、".join(t["tag"]["name"] for t in chances[:LISTED])
        more = f"等 {len(chances)} 个标签" if len(chances) > LISTED else ""
        text = (f"{head}{names}{more}的游戏数少于分界线、单款评测数中位数高于分界线，"
                f"处在供给少、需求高的象限，立项可以优先考虑")
    else:
        text = f"{head}没有标签同时满足游戏数少于分界线、单款评测数中位数高于分界线"
    if crowded:
        top = crowded[0]
        text += (f"；{top['tag']['name']}有 {counted(top['games'])} 款游戏，单款评测数中位数只有 "
                 f"{amount(top['median_reviews'])}，竞争最拥挤")
    return text + "。"
