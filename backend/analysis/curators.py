"""⑨ 鉴赏家投放，口径见 contracts/api.md 5.10。"""

from pyspark.sql import functions as F

from .common import amount, median, percent, primary_tag, tag, with_reviews

MIN_RECOMMENDED = 50
TOP_CURATORS, TOP_TAGS = 15, 10
# 被推荐次数档：key、label、次数下限（含），顺序同 api.md 第 4 节。
BINS = [("0", "0 次", 0), ("1", "1 次", 1), ("2-3", "2–3 次", 2), ("4-10", "4–10 次", 4),
        ("11-30", "11–30 次", 11), ("31+", "31 次及以上", 31)]
NOTE = "只说明关联，不代表因果。"


def recommended(tables):
    """games 表里游戏的推荐记录，带上游戏的主要标签。同一鉴赏家对同一游戏只有一条。"""
    games = tables["games"].select("appid", primary_tag().alias("primary"))
    return (tables["curator_reviews"].where(F.col("attitude") == "recommended")
            .select("curator_id", "appid", "name", "followers").join(games, "appid"))


def compute(tables):
    records = recommended(tables).cache()
    leaders = (records.groupBy("curator_id")
               .agg(F.count("*").alias("recommended"), F.max("name").alias("name"),
                    F.max("followers").alias("followers"))
               .where(F.col("recommended") >= MIN_RECOMMENDED)
               .orderBy(F.desc("followers"), "curator_id").limit(TOP_CURATORS).collect())
    curators = [{"curator_id": r["curator_id"], "name": r["name"], "followers": r["followers"],
                 "recommended": r["recommended"]} for r in leaders]
    top = (records.where(F.col("primary").isNotNull())
           .groupBy(F.col("primary.tagid").alias("tagid"), F.col("primary.name").alias("name"))
           .count().orderBy(F.desc("count"), "tagid").limit(TOP_TAGS).collect())
    tags = [{"tag": tag(r["tagid"], r["name"]), "recommendations": r["count"]} for r in top]

    ids, tagids = [c["curator_id"] for c in curators], [t["tag"]["tagid"] for t in tags]
    counts = {(r["curator_id"], r["tagid"]): r["count"] for r in
              records.where(F.col("curator_id").isin(ids) & F.col("primary.tagid").isin(tagids))
              .groupBy("curator_id", F.col("primary.tagid").alias("tagid")).count().collect()} if ids and tagids else {}
    cells = [{"curator_id": c["curator_id"], "tagid": t, "share": counts.get((c["curator_id"], t), 0) / c["recommended"]}
             for c in curators for t in tagids]

    per_game = records.groupBy("appid").agg(F.count("*").alias("times"))
    games = with_reviews(tables).join(per_game, "appid", "left").fillna(0, ["times"])
    column = None
    for key, _, low in reversed(BINS[1:]):
        test = F.col("times") >= low
        column = F.when(test, F.lit(key)) if column is None else column.when(test, F.lit(key))
    rows = {r["bin"]: r for r in games.groupBy(column.otherwise(F.lit("0")).alias("bin"))
            .agg(F.count("*").alias("games"), median("review_count").alias("median_reviews")).collect()}
    records.unpersist()
    bins = [{"key": key, "label": label, "games": rows[key]["games"] if key in rows else 0,
             "median_reviews": rows[key]["median_reviews"] if key in rows else None} for key, label, _ in BINS]
    return {
        "main": {"n": sum(c["recommended"] for c in curators), "curators": curators, "tags": tags,
                 "cells": cells, "note": None},
        "side": {"n": sum(b["games"] for b in bins), "bins": bins, "note": NOTE},
        "conclusion": conclusion(curators, tags, cells, bins),
    }


def conclusion(curators, tags, cells, bins):
    """模板见 contracts/api.md 5.10。"""
    parts = []
    if cells:
        best = max(cells, key=lambda c: c["share"])  # 同值取靠前的格子
        names = {c["curator_id"]: c["name"] for c in curators}
        tag_names = {t["tag"]["tagid"]: t["tag"]["name"] for t in tags}
        parts.append(f"关注数前 {len(curators)} 的活跃鉴赏家里，{names[best['curator_id']]}推荐的游戏中"
                     f"{tag_names[best['tagid']]}占 {percent(best['share'])}，偏好最集中，"
                     f"推广{tag_names[best['tagid']]}游戏可以优先联系")
    rated = [b for b in bins if b["median_reviews"] is not None]
    if len(rated) > 1:
        low, high = rated[0], rated[-1]
        parts.append(f"被推荐 {low['label']}的游戏单款评测数中位数为 {amount(low['median_reviews'])}，"
                     f"被推荐 {high['label']}的为 {amount(high['median_reviews'])}")
    if not parts:
        return "没有可比较的鉴赏家推荐。只说明关联，不代表因果。"
    return "；".join(parts) + "。只说明关联，不代表因果。"
