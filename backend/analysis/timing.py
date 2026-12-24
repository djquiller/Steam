"""⑦ 发售档期，口径见 contracts/api.md 5.8。"""

from pyspark.sql import functions as F

from .common import amount, median, percent, with_reviews

FIRST, LAST = 2019, 2025
WEEKDAYS = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]


def compute(tables):
    scope = (with_reviews(tables, "release_date")
             .where(F.year("release_date").between(FIRST, LAST))
             .select("review_count", F.month("release_date").alias("month"),
                     (F.expr("weekday(release_date)") + 1).alias("weekday")))  # ISO：1 是周一
    cells = {(r["month"], r["weekday"]): r["count"] for r in scope.groupBy("month", "weekday").count().collect()}
    days = {r["weekday"]: r for r in scope.groupBy("weekday")
            .agg(F.count("*").alias("games"), median("review_count").alias("median_reviews")).collect()}
    weekdays = [{"weekday": d, "label": WEEKDAYS[d - 1], "games": days[d]["games"] if d in days else 0,
                 "median_reviews": days[d]["median_reviews"] if d in days else None} for d in range(1, 8)]
    n = sum(cells.values())
    return {
        "main": {"n": n, "cells": [{"month": m, "weekday": d, "games": cells.get((m, d), 0)}
                                   for m in range(1, 13) for d in range(1, 8)], "note": None},
        "side": {"n": n, "weekdays": weekdays, "note": None},
        "conclusion": conclusion(cells, weekdays, n),
    }


def conclusion(cells, weekdays, n):
    """模板见 contracts/api.md 5.8。"""
    if not n:
        return f"{FIRST}–{LAST} 年没有发售的游戏，无法比较档期。"
    busiest = max(weekdays, key=lambda d: d["games"])  # 同值取靠前的一天
    months = [sum(cells.get((m, d), 0) for d in range(1, 8)) for m in range(1, 13)]
    month = months.index(max(months)) + 1
    rated = [d for d in weekdays if d["median_reviews"] is not None]
    best = max(rated, key=lambda d: d["median_reviews"])
    worst = min(rated, key=lambda d: d["median_reviews"])
    text = (f"{FIRST}–{LAST} 年发售的游戏里，{busiest['label']}发售最多，占 {percent(busiest['games'] / n)}，"
            f"{month} 月是发售最多的月份")
    if best is worst:
        return text + "。"
    return (text + f"；{best['label']}发售的游戏单款评测数中位数最高，为 {amount(best['median_reviews'])}，"
            f"{worst['label']}最低，为 {amount(worst['median_reviews'])}，选发售日可以优先考虑{best['label']}。")
