"""① 供给趋势，口径见 contracts/api.md 5.2。"""

from collections import Counter, defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

from ..common.clock import STEAM_ZONE
from .common import change

YEARS = list(range(2010, 2027))
TOP = 8
BASE, LATEST = 2023, 2025
NOTE = "目录只含现在仍在售的游戏，早年的新游戏数偏少；{year} 年的数据截至 {day}。"


def cutoff(games):
    """目录采集时刻的太平洋时间日期。已发售游戏的发售日期都不晚于它。"""
    latest = games.agg(F.max("requested_at")).first()[0]
    return datetime.fromisoformat(latest).astimezone(ZoneInfo(STEAM_ZONE)).date()


def compute(tables):
    games = tables["games"]
    year = F.year("release_date")
    primary = F.get("tags", 0)  # 标签已按权重降序、tagid 升序排好，没有标签时为 null
    rows = (games.where(year.between(YEARS[0], YEARS[-1]))
            .groupBy(primary["tagid"].alias("tagid"), primary["name"].alias("name"), year.alias("year"))
            .count().collect())

    names, totals, counts = {}, Counter(), defaultdict(Counter)
    for tagid, name, year_, count in rows:
        counts[tagid][year_] += count
        if tagid is not None:
            names[tagid] = name
            totals[tagid] += count
    top = sorted(totals, key=lambda tagid: (-totals[tagid], tagid))[:TOP]
    other = Counter()
    for tagid, by_year in counts.items():
        if tagid not in top:
            other.update(by_year)

    layers = [{"tag": {"tagid": t, "name": names[t]}, "label": names[t], "counts": [counts[t][y] for y in YEARS]}
              for t in top]
    layers.append({"tag": None, "label": "其他", "counts": [other[y] for y in YEARS]})

    bars = []
    for t in top:
        base, latest = counts[t][BASE], counts[t][LATEST]
        bars.append({"tag": {"tagid": t, "name": names[t]}, "games_2023": base, "games_2025": latest,
                     "growth": latest / base - 1 if base else None})
    bars.sort(key=lambda b: ((1, 0) if b["growth"] is None else (0, -b["growth"]), b["tag"]["tagid"]))

    day = cutoff(games)
    return {
        "main": {"n": sum(sum(layer["counts"]) for layer in layers), "years": YEARS, "layers": layers,
                 "note": NOTE.format(year=day.year, day=day.strftime("%m-%d"))},
        "side": {"n": sum(b["games_2023"] + b["games_2025"] for b in bars), "bars": bars, "note": None},
        "conclusion": conclusion(bars),
    }


def conclusion(bars):
    """模板见 contracts/api.md 5.2。"""
    ranked = [b for b in bars if b["growth"] is not None]
    if not ranked:
        return "这些主要标签 2023 年都没有新游戏，无法比较增长。"
    fast = ranked[0]
    head = f"{LATEST} 年比 {BASE} 年，{fast['tag']['name']}的新游戏数{change(fast['growth'])}"
    if len(ranked) == 1:
        return head + "。"
    slow = ranked[-1]
    return (f"{head}，在这 {len(bars)} 个主要标签里增长最快，赛道正在升温，立项要预期更多同类竞品；"
            f"{slow['tag']['name']}{change(slow['growth'])}，增长最慢，供给扩张相对温和。")
