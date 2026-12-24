"""③ 赛道机会和 ⑨ 鉴赏家投放的门槛。录制样本达不到 500 款和 50 款的门槛，这里用构造的小表验证。

构造的表只含这两个 Tab 用到的列；期望值按接口约定 5.4、5.10 手算。
"""

import pytest

from backend.analysis.job import TABS
from contracts.tools.check import check_response

TAGS = "array<struct<tagid:long,weight:long,name:string>>"


def body(data):
    return {"status": "ok", "generated_at": "2026-12-23T00:00:00Z", "data_as_of": "2026-12-22T07:21:26Z",
            "notice": None, "data": data}


def games_table(spark, rows):
    """rows：(appid, 主要标签 (tagid, 名称) 或 None, 评测数, 好评率)。每款游戏另带一个权重更低的标签 99。"""
    games = [(appid, [(tag[0], 100, tag[1]), (99, 50, "次要")] if tag else []) for appid, tag, _, _ in rows]
    reviews = [(appid, count, rate) for appid, _, count, rate in rows]
    return (spark.createDataFrame(games, f"appid long, tags {TAGS}"),
            spark.createDataFrame(reviews, "appid long, review_count long, positive_rate double"))


def test_opportunity_quadrants(spark):
    rows, appid = [], 0
    # 甲 600 款，评测数 0–599，中位数 299.5；评测数为 0 的那款没有好评率，其余好评率 0.8。
    for i in range(600):
        rows.append((appid := appid + 1, (1, "甲"), i, 0.8 if i else None))
    rows += [(appid := appid + 1, (2, "乙"), 1000, 0.9) for _ in range(500)]   # 中位数 1000
    rows += [(appid := appid + 1, (3, "丙"), 5, 0.7) for _ in range(800)]      # 中位数 5
    rows += [(appid := appid + 1, (4, "丁"), 50, 0.6) for _ in range(499)]     # 不到 500 款
    rows += [(appid := appid + 1, None, 70, 0.5) for _ in range(900)]          # 没有主要标签
    games, reviews = games_table(spark, rows)
    data = TABS["opportunity"]({"games": games, "reviews": reviews})
    assert check_response("opportunity", body(data)) == []
    assert data["main"]["n"] == 1900
    assert [(t["tag"]["name"], t["games"], t["median_reviews"], t["median_positive_rate"])
            for t in data["main"]["tags"]] == [("丙", 800, 5.0, 0.7), ("甲", 600, 299.5, pytest.approx(0.8)),
                                               ("乙", 500, 1000.0, pytest.approx(0.9))]
    # 分界线：游戏数 800、600、500 的中位数，单款评测数中位数 5、299.5、1000 的中位数。
    assert data["main"]["split"] == {"games": 600, "median_reviews": 299.5}
    assert data["conclusion"] == (
        "在 3 个游戏数不少于 500 的主要标签里，乙的游戏数少于分界线、单款评测数中位数高于分界线，"
        "处在供给少、需求高的象限，立项可以优先考虑；丙有 800 款游戏，单款评测数中位数只有 5，竞争最拥挤。")


def test_curator_heatmap(spark):
    # 100 款游戏，第 i 款的 appid 为 10(i+1)、评测数为 i：前 60 款主要标签甲，接着 30 款乙，最后 10 款没有标签。
    rows = [(10 * (i + 1), (1, "甲") if i < 60 else (2, "乙") if i < 90 else None, i, 0.9) for i in range(100)]
    games, reviews = games_table(spark, rows)
    appid = lambda i: 10 * (i + 1)
    picks = {  # 鉴赏家：名称、关注数、推荐的游戏序号
        101: ("鉴赏家一", 500, range(0, 60)),
        102: ("鉴赏家二", 900, range(30, 90)),
        103: ("鉴赏家三", 900, range(40, 100)),
        104: ("鉴赏家四", 10000, range(0, 49)),  # 只推荐 49 款，不入选，但计入标签的推荐数
    }
    records = [(cid, appid(i), "recommended", name, followers)
               for cid, (name, followers, games_) in picks.items() for i in games_]
    records += [(101, appid(70), "informational", "鉴赏家一", 500), (102, 99999, "recommended", "鉴赏家二", 900)]
    curator_reviews = spark.createDataFrame(
        records, "curator_id long, appid long, attitude string, name string, followers long")
    data = TABS["curators"]({"games": games, "reviews": reviews, "curator_reviews": curator_reviews})
    assert check_response("curators", body(data)) == []
    main, side = data["main"], data["side"]
    # 关注数相同的 102 和 103 按 curator_id 升序。
    assert [(c["curator_id"], c["name"], c["followers"], c["recommended"]) for c in main["curators"]] == [
        (102, "鉴赏家二", 900, 60), (103, "鉴赏家三", 900, 60), (101, "鉴赏家一", 500, 60)]
    assert main["n"] == 180
    # 甲：60 + 30 + 20 + 49 = 159，乙：30 + 30 = 60。
    assert [(t["tag"]["tagid"], t["recommendations"]) for t in main["tags"]] == [(1, 159), (2, 60)]
    assert [(c["curator_id"], c["tagid"], c["share"]) for c in main["cells"]] == [
        (102, 1, 0.5), (102, 2, 0.5), (103, 1, pytest.approx(20 / 60)), (103, 2, 0.5), (101, 1, 1.0), (101, 2, 0.0)]
    # 被推荐次数：0–29 号 2 次，30–39 号 3 次，40–48 号 4 次，49–59 号 3 次，60–89 号 2 次，90–99 号 1 次。
    assert side["n"] == 100
    assert [(b["key"], b["games"], b["median_reviews"]) for b in side["bins"]] == [
        ("0", 0, None), ("1", 10, 94.5), ("2-3", 81, 49.0), ("4-10", 9, 44.0), ("11-30", 0, None), ("31+", 0, None)]
    assert data["conclusion"] == (
        "关注数前 3 的活跃鉴赏家里，鉴赏家一推荐的游戏中甲占 100.0%，偏好最集中，推广甲游戏可以优先联系；"
        "被推荐 1 次的游戏单款评测数中位数为 94.5，被推荐 4–10 次的为 44。只说明关联，不代表因果。")
