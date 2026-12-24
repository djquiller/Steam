"""② 市场集中度、③ 赛道机会、④ 功能投入、⑤ 定价区间、⑥ 折扣节奏、⑦ 发售档期，经 HTTP 读取后断言核心数值。

期望值按规格和接口约定第 4、5 节，从两页录制目录独立算出：1,780 款游戏，免费 396 款，付费 1,384 款，
其中有原价的 1,377 款、正在打折的 181 款；价格快照日期是目录采集时刻的北京时间日期 2026-12-16。
分位数按线性插值。
"""

import pytest

from backend.tests.analysis.client import fetch

SNAPSHOT = "价格为 2026-12-16 单次快照，当时 13.1% 的有价付费游戏在打折，只代表这个时点。"


def test_concentration_from_recordings(api):
    data = fetch(api, "concentration")["data"]
    main, side = data["main"], data["side"]
    # 按评测数降序、appid 升序，前 ⌈1780 × 0.01⌉ = 18 款共 1,047,480 条，前 178 款共 1,801,138 条。
    assert (main["n"], main["total_reviews"]) == (1780, 1995615)
    assert [(m["top"], m["games"]) for m in main["marks"]] == [(0.01, 18), (0.1, 178)]
    assert [m["share"] for m in main["marks"]] == pytest.approx([1047480 / 1995615, 1801138 / 1995615])
    assert main["points"][10]["share"] == main["marks"][0]["share"]
    assert main["points"][500]["share"] == pytest.approx(0.9915604963883314)  # 前 890 款

    # 3 款游戏没有发行商；评测数相同时按名称的码位升序。
    assert side["n"] == 1777
    assert [(p["name"], p["reviews"], p["games"]) for p in side["publishers"][:5]] == [
        ("TVGS", 296792, 1), ("Playstack", 164048, 1), ("Hooded Horse", 140711, 6),
        ("CRITICAL REFLEX", 114179, 1), ("SEGA", 57297, 2)]
    assert len(side["publishers"]) == 15
    assert side["publishers"][-1] == {"name": "Gamersky Games", "reviews": 23817, "games": 17}
    assert data["conclusion"] == (
        "评测数前 1% 的 18 款游戏拿走了 52.5% 的评测，前 10% 拿走了 90.3%，流量高度集中在头部，"
        "新品要靠差异化和推广争取曝光；评测总数最多的发行商是TVGS，1 款游戏共 296,792 条评测。")


def test_opportunity_without_large_tags(api):
    # 录制目录里游戏最多的主要标签是策略，只有 401 款，没有标签达到 500 款；达到门槛的情况见 test_thresholds。
    data = fetch(api, "opportunity")["data"]
    assert data["main"] == {"n": 0, "tags": [], "split": None, "note": None}
    assert data["side"] is None
    assert data["conclusion"] == "没有游戏数不少于 500 的主要标签，无法划分象限。"


# 付费游戏里有、没有该功能的游戏数和评测数中位数。录制目录没有 Steam Deck 字段，该项全为 null；
# 平台对象只列出支持的平台，缺 mac 或 steamos_linux 就是不支持。
FEATURES = {
    "trading_cards": (111, 1273, 979.0, 35.0), "cloud": (744, 640, 111.0, 21.0),
    "controller": (369, 1015, 88.0, 34.0), "supports_zh": (793, 591, 71.0, 29.0),
    "multiplayer": (232, 1152, 87.0, 38.0), "achievements": (1024, 360, 52.0, 29.0),
    "early_access": (137, 1247, 67.0, 41.0), "remote_play_together": (95, 1289, 53.0, 42.0),
    "mac": (398, 986, 41.5, 44.0), "linux": (277, 1107, 24.0, 49.0), "deck_verified": (0, 0, None, None),
}


def test_features_from_recordings(api):
    data = fetch(api, "features")["data"]
    main, side = data["main"], data["side"]
    assert main["n"] == side["n"] == 1384
    assert main["note"] == "只说明关联，不代表因果。"
    assert [f["key"] for f in main["features"]] == list(FEATURES)
    for feature in main["features"]:
        n_with, n_without, with_, without = FEATURES[feature["key"]]
        assert (feature["n_with"], feature["n_without"], feature["median_with"], feature["median_without"]) == (
            n_with, n_without, with_, without)
        assert feature["ratio"] == (pytest.approx(with_ / without) if with_ is not None else None)
    for feature in side["features"]:
        n_with, n_without, *_ = FEATURES[feature["key"]]
        assert (feature["n_with"], feature["n_known"]) == (n_with, n_with + n_without)
        assert feature["adoption"] == (pytest.approx(n_with / (n_with + n_without)) if n_with + n_without else None)
    assert data["conclusion"] == ("付费游戏里，有Steam 集换式卡牌的游戏评测数中位数是没有的 28.0 倍，关联最强，"
                                  "采用率为 8.0%；Linux只有 0.5 倍。只说明关联，不代表因果。")


# 价格档：游戏数和评测数的 5%、25%、50%、75%、95% 分位数。
TIERS = {
    "free": (396, [11.0, 17.0, 32.5, 89.0, 816.75]), "0-10": (56, [11.0, 13.5, 24.0, 40.75, 199.5]),
    "10-30": (487, [11.0, 15.0, 27.0, 84.0, 1120.6]), "30-50": (369, [11.0, 19.0, 45.0, 184.0, 1891.6]),
    "50-100": (331, [13.0, 38.5, 177.0, 984.5, 8835.0]), "100-200": (72, [10.55, 27.0, 284.0, 3367.5, 17666.5]),
    "200+": (62, [10.0, 11.0, 12.0, 12.0, 1890.8]),
}
BOX = ("low", "q1", "median", "q3", "high")


def test_pricing_from_recordings(api):
    data = fetch(api, "pricing")["data"]
    main = data["main"]
    assert main["n"] == 396 + 1377
    assert [t["key"] for t in main["tiers"]] == list(TIERS)
    for tier in main["tiers"]:
        n, values = TIERS[tier["key"]]
        assert tier["n"] == n
        assert [tier["box"][k] for k in BOX] == pytest.approx(values)
    assert main["note"] == SNAPSHOT
    assert data["side"] is None
    assert data["conclusion"] == (
        "有价付费游戏里，原价 100–200 元的游戏单款评测数中位数最高，为 284，200 元及以上最低，为 12，"
        "定价可以参考 100–200 元这一档；价格为 2026-12-16 的单次快照，只代表这个时点。")


# 发售年数档：有价付费游戏数、正在打折的游戏数和折扣的五个分位数。发售年数相对快照日期 2026-12-16。
BINS = {
    "0": (0, 0, None), "1": (622, 80, [0.219, 0.3725, 0.5, 0.7, 0.93]),
    "2": (654, 86, [0.2225, 0.4, 0.595, 0.7875, 0.95]), "3-4": (73, 14, [0.2975, 0.4625, 0.5, 0.6375, 0.785]),
    "5-7": (22, 1, [0.67] * 5), "8-10": (5, 0, None), "11+": (1, 0, None),
}


def test_discounts_from_recordings(api):
    data = fetch(api, "discounts")["data"]
    main, side = data["main"], data["side"]
    assert (main["n"], side["n"]) == (181, 1377)
    for row, side_row in zip(main["bins"], side["bins"]):
        paid, on_sale, values = BINS[row["key"]]
        assert row["n"] == on_sale
        assert (None if row["box"] is None else [row["box"][k] for k in BOX]) == (
            None if values is None else pytest.approx(values))
        assert (side_row["key"], side_row["paid"], side_row["on_sale"]) == (row["key"], paid, on_sale)
        assert side_row["share"] == (pytest.approx(on_sale / paid) if paid else None)
    assert main["note"] == side["note"] == SNAPSHOT
    assert data["conclusion"] == (
        "有价付费游戏里，发售 3–4 年的打折比例最高，为 19.2%，正在打折的折扣中位数为降价 50.0%；"
        "发售 8–10 年的最低，为 0.0%，促销力度可以按发售年数安排。价格为 2026-12-16 的单次快照，只代表这个时点。")


# 2019–2025 年发售的 1,774 款游戏，按月份（行）和 ISO 星期（列，周一到周日）的游戏数。
CELLS = [
    [20, 14, 21, 28, 28, 9, 9], [21, 13, 27, 36, 31, 9, 10], [34, 24, 26, 54, 53, 4, 6],
    [31, 38, 32, 34, 25, 7, 6], [24, 21, 41, 51, 22, 2, 6], [26, 26, 34, 38, 25, 6, 13],
    [35, 30, 32, 49, 32, 7, 7], [19, 25, 24, 37, 47, 9, 10], [33, 26, 33, 26, 29, 5, 9],
    [10, 13, 20, 30, 16, 1, 8], [18, 12, 12, 16, 23, 4, 5], [15, 13, 11, 14, 16, 4, 4],
]
WEEKDAYS = [(286, 39.5), (255, 34.0), (313, 48.0), (413, 50.0), (347, 34.0), (67, 22.0), (93, 33.0)]


def test_timing_from_recordings(api):
    data = fetch(api, "timing")["data"]
    main, side = data["main"], data["side"]
    assert main["n"] == side["n"] == 1774
    assert [c["games"] for c in main["cells"]] == [games for row in CELLS for games in row]
    assert [(d["label"], d["games"], d["median_reviews"]) for d in side["weekdays"]] == [
        (label, games, median) for label, (games, median) in zip("周一 周二 周三 周四 周五 周六 周日".split(), WEEKDAYS)]
    assert data["conclusion"] == (
        "2019–2025 年发售的游戏里，周四发售最多，占 23.3%，3 月是发售最多的月份；"
        "周四发售的游戏单款评测数中位数最高，为 50，周六最低，为 22，选发售日可以优先考虑周四。")
