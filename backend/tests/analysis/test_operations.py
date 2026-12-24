"""⑧ 运营周期和 ⑨ 鉴赏家投放，经 HTTP 读取后断言核心数值。

期望值按规格和接口约定 5.9、5.10，从录制目录和回放夹具独立算出。录制目录只有 1,780 款游戏，追踪池上限 2,000，
所以全部游戏都在追踪池里。月度在线取 steamcharts 月表，不含「Last 30 Days」；大版本更新是 event_type 14 的公告，
月份按发布时间（announcement_body.posttime，没有时取 rtime32_start_time）的 UTC 年月。鉴赏家的推荐页里同一游戏
出现多次时取日期最新的一条，同日时推荐优先。
"""

import pytest

from backend.tests.analysis.client import fetch


def test_lifecycle_from_recordings(api):
    data = fetch(api, "lifecycle")["data"]
    main, side = data["main"], data["side"]
    # 167 款有月表的游戏里，114 款的最早一个月就是发售月：免费 6 款，付费 108 款。
    assert main["n"] == 114
    free, paid = main["lines"]
    assert (free["key"], free["label"], free["n"], paid["key"], paid["label"], paid["n"]) == (
        "free", "免费", 6, "paid", "付费", 108)
    assert [(p["n"], p["median"]) for p in paid["points"][:1]] == [(108, pytest.approx(0.7287567150834123))]
    assert (paid["points"][12]["n"], paid["points"][12]["median"]) == (105, pytest.approx(0.08136869679109364))
    assert (paid["points"][36]["n"], paid["points"][36]["median"]) == (65, pytest.approx(0.07857190660632274))
    assert (free["points"][12]["n"], free["points"][12]["median"]) == (6, pytest.approx(0.42919628918006736))
    assert (free["points"][21]["n"], free["points"][21]["median"]) == (4, pytest.approx(0.34433752711895455))
    assert main["note"] == "只含追踪池里月度在线从发售月开始的游戏；缺失月份不计入，不插值。"

    # 468 个「游戏 × 月份」有大版本更新，其中 398 个第 −1 个月有大于 0 的月均在线，涉及 139 款游戏。
    assert (side["n"], side["games"]) == (398, 139)
    expected = [(352, 1.0361231578282848), (372, 1.0322470578620462), (398, 1.0), (388, 0.9749363739306895),
                (384, 0.966134726521801), (378, 0.9584030370663941), (371, 0.9532472613458529),
                (358, 0.9335365163044038), (354, 0.9286464688911696), (348, 0.9127580431254183)]
    assert [(p["offset"], p["n"]) for p in side["points"]] == [(o, n) for o, (n, _) in zip(range(-3, 7), expected)]
    assert [p["median"] for p in side["points"]] == pytest.approx([m for _, m in expected])
    assert side["note"] == "第 −1 个月记为 1；同一游戏同月多次大版本更新算一次。"
    assert data["conclusion"] == (
        "追踪池里月度在线从发售月开始的游戏，发售后第 12 个月的月均在线中位数只剩历史最高的一部分，"
        "付费游戏为 8.1%，免费游戏为 42.9%；大版本更新当月的月均在线中位数比前一个月减少 2.5%，"
        "更新对在线人数的拉动有限。")


def test_curators_from_recordings(api):
    data = fetch(api, "curators")["data"]
    main, side = data["main"], data["side"]
    # 80 个鉴赏家推荐 games 表里的游戏最多 47 款，都不到 50 款，所以没有入选的鉴赏家，也没有格子；
    # 达到门槛的情况见 test_thresholds。标签列按全部鉴赏家的推荐数。
    assert (main["n"], main["curators"], main["cells"]) == (0, [], [])
    assert [(t["tag"]["tagid"], t["tag"]["name"], t["recommendations"]) for t in main["tags"]] == [
        (9, "策略", 247), (597, "休闲", 107), (1091588, "牌组构建式类 Rogue", 91), (599, "模拟", 74),
        (19, "动作", 48), (122, "角色扮演", 40), (560542, "增量", 38), (1645, "塔防", 36),
        (14139, "回合制战术", 35), (1664, "解谜", 32)]

    assert side["n"] == 1780
    assert [(b["key"], b["games"], b["median_reviews"]) for b in side["bins"]] == [
        ("0", 1154, 22.0), ("1", 304, 126.5), ("2-3", 253, 248.0), ("4-10", 69, 338.0),
        ("11-30", 0, None), ("31+", 0, None)]
    assert side["note"] == "只说明关联，不代表因果。"
    assert data["conclusion"] == ("被推荐 0 次的游戏单款评测数中位数为 22，被推荐 4–10 次的为 338。"
                                  "只说明关联，不代表因果。")
