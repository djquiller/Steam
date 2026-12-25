"""⑩ 相似推荐的三个接口，经 HTTP 读取后断言核心数值。

期望值按规格「⑩ 相似推荐」和接口约定 5.11–5.13，从录制目录和回放夹具独立算出。全部 1,780 款游戏都在追踪池里；
候选是至少被一个鉴赏家推荐过的 626 款游戏。协同过滤的向量由 ALS 训练，不能独立算出，所以只断言纯内容方法的
召回率和推荐列表，以及重排、「更多类似」标记这些不依赖 ALS 的规则。
"""

import math

import pytest

from backend.tests.analysis.client import failure, fetch

DEFAULT = 3164500  # 追踪池里评测数最高的游戏
# 纯内容方法：标签权重向量的余弦相似度取前 30 名，再按相似度 × 好评率的 Wilson 下界重排。
CONTENT_TOP10 = [(2450700, 0.6228215739), (2810070, 0.5226120237), (2961880, 0.4589535338),
                 (2354330, 0.4751048556), (2939600, 0.3964677789), (758990, 0.3922761719),
                 (2674590, 0.3871976993), (3259470, 0.3689552304), (2659710, 0.4261478596),
                 (2941580, 0.396002782)]
# 默认游戏的「更多类似」里在 games 表的游戏，去重、不含它自己。
MORELIKE = {463530, 784150, 1429850, 1592490, 1733110, 1896180, 2082410, 2084000, 2450700, 2504630, 2606920,
            2631220, 2633500, 2788870, 2789460, 2939600, 2941580, 2956440, 2961880, 3001000, 3023170, 3239840,
            3813260}


def wilson(rate, count, z=1.96):
    if not count:
        return 0.0
    return (rate + z * z / (2 * count) - z * math.sqrt(rate * (1 - rate) / count + z * z / (4 * count * count))) / (
        1 + z * z / count)


def test_recommender_summary(api):
    data = fetch(api, "recommender")["data"]
    assert data["default_game"] == {"appid": DEFAULT, "name": "Schedule I"}
    assert (data["pool"], data["candidates"]) == (1780, 626)
    weights = data["weights"]
    assert weights["content"] in [i / 10 for i in range(11)]
    assert weights["content"] + weights["cf"] == pytest.approx(1)

    evaluation = data["evaluation"]
    # appid ÷ 10 取整为奇数、有「更多类似」的 109 款游戏报告召回率。
    assert (evaluation["n"], evaluation["ks"]) == (109, [5, 10, 20])
    methods = {m["key"]: m for m in evaluation["methods"]}
    assert [(m["key"], m["label"]) for m in evaluation["methods"]] == [
        ("content", "纯内容"), ("cf", "纯协同"), ("hybrid", "混合")]
    assert methods["content"]["recall"] == pytest.approx(
        [0.03740334875199359, 0.07179530356401678, 0.14421756343189326])
    for method in evaluation["methods"]:
        assert all(0 <= value <= 1 for value in method["recall"])
    if weights["content"] in (0.0, 1.0):  # 权重落在端点时，混合就是纯协同或纯内容
        same = methods["content" if weights["content"] == 1.0 else "cf"]
        assert methods["hybrid"]["recall"] == same["recall"]
    assert evaluation["note"] == "以 Steam「更多类似」为参照；appid ÷ 10 取整为偶数的一半调权重，为奇数的一半报告召回率。"
    assert data["conclusion"].startswith(f"按「更多类似」评估，混合方法（内容权重 {weights['content']:.1f}）的召回率@10 为 ")


def test_recommender_game(api):
    summary = fetch(api, "recommender")["data"]
    data = fetch(api, "recommender-game", f"/api/v1/recommender/games/{DEFAULT}")["data"]
    assert data["game"] == {"appid": DEFAULT, "name": "Schedule I", "primary_tag": {"tagid": 599, "name": "模拟"},
                            "is_free": False, "original_price": 76.0, "positive_rate": 0.97, "review_count": 296792}
    recs = data["recommendations"]
    assert len(recs) == 10
    for rec in recs:
        assert rec["in_morelike"] == (rec["appid"] in MORELIKE)
        assert -1 <= rec["similarity"] <= 1
    # 重排规则：相似度 × 好评率的 Wilson 下界降序，同值按 appid 升序。
    scores = [(-r["similarity"] * wilson(r["positive_rate"], r["review_count"]), r["appid"]) for r in recs]
    assert scores == sorted(scores)
    if summary["weights"]["content"] == 1.0:
        assert [(r["appid"], r["similarity"]) for r in recs] == [(a, pytest.approx(s)) for a, s in CONTENT_TOP10]
    else:
        pytest.skip("调出的内容权重不是 1.0，推荐列表依赖 ALS，只检查了重排规则和标记")


def search(api, query, offset=None):
    path = "/api/v1/recommender/search?q=" + query + ("" if offset is None else f"&offset={offset}")
    return fetch(api, "recommender-search", path)["data"]


def ordered(games):
    keys = [(-g["review_count"], g["appid"]) for g in games]
    return keys == sorted(keys)


def test_recommender_search(api):
    # q 为空：追踪池按评测数降序的前 20 款，total 是追踪池规模。
    empty = search(api, "")
    assert (empty["query"], empty["offset"], empty["total"]) == ("", 0, 1780)
    assert [g["appid"] for g in empty["games"][:5]] == [3164500, 2379780, 2835570, 1363080, 3097560]
    assert empty["games"][0] == {"appid": DEFAULT, "name": "Schedule I", "primary_tag": {"tagid": 599, "name": "模拟"},
                                 "review_count": 296792}
    assert empty["games"][-1]["appid"] == 3191030

    # 名称包含 q，不区分大小写，按评测数降序；首尾空白去掉。
    found = search(api, "%20%20SIMULATOR%20")
    assert (found["query"], found["total"]) == ("SIMULATOR", 6)
    assert [g["appid"] for g in found["games"][:3]] == [3079970, 2583300, 3566070]
    assert search(api, "of%20the")["total"] == 29
    # q 全是数字时，appid 等于 q 的游戏也匹配，排第一。
    by_id = search(api, "2583300")
    assert (by_id["total"], by_id["games"][0]["name"]) == (1, "Simulator of Ukraine 1991")
    assert search(api, "不存在的游戏") == {"query": "不存在的游戏", "offset": 0, "total": 0, "games": []}


def test_recommender_search_by_tag(api):
    # 主要标签 = 权重最高的标签，同权重取 tagid 小的。追踪池里没有名称含「射击」的游戏，
    # 主要标签名含「射击」的有 17 款：逆弹幕射击、弹幕射击各 4 款，第一人称射击 3 款，射击、竞技场射击各 2 款，另有 2 款。
    shooters = search(api, "射击")
    assert shooters["total"] == 17
    assert all("射击" in g["primary_tag"]["name"] for g in shooters["games"])
    assert ordered(shooters["games"])
    # 名称和主要标签合在一起匹配：名称含「模拟」的 12 款，主要标签名含「模拟」的 79 款，两者没有重叠。
    assert search(api, "模拟")["total"] == 87


def test_recommender_search_pages(api):
    # 「恐怖」匹配 22 款：名称含它的 1 款，主要标签名含它的 21 款。
    first, second = search(api, "恐怖"), search(api, "恐怖", 20)
    assert (first["total"], len(first["games"]), second["offset"], len(second["games"])) == (22, 20, 20, 2)
    both = first["games"] + second["games"]
    assert len({g["appid"] for g in both}) == 22 and ordered(both)
    assert search(api, "恐怖", 22)["games"] == []
    # 不带 q 时能翻完整个追踪池：1,780 款，第 1,771–1,780 款是最后 10 款。
    assert len(search(api, "", 1770)["games"]) == 10
    assert search(api, "", 21)["games"][:19] == search(api, "", 20)["games"][1:]


def test_recommender_game_outside_pool(api):
    body = failure(api, "GET", "/api/v1/recommender/games/10", 404, "not_found")
    assert body["message"] == "appid 10 不在追踪池内。"
