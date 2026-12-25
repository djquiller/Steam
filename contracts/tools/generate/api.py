"""生成分析结果接口的 JSON Schema 和样例响应，写到 contracts/schemas/ 和 contracts/samples/。

字段和口径以 contracts/api.md 为准，改接口时先改那里，再改本脚本并重新生成。
样例的数值用固定种子构造，只示意结构，和真实数据无关。

运行（项目根目录）：
    .\\.conda\\python.exe -B contracts\\tools\\generate\\api.py           重新生成
    .\\.conda\\python.exe -B contracts\\tools\\generate\\api.py --check   只检查文件是否和生成结果一致
"""

import json
import math
import random
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "contracts"
DIALECT = "https://json-schema.org/draft/2020-12/schema"

# 接口代号、标题和 api.md 里的小节号，顺序同 api.md 第 2 节。
ENDPOINTS = {
    "overview": ("页头指标卡", "5.1"),
    "supply": ("① 供给趋势", "5.2"),
    "concentration": ("② 市场集中度", "5.3"),
    "opportunity": ("③ 赛道机会", "5.4"),
    "features": ("④ 功能投入", "5.5"),
    "pricing": ("⑤ 定价区间", "5.6"),
    "discounts": ("⑥ 折扣节奏", "5.7"),
    "timing": ("⑦ 发售档期", "5.8"),
    "lifecycle": ("⑧ 运营周期", "5.9"),
    "curators": ("⑨ 鉴赏家投放", "5.10"),
    "recommender": ("⑩ 默认游戏和召回率", "5.11"),
    "recommender-search": ("⑩ 搜索框", "5.12"),
    "recommender-game": ("⑩ 关系网络图和推荐列表", "5.13"),
}
ERRORS = {
    "bad_request": "参数不合法：appid 必须是正整数。",
    "not_found": "appid 1234567 不在追踪池内。",
    "method_not_allowed": "只支持 GET 请求。",
    "internal_error": "服务内部错误，请查看后端日志。",
}
NOT_READY_NOTICE = "分析结果尚未生成，请先运行分析。"

KPIS = [  # key、label、format、unit，顺序同 api.md 5.1
    ("games", "游戏总数", "integer", "款"),
    ("free_share", "免费游戏占比", "ratio", None),
    ("paid_on_sale_share", "付费游戏打折比例", "ratio", None),
    ("paid_median_price", "付费游戏原价中位数", "cny", "元"),
    ("top1_review_share", "前 1% 游戏评测占比", "ratio", None),
]
PRICE_TIERS = [("free", "免费"), ("0-10", "0–10 元"), ("10-30", "10–30 元"), ("30-50", "30–50 元"),
               ("50-100", "50–100 元"), ("100-200", "100–200 元"), ("200+", "200 元及以上")]
AGE_BINS = [("0", "0 年"), ("1", "1 年"), ("2", "2 年"), ("3-4", "3–4 年"), ("5-7", "5–7 年"),
            ("8-10", "8–10 年"), ("11+", "11 年及以上")]
CURATOR_BINS = [("0", "0 次"), ("1", "1 次"), ("2-3", "2–3 次"), ("4-10", "4–10 次"),
                ("11-30", "11–30 次"), ("31+", "31 次及以上")]
FEATURES = [  # key 和 label，顺序同 api.md 5.5 的功能表
    ("supports_zh", "支持简中"), ("deck_verified", "Steam Deck 已验证"), ("mac", "Mac"), ("linux", "Linux"),
    ("early_access", "抢先体验"), ("achievements", "Steam 成就"), ("cloud", "Steam 云"),
    ("controller", "完全支持控制器"), ("multiplayer", "多人"), ("remote_play_together", "远程同乐"),
    ("trading_cards", "Steam 集换式卡牌"),
]
WEEKDAYS = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]
LINES = [("free", "免费"), ("paid", "付费")]
METHODS = [("content", "纯内容"), ("cf", "纯协同"), ("hybrid", "混合")]
YEARS = list(range(2010, 2027))
KS = [5, 10, 20]
CAUSAL = "只说明关联，不代表因果。"
SNAPSHOT = "价格为 2026-12-21 单次快照，当时 59.2% 的有价付费游戏在打折，只代表这个时点。"


# ---------- Schema ----------

def obj(**props):
    """字段全部必填，不允许多余字段。"""
    return {"type": "object", "required": list(props), "properties": props, "additionalProperties": False}


def arr(items, *, size=None, most=None):
    schema = {"type": "array", "items": items}
    if size is not None:
        schema.update(minItems=size, maxItems=size)
    if most is not None:
        schema["maxItems"] = most
    return schema


def fixed(items):
    """定长数组，每个位置一个 Schema。"""
    return {"type": "array", "prefixItems": items, "items": False, "minItems": len(items)}


RATIO = {"type": "number", "minimum": 0, "maximum": 1}
AMOUNT = {"type": "number", "minimum": 0, "description": "非负数，如中位数、价格"}
SCALARS = {"ratio": RATIO, "amount": AMOUNT}


def nullable(schema):
    # 标量用类型列表，出错时报具体约束；对象只能用 anyOf。共用的标量引用就地展开。
    name = schema.get("$ref", "").removeprefix("common.schema.json#/$defs/")
    if name in SCALARS:
        schema = SCALARS[name]
    if isinstance(schema.get("type"), str) and schema["type"] != "object":
        return {**schema, "type": [schema["type"], "null"]}
    return {"anyOf": [schema, {"type": "null"}]}


def const(value):
    return {"const": value}


def common(name):
    return {"$ref": f"common.schema.json#/$defs/{name}"}


def integer(low=None, high=None):
    schema = {"type": "integer"}
    if low is not None:
        schema["minimum"] = low
    if high is not None:
        schema["maximum"] = high
    return schema


def labelled(pairs, **props):
    """分档或功能：key 和 label 是固定的一对。"""
    return fixed([obj(key=const(k), label=const(v), **props) for k, v in pairs])


def chart(**props):
    return obj(n=common("count"), **props, note=common("note"))


def tab(main, side):
    return obj(main=main, side=side, conclusion=common("text"))


def common_schema():
    defs = {
        "utc": {"type": "string", "pattern": r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$",
                "description": "带 Z 的 UTC 时间，精确到秒"},
        "text": {"type": "string", "minLength": 1},
        "note": nullable({"type": "string", "minLength": 1}),
        "count": integer(0),
        "id": integer(1),
        "ratio": RATIO,
        "amount": AMOUNT,
        "game": obj(appid=common("id"), name=common("text")),
        "tag": obj(tagid=common("id"), name=common("text")),
        "box": obj(low=common("amount"), q1=common("amount"), median=common("amount"),
                   q3=common("amount"), high=common("amount")),
        "ok": obj(status=const("ok"), generated_at=common("utc"), data_as_of=common("utc"),
                  notice={"type": "null"}, data={"type": "object"}),
        "not_ready": obj(status=const("not_ready"), generated_at={"type": "null"}, data_as_of={"type": "null"},
                         notice=common("text"), data={"type": "null"}),
    }
    # 自引用改成同文件引用。
    text = json.dumps(defs).replace("common.schema.json#/$defs/", "#/$defs/")
    return {"$schema": DIALECT, "$id": "common.schema.json", "title": "接口共用类型", "$defs": json.loads(text)}


def data_schemas():
    count, ratio, amount, tag = common("count"), common("ratio"), common("amount"), common("tag")
    kpi_value = {"integer": count, "ratio": ratio, "cny": amount}
    overview = obj(kpis=fixed([
        obj(key=const(k), label=const(lab), value=kpi_value[fmt], format=const(fmt), unit=const(unit),
            detail=common("note"))
        for k, lab, fmt, unit in KPIS
    ]))

    supply = tab(
        chart(years=const(YEARS),
              layers=arr(obj(tag=nullable(tag), label=common("text"), counts=arr(count, size=len(YEARS))), most=9)),
        chart(bars=arr(obj(tag=tag, games_2023=count, games_2025=count,
                           growth=nullable({"type": "number", "minimum": -1})), most=8)),
    )

    concentration = tab(
        chart(total_reviews=count, points=arr(obj(top=ratio, share=ratio), size=1001),
              marks=fixed([obj(top=const(top), games=count, share=ratio) for top in (0.01, 0.1)])),
        chart(publishers=arr(obj(name=common("text"), reviews=count, games=count), most=15)),
    )

    opportunity = tab(
        chart(tags=arr(obj(tag=tag, games=count, median_reviews=amount, median_positive_rate=nullable(ratio))),
              split=nullable(obj(games=amount, median_reviews=amount))),
        {"type": "null"},
    )

    def feature(**props):
        pairs = [{"if": {"properties": {"key": const(k)}}, "then": {"properties": {"label": const(v)}}}
                 for k, v in FEATURES]
        return {"allOf": [obj(key={"enum": [k for k, _ in FEATURES]}, label=common("text"), **props), *pairs]}

    features = tab(
        chart(features=arr(feature(median_with=nullable(amount), median_without=nullable(amount),
                                   ratio=nullable(amount), n_with=count, n_without=count), size=len(FEATURES))),
        chart(features=arr(feature(adoption=nullable(ratio), n_with=count, n_known=count), size=len(FEATURES))),
    )

    box = nullable(common("box"))
    pricing = tab(chart(tiers=labelled(PRICE_TIERS, n=count, box=box)), {"type": "null"})
    discounts = tab(
        chart(bins=labelled(AGE_BINS, n=count, box=box)),
        chart(bins=labelled(AGE_BINS, paid=count, on_sale=count, share=nullable(ratio))),
    )

    timing = tab(
        chart(cells=arr(obj(month=integer(1, 12), weekday=integer(1, 7), games=count), size=84)),
        chart(weekdays=fixed([obj(weekday=const(i + 1), label=const(day), games=count, median_reviews=nullable(amount))
                              for i, day in enumerate(WEEKDAYS)])),
    )

    lifecycle = tab(
        chart(lines=labelled(LINES, n=count, points=arr(
            obj(month=integer(0, 36), median=nullable(ratio), n=count), size=37))),
        chart(games=count, points=arr(obj(offset=integer(-3, 6), median=nullable(amount), n=count), size=10)),
    )

    curators = tab(
        chart(curators=arr(obj(curator_id=common("id"), name=common("text"), followers=count, recommended=count),
                           most=15),
              tags=arr(obj(tag=tag, recommendations=count), most=10),
              cells=arr(obj(curator_id=common("id"), tagid=common("id"), share=ratio), most=150)),
        chart(bins=labelled(CURATOR_BINS, games=count, median_reviews=nullable(amount))),
    )

    recommender = obj(
        default_game=common("game"), pool=count, candidates=count,
        weights=obj(content=ratio, cf=ratio),
        evaluation=obj(n=count, ks=const(KS),
                       methods=labelled(METHODS, recall=arr(nullable(ratio), size=len(KS))),
                       note=common("note")),
        conclusion=common("text"),
    )

    search = obj(query={"type": "string", "maxLength": 100}, offset=count, total=count,
                 games=arr(obj(appid=common("id"), name=common("text"), primary_tag=nullable(tag),
                               review_count=count), most=20))

    base = dict(appid=common("id"), name=common("text"), primary_tag=nullable(tag), is_free={"type": "boolean"},
                original_price=nullable(amount), positive_rate=nullable(ratio), review_count=count)
    game = obj(game=obj(**base), recommendations=arr(
        obj(**base, rank=common("id"), similarity={"type": "number"}, in_morelike={"type": "boolean"}), most=10))

    return {
        "overview": overview, "supply": supply, "concentration": concentration, "opportunity": opportunity,
        "features": features, "pricing": pricing, "discounts": discounts, "timing": timing,
        "lifecycle": lifecycle, "curators": curators, "recommender": recommender,
        "recommender-search": search, "recommender-game": game,
    }


def endpoint_schema(code, data):
    title, section = ENDPOINTS[code]
    return {
        "$schema": DIALECT, "$id": f"{code}.schema.json", "title": f"{code}：{title}",
        "description": f"字段和口径见 contracts/api.md {section}",
        # 按 status 分支，出错时指到具体字段，而不是笼统地报整个响应不合格。
        "if": {"type": "object", "properties": {"status": const("not_ready")}, "required": ["status"]},
        "then": common("not_ready"),
        "else": {"allOf": [common("ok"), {"properties": {"data": data}}]},
    }


def error_schema():
    return {
        "$schema": DIALECT, "$id": "error.schema.json", "title": "4xx 和 5xx 的响应体",
        "description": "见 contracts/api.md 3.3",
        **obj(error={"enum": list(ERRORS)}, message=common("text")),
    }


# ---------- 样例 ----------

TAGS = [(19, "动作"), (597, "休闲"), (21, "冒险"), (9, "策略"), (492, "独立"), (599, "模拟"),
        (122, "角色扮演"), (1667, "恐怖"), (1664, "解谜"), (42804, "动作类 Rogue")]


def tag_ref(i):
    return {"tagid": TAGS[i][0], "name": TAGS[i][1]}


def r4(x):
    return round(x, 4)


def median(values):
    return statistics.median(values) if values else None


def box(rng, scale, cap=None):
    """单调递增的五个数，cap 为上限（折扣是 1）。"""
    q = sorted(rng.uniform(0, 1) for _ in range(5))
    values = [r4(scale * v ** 2) for v in q]
    values[0] = 0 if cap is None else values[0]
    if cap is not None:
        values = [min(cap, r4(v)) for v in values]
    return dict(zip(("low", "q1", "median", "q3", "high"), values))


def envelope(data):
    return {"status": "ok", "generated_at": "2026-12-24T08:00:00Z", "data_as_of": "2026-12-22T07:21:26Z",
            "notice": None, "data": data}


def overview_sample(rng):
    detail = "价格快照 2026-12-21，有价付费游戏 114,669 款"
    values = {"games": 134750, "free_share": 0.1457, "paid_on_sale_share": 0.592, "paid_median_price": 25.0,
              "top1_review_share": 0.7817}
    details = {"paid_on_sale_share": detail, "paid_median_price": detail, "top1_review_share": "前 1,348 款游戏"}
    return {"kpis": [{"key": k, "label": lab, "value": values[k], "format": fmt, "unit": unit,
                      "detail": details.get(k)} for k, lab, fmt, unit in KPIS]}


def supply_sample(rng):
    layers = []
    for i in range(8):
        scale = 2400 / (i + 1.5)
        counts = [int(scale * (1 + 0.18 * (y - 2010)) ** 1.6 * rng.uniform(0.9, 1.1)) for y in YEARS]
        layers.append({"tag": tag_ref(i), "label": TAGS[i][1], "counts": counts})
    layers.sort(key=lambda layer: (-sum(layer["counts"]), layer["tag"]["tagid"]))
    other = [int(3000 * (1 + 0.2 * (y - 2010)) ** 1.5) for y in YEARS]
    layers.append({"tag": None, "label": "其他", "counts": other})
    at = {y: i for i, y in enumerate(YEARS)}
    bars = [{"tag": layer["tag"], "games_2023": layer["counts"][at[2023]], "games_2025": layer["counts"][at[2025]],
             "growth": r4(layer["counts"][at[2025]] / layer["counts"][at[2023]] - 1)} for layer in layers[:8]]
    bars.sort(key=lambda b: (-b["growth"], b["tag"]["tagid"]))
    return {
        "main": {"n": sum(sum(layer["counts"]) for layer in layers), "years": YEARS, "layers": layers,
                 "note": "目录只含现在仍在售的游戏，早年的新游戏数偏少；2026 年数据截至 12-21。"},
        "side": {"n": sum(b["games_2023"] + b["games_2025"] for b in bars), "bars": bars, "note": None},
        "conclusion": f"{bars[0]['tag']['name']}的新品增长最快，2025 年比 2023 年多 {bars[0]['growth']:.1%}。",
    }


def concentration_sample(rng):
    n, total = 134750, 98_765_432

    def share(top):
        return r4(top ** 0.054) if top else 0

    points = [{"top": i / 1000, "share": share(i / 1000)} for i in range(1001)]
    marks = [{"top": top, "games": math.ceil(n * top), "share": share(top)} for top in (0.01, 0.1)]
    reviews = sorted((int(9_000_000 / (i + 1) ** 0.8 * rng.uniform(0.95, 1.05)) for i in range(15)), reverse=True)
    publishers = [{"name": f"示例发行商 {i + 1:02}", "reviews": value, "games": rng.randint(3, 400)}
                  for i, value in enumerate(reviews)]
    return {
        "main": {"n": n, "total_reviews": total, "points": points, "marks": marks, "note": None},
        "side": {"n": 133_870, "publishers": publishers, "note": "多个发行商的游戏，每个发行商各计全额。"},
        "conclusion": f"评测数前 1% 的游戏拿走了 {marks[0]['share']:.1%} 的评测，流量高度集中在头部。",
    }


def opportunity_sample(rng):
    rows = []
    for i in range(len(TAGS)):
        rows.append({"tag": tag_ref(i), "games": int(20000 / (i + 1) ** 0.9), "median_reviews": float(rng.randint(4, 40)),
                     "median_positive_rate": r4(rng.uniform(0.7, 0.9))})
    rows.sort(key=lambda row: (-row["games"], row["tag"]["tagid"]))
    split = {"games": median([row["games"] for row in rows]),
             "median_reviews": median([row["median_reviews"] for row in rows])}
    return {
        "main": {"n": sum(row["games"] for row in rows), "tags": rows, "split": split, "note": None},
        "side": None,
        "conclusion": "游戏数低于中位数、单款评测数高于中位数的标签处在供给少、需求高的象限。",
    }


def features_sample(rng):
    medians = {"supports_zh": (21, 6), "deck_verified": (327, 8), "mac": (23, 8), "linux": (17, 9),
               "early_access": (6, 10), "achievements": (18, 4), "cloud": (27, 6), "controller": (19, 7),
               "multiplayer": (13, 9), "remote_play_together": (15, 10), "trading_cards": (281, 7)}
    adoption = {"supports_zh": 0.356, "deck_verified": 0.067, "mac": 0.182, "linux": 0.138, "early_access": 0.099,
                "achievements": 0.552, "cloud": 0.338, "controller": 0.259, "multiplayer": 0.184,
                "remote_play_together": 0.071, "trading_cards": 0.093}
    paid = 115122
    order = {k: i for i, (k, _) in enumerate(FEATURES)}
    main, side = [], []
    for key, label in FEATURES:
        known = paid - (73 if key == "supports_zh" else 0)
        with_ = round(known * adoption[key])
        a, b = medians[key]
        main.append({"key": key, "label": label, "median_with": float(a), "median_without": float(b),
                     "ratio": r4(a / b), "n_with": with_, "n_without": known - with_})
        side.append({"key": key, "label": label, "adoption": r4(with_ / known), "n_with": with_, "n_known": known})
    main.sort(key=lambda f: (-f["ratio"], order[f["key"]]))
    rank = {f["key"]: i for i, f in enumerate(main)}
    side.sort(key=lambda f: rank[f["key"]])
    return {
        "main": {"n": paid, "features": main, "note": CAUSAL},
        "side": {"n": paid, "features": side, "note": None},
        "conclusion": f"{main[0]['label']}的游戏评测数中位数是没有的 {main[0]['ratio']:.1f} 倍，但采用率只有 "
                      f"{side[0]['adoption']:.1%}。",
    }


def pricing_sample(rng):
    tiers = []
    for (key, label), n in zip(PRICE_TIERS, (19628, 30512, 41230, 18760, 15890, 6120, 2157)):
        tiers.append({"key": key, "label": label, "n": n, "box": box(rng, rng.uniform(300, 3000))})
    return {
        "main": {"n": sum(t["n"] for t in tiers), "tiers": tiers, "note": SNAPSHOT},
        "side": None,
        "conclusion": "50–100 元档的单款评测数中位数最高，是付费游戏里关注度最好的价位。",
    }


def discounts_sample(rng):
    main, side = [], []
    for key, label in AGE_BINS:
        paid = rng.randint(4000, 20000)
        on_sale = int(paid * rng.uniform(0.4, 0.8))
        main.append({"key": key, "label": label, "n": on_sale, "box": box(rng, 0.95, cap=1)})
        side.append({"key": key, "label": label, "paid": paid, "on_sale": on_sale, "share": r4(on_sale / paid)})
    return {
        "main": {"n": sum(b["n"] for b in main), "bins": main, "note": SNAPSHOT},
        "side": {"n": sum(b["paid"] for b in side), "bins": side, "note": SNAPSHOT},
        "conclusion": "发售 3 年以上的付费游戏折扣明显加深，老游戏适合靠深折扣回流。",
    }


def timing_sample(rng):
    cells = [{"month": m, "weekday": d, "games": rng.randint(200 if d <= 5 else 40, 1500 if d <= 5 else 300)}
             for m in range(1, 13) for d in range(1, 8)]
    weekdays = [{"weekday": d, "label": WEEKDAYS[d - 1], "games": sum(c["games"] for c in cells if c["weekday"] == d),
                 "median_reviews": float(rng.randint(5, 20))} for d in range(1, 8)]
    n = sum(c["games"] for c in cells)
    return {
        "main": {"n": n, "cells": cells, "note": None},
        "side": {"n": n, "weekdays": weekdays, "note": None},
        "conclusion": "新品集中在周四发售，但周末发售的游戏单款评测数中位数更高，竞争更小。",
    }


def lifecycle_sample(rng):
    lines = []
    for (key, label), size, decay in zip(LINES, (180, 620), (0.06, 0.09)):
        points = []
        for month in range(37):
            n = max(0, size - month * size // 45)
            points.append({"month": month, "median": r4(0.85 * math.exp(-decay * month)) if n else None, "n": n})
        lines.append({"key": key, "label": label, "n": size, "points": points})
    lift = {-3: 0.97, -2: 0.98, -1: 1, 0: 1.34, 1: 1.18, 2: 1.09, 3: 1.04, 4: 1.0, 5: 0.97, 6: 0.95}
    points = [{"offset": k, "median": float(v), "n": 2400 - 60 * max(0, k)} for k, v in lift.items()]
    return {
        "main": {"n": sum(line["n"] for line in lines), "lines": lines,
                 "note": "只含追踪池里月度在线从发售月开始的游戏；缺失月份不计入，不插值。"},
        "side": {"n": 2400, "games": 912, "points": points, "note": "第 −1 个月记为 1；同一游戏同月多次大版本更新算一次。"},
        "conclusion": "大版本更新当月月均在线中位数回升 34.0%，3 个月后基本回落到更新前。",
    }


def curators_sample(rng):
    curators = [{"curator_id": 1_000_001 + i, "name": f"示例鉴赏家 {i + 1:02}",
                 "followers": 2_000_000 - i * 110_000 - rng.randint(0, 9_000), "recommended": rng.randint(50, 900)}
                for i in range(15)]
    tags = [{"tag": tag_ref(i), "recommendations": 60_000 - i * 5_000} for i in range(10)]
    cells = []
    for curator in curators:
        weights = [rng.uniform(0.2, 1) for _ in tags]
        total = sum(weights) / 0.85  # 其余 15% 属于其他标签
        cells += [{"curator_id": curator["curator_id"], "tagid": t["tag"]["tagid"], "share": r4(w / total)}
                  for t, w in zip(tags, weights)]
    bins = [{"key": key, "label": label, "games": games, "median_reviews": value}
            for (key, label), games, value in zip(CURATOR_BINS, (98000, 14000, 9800, 7600, 3900, 1450),
                                                  (2.0, 18.0, 46.5, 160.0, 820.0, 5120.0))]
    return {
        "main": {"n": sum(c["recommended"] for c in curators), "curators": curators, "tags": tags, "cells": cells,
                 "note": None},
        "side": {"n": sum(b["games"] for b in bins), "bins": bins, "note": CAUSAL},
        "conclusion": "关注数最高的鉴赏家各有偏好的赛道，投放时按游戏的主要标签挑推荐比例高的鉴赏家。",
    }


def recommender_sample(rng):
    return {
        "default_game": {"appid": 100001, "name": "示例游戏甲"},
        "pool": 2000, "candidates": 20000, "weights": {"content": 0.6, "cf": 0.4},
        "evaluation": {"n": 962, "ks": KS, "methods": [
            {"key": "content", "label": "纯内容", "recall": [0.041, 0.072, 0.118]},
            {"key": "cf", "label": "纯协同", "recall": [0.028, 0.051, 0.087]},
            {"key": "hybrid", "label": "混合", "recall": [0.049, 0.085, 0.137]},
        ], "note": "以 Steam「更多类似」为参照；appid ÷ 10 取整为偶数的一半调权重，为奇数的一半报告召回率。"},
        "conclusion": "混合方法的召回率@20 为 13.7%，高于纯内容和纯协同，推荐结果可用于挑选竞品和联合促销伙伴。",
    }


def pool_games(rng, count):
    games = []
    for i in range(count):
        games.append({"appid": 100001 + i, "name": f"示例游戏{i + 1:03}",
                      "primary_tag": tag_ref(i % len(TAGS)) if i % 7 else None,
                      "review_count": int(200_000 / (i + 1) ** 0.7)})
    return games


def search_sample(rng):
    games = pool_games(rng, 20)
    return {"query": "示例", "offset": 0, "total": 23, "games": games}


def game_sample(rng):
    def detail(appid, name, i):
        free = i % 5 == 0
        return {"appid": appid, "name": name, "primary_tag": tag_ref(i % len(TAGS)) if i % 6 else None,
                "is_free": free, "original_price": 0.0 if free else [38.0, 68.0, 88.0, 128.0][i % 4],
                "positive_rate": r4(rng.uniform(0.7, 0.97)), "review_count": rng.randint(800, 90_000)}

    game = detail(100001, "示例游戏甲", 3)
    recs = []
    for i in range(10):
        rec = detail(100002 + i, f"示例游戏{i + 2:03}", i + 1)
        recs.append({**rec, "rank": i + 1, "similarity": r4(0.9 - 0.04 * i - rng.uniform(0, 0.02)),
                     "in_morelike": i % 3 != 2})
    return {"game": game, "recommendations": recs}


SAMPLES = {
    "overview": overview_sample, "supply": supply_sample, "concentration": concentration_sample,
    "opportunity": opportunity_sample, "features": features_sample, "pricing": pricing_sample,
    "discounts": discounts_sample, "timing": timing_sample, "lifecycle": lifecycle_sample,
    "curators": curators_sample, "recommender": recommender_sample, "recommender-search": search_sample,
    "recommender-game": game_sample,
}


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n"


def pretty(value):
    return json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n"


def bundle():
    """返回 {相对 contracts/ 的路径: 文件内容}。Schema 缩进便于阅读，样例与响应一样紧凑。"""
    files = {"schemas/common.schema.json": pretty(common_schema()),
             "schemas/error.schema.json": pretty(error_schema())}
    for code, data in data_schemas().items():
        files[f"schemas/{code}.schema.json"] = pretty(endpoint_schema(code, data))
    files["samples/not_ready.json"] = compact({"status": "not_ready", "generated_at": None, "data_as_of": None,
                                               "notice": NOT_READY_NOTICE, "data": None})
    for code, make in SAMPLES.items():
        files[f"samples/{code}/ok.json"] = compact(envelope(make(random.Random(f"api-{code}"))))
    files["samples/recommender-search/empty.json"] = compact(
        envelope({"query": "不存在的游戏", "offset": 0, "total": 0, "games": []}))
    for error, message in ERRORS.items():
        files[f"samples/error/{error}.json"] = compact({"error": error, "message": message})
    return files


def managed():
    """生成脚本管理的全部现有文件，用来发现多余的旧文件。"""
    return {p.relative_to(OUT).as_posix() for folder in ("schemas", "samples")
            for p in (OUT / folder).rglob("*") if p.is_file()}


def main():
    files = bundle()
    if "--check" in sys.argv:
        bad = sorted(p for p, text in files.items()
                     if not (OUT / p).exists() or (OUT / p).read_text("utf-8") != text)
        extra = sorted(managed() - set(files))
        if bad or extra:
            print(f"和生成结果不一致：{bad}；多余的文件：{extra}")
            sys.exit(1)
        print("Schema 和样例是最新的")
        return
    for p, text in files.items():
        path = OUT / p
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")
    for p in sorted(managed() - set(files)):
        (OUT / p).unlink()
        print(f"已删除多余的文件 {p}")
    print(f"已写入 {len(files)} 个文件到 contracts/schemas/ 和 contracts/samples/")


if __name__ == "__main__":
    main()
