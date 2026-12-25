"""按接口约定校验一份响应。后端测试和以后的前端测试都用它，不另写一份校验逻辑。

    errors = check_response("supply", body)   # 第一个参数是 contracts/api.md 第 2 节的接口代号
    errors = check_error(body)                # 4xx、5xx 的响应体

先按 contracts/schemas/ 的 Schema 校验结构，结构没问题时再检查 Schema 表达不了的规则：
排序、格子与行列对应、箱线单调、空档与 null 的对应等。返回错误说明的列表，空列表表示通过。
"""

import json
import math
from functools import cache
from pathlib import Path

from jsonschema import Draft202012Validator
from referencing import Registry, Resource

SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"


@cache
def _validators():
    schemas = {path.name.removesuffix(".schema.json"): json.loads(path.read_text("utf-8"))
               for path in sorted(SCHEMAS.glob("*.schema.json"))}
    registry = Registry().with_resources(
        (schema["$id"], Resource.from_contents(schema)) for schema in schemas.values())
    return {name: Draft202012Validator(schema, registry=registry) for name, schema in schemas.items()}


def codes():
    """全部接口代号。"""
    return sorted(set(_validators()) - {"common", "error"})


def _schema_errors(name, body):
    found = sorted(_validators()[name].iter_errors(body), key=lambda e: list(e.absolute_path))
    # 报错文字可能带上整段取值，截短后只留位置和约束。
    return [f"{'/'.join(map(str, e.absolute_path)) or '（根）'}：{e.message[:200]}" for e in found]


def check_error(body):
    return _schema_errors("error", body)


def check_response(code, body):
    if code not in codes():
        return [f"未知的接口代号 {code}"]
    errors = _schema_errors(code, body)
    if errors or body["status"] != "ok":
        return errors
    rules = RULES.get(code)
    return rules(body["data"]) if rules else []


# ---------- Schema 表达不了的规则 ----------

def _ordered(items, key, where):
    """按 key 升序排列。key 已包含同值时的次序。"""
    keys = [key(item) for item in items]
    return [] if keys == sorted(keys) else [f"{where} 的顺序不对"]


def _desc(value):
    """降序排列用的键，null 排在最后。"""
    return (1, 0) if value is None else (0, -value)


def _boxes(rows, where):
    errors = []
    for row in rows:
        box = row["box"]
        if (box is None) != (row["n"] == 0):
            errors.append(f"{where} {row['key']}：n 为 0 时箱线为 null，否则不为 null")
        elif box and not box["low"] <= box["q1"] <= box["median"] <= box["q3"] <= box["high"]:
            errors.append(f"{where} {row['key']}：箱线的五个数没有从小到大")
    return errors


def _null_when_empty(rows, value, size, where):
    return [f"{where}：{size} 为 0 时 {value} 为 null，否则不为 null"
            for row in rows if (row[value] is None) != (row[size] == 0)]


def _supply(data):
    main, side = data["main"], data["side"]
    layers, errors = main["layers"], []
    if not layers or layers[-1]["tag"] is not None or layers[-1]["label"] != "其他":
        errors.append("main.layers 的最后一层必须是「其他」")
    tags = layers[:-1]
    if any(layer["tag"] is None or layer["label"] != layer["tag"]["name"] for layer in tags):
        errors.append("main.layers 除最后一层外，tag 不为 null，label 等于标签名")
        return errors
    errors += _ordered(tags, lambda l: (-sum(l["counts"]), l["tag"]["tagid"]), "main.layers")
    if sorted(b["tag"]["tagid"] for b in side["bars"]) != sorted(l["tag"]["tagid"] for l in tags):
        errors.append("side.bars 的标签必须与 main.layers 的标签相同")
    errors += _ordered(side["bars"], lambda b: (_desc(b["growth"]), b["tag"]["tagid"]), "side.bars")
    errors += _null_when_empty(side["bars"], "growth", "games_2023", "side.bars")
    return errors


def _concentration(data):
    main, side = data["main"], data["side"]
    errors = []
    points = main["points"]
    if any(not math.isclose(p["top"], i / 1000, abs_tol=1e-12) for i, p in enumerate(points)):
        errors.append("main.points 的 top 必须依次为 i ÷ 1000")
    shares = [p["share"] for p in points]
    if shares != sorted(shares) or shares[0] != 0 or shares[-1] != 1:
        errors.append("main.points 的 share 必须从 0 单调不减到 1")
    errors += _ordered(side["publishers"], lambda p: (-p["reviews"], p["name"]), "side.publishers")
    return errors


def _opportunity(data):
    main = data["main"]
    errors = _ordered(main["tags"], lambda t: (-t["games"], t["tag"]["tagid"]), "main.tags")
    if (main["split"] is None) != (not main["tags"]):
        errors.append("main.split 只在没有标签时为 null")
    return errors


def _features(data):
    main, side = data["main"]["features"], data["side"]["features"]
    errors = []
    keys = [f["key"] for f in main]
    if len(set(keys)) != len(keys):
        errors.append("main.features 的功能有重复")
    order = {key: i for i, key in enumerate(_FEATURE_ORDER)}
    errors += _ordered(main, lambda f: (_desc(f["ratio"]), order[f["key"]]), "main.features")
    if [f["key"] for f in side] != keys:
        errors.append("side.features 的顺序必须与 main.features 相同")
    errors += _null_when_empty(main, "median_with", "n_with", "main.features")
    errors += _null_when_empty(main, "median_without", "n_without", "main.features")
    errors += _null_when_empty(side, "adoption", "n_known", "side.features")
    return errors


_FEATURE_ORDER = ["supports_zh", "deck_verified", "mac", "linux", "early_access", "achievements", "cloud",
                  "controller", "multiplayer", "remote_play_together", "trading_cards"]


def _pricing(data):
    return _boxes(data["main"]["tiers"], "main.tiers")


def _discounts(data):
    return (_boxes(data["main"]["bins"], "main.bins")
            + _null_when_empty(data["side"]["bins"], "share", "paid", "side.bins"))


def _timing(data):
    cells = [(c["month"], c["weekday"]) for c in data["main"]["cells"]]
    errors = []
    if cells != [(m, d) for m in range(1, 13) for d in range(1, 8)]:
        errors.append("main.cells 必须先按 month、再按 weekday 列出全部 84 格")
    errors += _null_when_empty(data["side"]["weekdays"], "median_reviews", "games", "side.weekdays")
    return errors


def _lifecycle(data):
    errors = []
    for line in data["main"]["lines"]:
        where = f"main.lines {line['key']}"
        if [p["month"] for p in line["points"]] != list(range(37)):
            errors.append(f"{where} 的 month 必须依次为 0–36")
        errors += _null_when_empty(line["points"], "median", "n", where)
    points = data["side"]["points"]
    if [p["offset"] for p in points] != list(range(-3, 7)):
        errors.append("side.points 的 offset 必须依次为 −3 到 6")
    errors += _null_when_empty(points, "median", "n", "side.points")
    base = next((p for p in points if p["offset"] == -1), None)
    if base and base["median"] not in (None, 1):
        errors.append("side.points 第 −1 个月的 median 必须为 1")
    return errors


def _curators(data):
    main, side = data["main"], data["side"]
    errors = _ordered(main["curators"], lambda c: (-c["followers"], c["curator_id"]), "main.curators")
    errors += _ordered(main["tags"], lambda t: (-t["recommendations"], t["tag"]["tagid"]), "main.tags")
    expected = [(c["curator_id"], t["tag"]["tagid"]) for c in main["curators"] for t in main["tags"]]
    if [(c["curator_id"], c["tagid"]) for c in main["cells"]] != expected:
        errors.append("main.cells 必须按 curators、再按 tags 的顺序列出每个组合")
    errors += _null_when_empty(side["bins"], "median_reviews", "games", "side.bins")
    return errors


def _search(data):
    games, errors = data["games"], []
    if len(games) != max(0, min(data["total"] - data["offset"], 20)):
        errors.append("games 的条数必须是 total − offset 和 20 中较小的一个，不足 0 时为 0")
    if data["query"] != data["query"].strip():
        errors.append("query 必须去掉首尾空白")
    return errors


def _game(data):
    recs, errors = data["recommendations"], []
    if [r["rank"] for r in recs] != list(range(1, len(recs) + 1)):
        errors.append("recommendations 的 rank 必须从 1 起连续递增")
    if any(r["appid"] == data["game"]["appid"] for r in recs):
        errors.append("recommendations 不能包含选中的游戏")
    if len({r["appid"] for r in recs}) != len(recs):
        errors.append("recommendations 有重复的游戏")
    return errors


RULES = {
    "supply": _supply, "concentration": _concentration, "opportunity": _opportunity, "features": _features,
    "pricing": _pricing, "discounts": _discounts, "timing": _timing, "lifecycle": _lifecycle,
    "curators": _curators, "recommender-search": _search, "recommender-game": _game,
}
