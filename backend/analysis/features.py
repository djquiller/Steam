"""④ 功能投入，口径见 contracts/api.md 5.5。"""

from pyspark.sql import functions as F

from .common import percent, ratio, with_reviews

NOTE = "只说明关联，不代表因果。"


def category(categoryid):
    return lambda: F.exists("categories", lambda c: c["categoryid"] == categoryid)


def column(name, value=None):
    return lambda: F.col(name) if value is None else F.col(name) == value


def platform(name):
    """商店目录省略取值为 false 的字段：平台对象存在而没有这一项，就是不支持。"""
    return lambda: F.when(F.col("platforms").isNotNull(), F.coalesce(F.col(f"platforms.{name}"), F.lit(False)))


# key：label、有该功能的判断。判断结果为 null 的游戏不计入该项。顺序同 api.md 5.5 的表。
# 判断写成函数，用到时才建 Spark 列：导入模块时还没有 SparkSession。
FEATURES = {
    "supports_zh": ("支持简中", column("supports_zh")),
    "deck_verified": ("Steam Deck 已验证", column("deck_compatibility", 3)),
    "mac": ("Mac", platform("mac")),
    "linux": ("Linux", platform("steamos_linux")),
    "early_access": ("抢先体验", column("is_early_access")),
    "achievements": ("Steam 成就", category(22)),
    "cloud": ("Steam 云", category(23)),
    "controller": ("完全支持控制器", category(28)),
    "multiplayer": ("多人", category(1)),
    "remote_play_together": ("远程同乐", category(44)),
    "trading_cards": ("Steam 集换式卡牌", category(29)),
}


def compute(tables):
    paid = with_reviews(tables, "is_free", "supports_zh", "deck_compatibility", "platforms",
                        "is_early_access", "categories").where(~F.col("is_free"))
    flags = paid.select("review_count", *[test().alias(key) for key, (_, test) in FEATURES.items()])
    columns = [F.count("*").alias("n")]
    for key in FEATURES:
        for side, test in (("with", F.col(key)), ("without", ~F.col(key))):
            columns += [F.count_if(test).alias(f"{key}_n_{side}"),
                        F.expr(f"percentile(CASE WHEN {'' if side == 'with' else 'NOT '}`{key}` "
                               f"THEN CAST(review_count AS DOUBLE) END, 0.5)").alias(f"{key}_{side}")]
    row = flags.agg(*columns).first()

    main, side = [], []
    for order, (key, (label, _)) in enumerate(FEATURES.items()):
        with_, without = row[f"{key}_with"], row[f"{key}_without"]
        n_with, n_without = row[f"{key}_n_with"], row[f"{key}_n_without"]
        value = with_ / without if with_ is not None and without else None
        main.append((order, {"key": key, "label": label, "median_with": with_, "median_without": without,
                             "ratio": value, "n_with": n_with, "n_without": n_without}))
        side.append({"key": key, "label": label, "adoption": ratio(n_with, n_with + n_without),
                     "n_with": n_with, "n_known": n_with + n_without})
    main.sort(key=lambda item: ((1, 0) if item[1]["ratio"] is None else (0, -item[1]["ratio"]), item[0]))
    main = [feature for _, feature in main]
    keys = {feature["key"]: i for i, feature in enumerate(main)}
    side.sort(key=lambda feature: keys[feature["key"]])
    return {
        "main": {"n": row["n"], "features": main, "note": NOTE},
        "side": {"n": row["n"], "features": side, "note": None},
        "conclusion": conclusion(main, side),
    }


def times(value):
    return f"{value:.1f} 倍"


def conclusion(main, side):
    """模板见 contracts/api.md 5.5。"""
    ranked = [f for f in main if f["ratio"] is not None]
    if not ranked:
        return "没有能比较评测数中位数的功能。只说明关联，不代表因果。"
    adoption = {f["key"]: f["adoption"] for f in side}
    top = ranked[0]
    text = (f"付费游戏里，有{top['label']}的游戏评测数中位数是没有的 {times(top['ratio'])}，"
            f"关联最强，采用率为 {percent(adoption[top['key']])}")
    if len(ranked) > 1:
        last = ranked[-1]
        text += f"；{last['label']}只有 {times(last['ratio'])}"
    return text + "。只说明关联，不代表因果。"
