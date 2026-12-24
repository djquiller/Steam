"""⑩ 相似推荐，口径见规格「⑩ 相似推荐」和 contracts/api.md 5.11–5.13。

候选范围是 games 表里至少被一个鉴赏家推荐过的游戏：协同过滤只能给这些游戏算出向量。
追踪池每款游戏与全部候选两两算相似度，由 Spark 按候选分区并行计算，每个分区只交回各自的前若干名。
"""

import math
import sys

import numpy as np
from pyspark import cloudpickle
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from .common import percent, primary_tag

# 分区函数连同本模块按值传给 Spark 的 Python 工作进程，工作进程不必能导入项目代码。
cloudpickle.register_pickle_by_value(sys.modules[__name__])

GAMES = "recommender_games"  # 搜索和单款推荐读的附带文件
WEIGHTS = [i / 10 for i in range(11)]  # 内容相似度的权重候选，协同过滤取 1 减它
KS = [5, 10, 20]
TUNE_K = 10
SHORTLIST = 30  # 先按相似度取前 30 个候选，再重排
SHOWN = 10
DIGITS = 10  # 相似度保留 10 位小数后比较，数学上相等的值不因浮点误差分出先后
Z = 1.96  # Wilson 下界的置信水平 95%
# ALS 参数在调参的一半上比较几组后选定，见规格「⑩ 相似推荐」。分块数固定，结果不随 CPU 核数变化。
ALS_PARAMS = {"rank": 64, "maxIter": 10, "regParam": 0.1, "alpha": 10.0, "seed": 20261223,
              "numUserBlocks": 4, "numItemBlocks": 4}
CHUNK = 1024
SHIFT = 1 << 25  # 排序键里 appid 占的位数，appid 都小于 2^25
METHODS = [("content", "纯内容"), ("cf", "纯协同"), ("hybrid", "混合")]
NOTE = "以 Steam「更多类似」为参照；appid ÷ 10 取整为偶数的一半调权重，为奇数的一半报告召回率。"


def wilson(rate, count):
    """好评率的 Wilson 下界，同时反映好评率和评测数；没有评测时为 0。"""
    if not count or rate is None:
        return 0.0
    z2 = Z * Z
    centre = rate + z2 / (2 * count)
    spread = Z * math.sqrt(rate * (1 - rate) / count + z2 / (4 * count * count))
    return (centre - spread) / (1 + z2 / count)


def unit(matrix):
    norms = np.linalg.norm(matrix, axis=1, keepdims=True)
    return np.divide(matrix, norms, out=np.zeros_like(matrix), where=norms > 0)


def quantize(scores):
    return np.rint(scores * 10 ** DIGITS).astype(np.int64)


def factors(tables):
    """鉴赏家当作用户、推荐当作隐式反馈，用 MLlib ALS 训练，返回游戏向量。"""
    ratings = (tables["curator_reviews"].where(F.col("attitude") == "recommended")
               .join(tables["games"].select("appid"), "appid")
               .select(F.col("curator_id").cast("int").alias("user"), F.col("appid").cast("int").alias("item"),
                       F.lit(1.0).alias("rating")))
    model = ALS(implicitPrefs=True, userCol="user", itemCol="item", ratingCol="rating",
                coldStartStrategy="drop", **ALS_PARAMS).fit(ratings)
    return model.itemFactors.select(F.col("id").cast("long").alias("appid"), "features")


def score_partition(broadcast):
    """每个分区：追踪池 × 本分区候选的相似度，按权重各留每款追踪池游戏的前 SHORTLIST 名。

    交回 (权重序号, 追踪池行号) → [排序键]。排序键 = (1 − 相似度) 量化后乘 SHIFT 加 appid，
    越小越靠前，同相似度时 appid 小的在前；键互不相同，所以取前若干名的结果是确定的。
    """
    def run(rows):
        pool_ids, content, cf, tag_index = broadcast.value
        best = [None] * len(WEIGHTS)
        rows = iter(rows)
        while True:
            chunk = [row for _, row in zip(range(CHUNK), rows)]
            if not chunk:
                break
            ids = np.array([row["appid"] for row in chunk], dtype=np.int64)
            tags = np.zeros((len(chunk), content.shape[1]))
            for i, row in enumerate(chunk):
                for tagid, weight in row["tags"]:
                    tags[i, tag_index[tagid]] = weight
            content_scores = content @ unit(tags).T
            cf_scores = cf @ unit(np.array([row["features"] for row in chunk], dtype=np.float64)).T
            same = pool_ids[:, None] == ids[None, :]
            for w, weight in enumerate(WEIGHTS):
                keys = (quantize(1 - (weight * content_scores + (1 - weight) * cf_scores)) * SHIFT + ids[None, :])
                keys[same] = np.iinfo(np.int64).max
                if best[w] is not None:
                    keys = np.concatenate([best[w], keys], axis=1)
                if keys.shape[1] > SHORTLIST:
                    keys = np.partition(keys, SHORTLIST - 1, axis=1)[:, :SHORTLIST]
                best[w] = keys
        for w, keys in enumerate(best):
            if keys is None:
                continue
            for row, values in enumerate(keys):
                yield (w, row), values[values != np.iinfo(np.int64).max].tolist()
    return run


def merge(a, b):
    return sorted(a + b)[:SHORTLIST]


def compute(tables):
    spark = tables["games"].sparkSession
    games = (tables["games"].select("appid", "name", "name_en", "is_free", "tags", primary_tag().alias("primary"))
             .join(tables["reviews"].select("appid", "review_count", "positive_rate"), "appid")
             .join(tables["prices"].select("appid", "original_price"), "appid"))
    vectors = factors(tables)
    candidates = (games.join(vectors, "appid")
                  .select("appid", F.transform("tags", lambda t: F.array(t["tagid"], t["weight"])).alias("tags"),
                          "features").cache())
    pool = games.join(tables["pool"], "appid").join(vectors, "appid", "left").collect()
    pool.sort(key=lambda r: (-r["review_count"], r["appid"]))
    tag_ids = sorted(r["tagid"] for r in games.select(F.explode("tags.tagid").alias("tagid")).distinct().collect())
    tag_index = {tagid: i for i, tagid in enumerate(tag_ids)}
    pool_ids = np.array([r["appid"] for r in pool], dtype=np.int64)
    content = np.zeros((len(pool), len(tag_ids)))
    for i, r in enumerate(pool):
        for t in r["tags"]:
            content[i, tag_index[t["tagid"]]] = t["weight"]
    rank = ALS_PARAMS["rank"]
    cf = np.array([r["features"] if r["features"] is not None else [0.0] * rank for r in pool], dtype=np.float64)
    shared = spark.sparkContext.broadcast((pool_ids, unit(content), unit(cf), tag_index))
    shortlists = dict(candidates.rdd.mapPartitions(score_partition(shared)).reduceByKey(merge).collect())
    shared.unpersist()
    n_candidates = candidates.count()
    candidates.unpersist()

    keep = sorted({key % SHIFT for keys in shortlists.values() for key in keys})
    listed = spark.createDataFrame([(appid,) for appid in keep], "appid long")
    info = {r["appid"]: r for r in games.join(listed, "appid").collect()}
    quality = {appid: wilson(r["positive_rate"], r["review_count"]) for appid, r in info.items()}

    def ranked(w, row):
        """重排：相似度 × 好评率的 Wilson 下界，降序，同值按 appid 升序。返回 [(appid, 相似度)]。"""
        items = [(key % SHIFT, 1 - (key // SHIFT) / 10 ** DIGITS) for key in shortlists.get((w, row), [])]
        return sorted(items, key=lambda item: (-item[1] * quality[item[0]], item[0]))

    morelike = reference(tables)
    halves = {0: [], 1: []}  # Steam 的 appid 几乎都是 10 的倍数，按 appid ÷ 10 取整的奇偶分两半
    for row, r in enumerate(pool):
        if morelike.get(r["appid"]):
            halves[r["appid"] // 10 % 2].append(row)

    def recall(w, rows, k):
        if not rows:
            return None
        total = 0.0
        for row in rows:
            truth = morelike[pool[row]["appid"]]
            total += sum(appid in truth for appid, _ in ranked(w, row)[:k]) / len(truth)
        return total / len(rows)

    tuning = [recall(w, halves[0], TUNE_K) or 0.0 for w in range(len(WEIGHTS))]
    best = max(range(len(WEIGHTS)), key=lambda w: (tuning[w], w))  # 同值取内容权重较大的
    columns = {"content": len(WEIGHTS) - 1, "cf": 0, "hybrid": best}
    methods = [{"key": key, "label": label, "recall": [recall(columns[key], halves[1], k) for k in KS]}
               for key, label in METHODS]

    def describe(r):
        tag = r["primary"]
        price = r["original_price"]
        return {"appid": r["appid"], "name": r["name"],
                "primary_tag": {"tagid": tag["tagid"], "name": tag["name"]} if tag else None,
                "is_free": r["is_free"], "original_price": float(price) if price is not None else None,
                "positive_rate": r["positive_rate"], "review_count": r["review_count"]}

    entries = []
    for row, r in enumerate(pool):
        truth = morelike.get(r["appid"], set())
        recommendations = [dict(describe(info[appid]), rank=i + 1, similarity=round(similarity, DIGITS),
                                in_morelike=appid in truth)
                           for i, (appid, similarity) in enumerate(ranked(best, row)[:SHOWN])]
        entries.append(dict(describe(r), name_en=r["name_en"], recommendations=recommendations))

    data = {
        "default_game": {"appid": pool[0]["appid"], "name": pool[0]["name"]} if pool else None,
        "pool": len(pool),
        "candidates": n_candidates,
        "weights": {"content": WEIGHTS[best], "cf": round(1 - WEIGHTS[best], 1)},
        "evaluation": {"n": len(halves[1]), "ks": KS, "methods": methods, "note": NOTE},
    }
    data["conclusion"] = conclusion(data)
    return data, {"games": entries}


def reference(tables):
    """「更多类似」：追踪池每款游戏的参照集合，只含 games 表里的游戏，去重，不含它自己。"""
    rows = (tables["similar"].join(tables["games"].select(F.col("appid").alias("similar_appid")), "similar_appid")
            .where(F.col("appid") != F.col("similar_appid"))
            .groupBy("appid").agg(F.collect_set("similar_appid").alias("truth")).collect())
    return {r["appid"]: set(r["truth"]) for r in rows}


def conclusion(data):
    """模板见 contracts/api.md 5.11。"""
    evaluation = data["evaluation"]
    if not evaluation["n"]:
        return "报告的一半没有能参照「更多类似」的游戏，无法比较召回率。"
    at = KS.index(TUNE_K)
    recall = {m["key"]: m["recall"][at] for m in evaluation["methods"]}
    text = (f"按「更多类似」评估，混合方法（内容权重 {data['weights']['content']:.1f}）的召回率@{TUNE_K} 为 "
            f"{percent(recall['hybrid'])}，纯内容为 {percent(recall['content'])}，纯协同为 {percent(recall['cf'])}")
    if recall["hybrid"] >= max(recall["content"], recall["cf"]):
        return text + "，混合推荐最接近 Steam 的相似游戏，可以用来找竞品、挑捆绑包和联合促销的伙伴。"
    better = "纯内容" if recall["content"] >= recall["cf"] else "纯协同"
    return text + f"，混合在报告的一半上不如{better}，找竞品时可以同时参考「更多类似」。"
