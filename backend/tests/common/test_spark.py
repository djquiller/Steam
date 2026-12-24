import os
import tempfile
from importlib.metadata import version
from pathlib import Path

import pytest


def test_group_games_by_tag(spark):
    games = spark.createDataFrame(
        spark.sparkContext.parallelize([(1, "策略"), (2, "冒险"), (3, "策略")], 1), ["appid", "tag"]
    )

    counts = games.groupBy("tag").count().collect()

    assert {row.tag: row["count"] for row in counts} == {"策略": 2, "冒险": 1}


def test_python_udf_parquet_round_trip(spark, tmp_path):
    import pandas as pd
    from pyspark.sql import functions as F

    @F.udf("string")
    def display_name(appid):
        return f"游戏（{appid}）"

    output = tmp_path / "games"
    games = spark.range(1, 3, numPartitions=1).withColumnRenamed("id", "appid")
    games.withColumn("name", display_name("appid")).write.parquet(output.as_uri())

    expected = {1: "游戏（1）", 2: "游戏（2）"}
    rows = spark.read.parquet(output.as_uri()).collect()
    assert {r.appid: r.name for r in rows} == expected
    # 同一份 Spark 产物也要能交给本地分析工具读取。
    frame = pd.read_parquet(output, engine="pyarrow")
    assert frame.set_index("appid")["name"].to_dict() == expected


def test_graphframes_pagerank_and_components(spark):
    from graphframes import GraphFrame

    # 两组互不相连的发行商。无向合作关系用双向边表示。
    vertices = spark.range(1, 6, numPartitions=1)
    edges = spark.sql("""
        SELECT CAST(a AS BIGINT) AS src, CAST(b AS BIGINT) AS dst
        FROM VALUES (1,2), (2,1), (2,3), (3,2), (4,5), (5,4) AS t(a,b)
    """).coalesce(1)
    graph = GraphFrame(vertices, edges)
    ranked = graph.pageRank(resetProbability=0.15, maxIter=20)
    try:
        scores = {r.id: r.pagerank for r in ranked.vertices.collect()}
        assert scores[2] > scores[1] > 0
        assert scores[1] == pytest.approx(scores[3])
    finally:
        ranked.unpersist()

    components = graph.connectedComponents(
        algorithm="two_phase", checkpointInterval=1, broadcastThreshold=-1
    )
    try:
        groups = {r.id: r.component for r in components.collect()}
        assert groups[1] == groups[2] == groups[3]
        assert groups[4] == groups[5] != groups[1]
    finally:
        components.unpersist()


def test_spark_uses_local_graphframes_jars_only(spark):
    conf = spark.sparkContext.getConf()
    # 不联网解析 Maven，也不经 spark.jars 复制到 userFiles，driver 直接引用校验过的缓存 jar。
    assert not conf.get("spark.jars.packages")
    assert not conf.get("spark.jars")
    cache = Path(__file__).resolve().parents[3] / "data/cache/graphframes"
    release = version("graphframes-py")
    expected = {
        cache / f"{artifact}-{release}.jar"
        for artifact in ("graphframes-spark3_2.12", "graphframes-graphx-spark3_2.12")
    }
    actual = conf.get("spark.driver.extraClassPath").split(os.pathsep)
    assert {Path(path) for path in actual} == expected


def test_als_implicit_feedback_produces_item_factors(spark):
    import numpy as np
    from pyspark.ml.recommendation import ALS

    # 覆盖推荐、信息性和不推荐三种反馈。小样本只检查因子和预测的结构与有限性。
    feedback = spark.sql("""
        SELECT curator, appid, CAST(score AS FLOAT) AS score
        FROM VALUES (1,10,1), (1,20,0.3), (2,10,-1), (2,30,1), (3,20,1), (3,30,0.3)
        AS t(curator, appid, score)
    """).coalesce(1)
    model = ALS(
        userCol="curator", itemCol="appid", ratingCol="score", implicitPrefs=True,
        rank=2, maxIter=2, seed=42, numUserBlocks=1, numItemBlocks=1,
    ).fit(feedback)
    try:
        factors = {r.id: r.features for r in model.itemFactors.collect()}
        assert set(factors) == {10, 20, 30}
        vectors = np.asarray(list(factors.values()))
        assert vectors.shape == (3, 2) and np.isfinite(vectors).all()
        predictions = model.transform(feedback).select("prediction").collect()
        assert len(predictions) == 6 and np.isfinite([r.prediction for r in predictions]).all()
    finally:
        model.userFactors.unpersist()
        model.itemFactors.unpersist()


def test_pytest_and_spark_share_process_directory(spark, runtime, tmp_path):
    base = Path(__file__).resolve().parents[3] / "data/tmp"
    assert runtime.temp.parent == base
    assert Path(tempfile.gettempdir()) == runtime.temp
    assert tmp_path.is_relative_to(runtime.temp)
    assert runtime.data == runtime.temp

    # Hadoop 会把 file:/// 规范化为 file:/。
    prefix = runtime.temp.as_uri().replace("file:///", "file:/") + "/"
    for uri in (
        spark.conf.get("spark.sql.warehouse.dir"),
        spark.sparkContext.getCheckpointDir(),
    ):
        assert uri.replace("file:///", "file:/").startswith(prefix)
