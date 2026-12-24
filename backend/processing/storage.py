"""清洗表的物理分区、读写和异常值计数。按年存储的表保留原始日期列。"""

from pyspark.sql import Observation, functions as F

from .games import beijing_date

ANNUAL = {"monthly_players", "monthly_reviews", "events", "curator_reviews"}


def partition(name):
    return "year" if name in ANNUAL else "date"


def parts(root, name):
    return sorted((root / "clean" / name).glob(f"{partition(name)}=*/part-*.parquet"))


def save_table(root, name, frame):
    path = (root / "clean" / name).as_uri()
    key = partition(name)
    output = frame.withColumn("year", F.year("date")) if key == "year" else frame
    # 整表覆盖，避免残留旧轮次独有的分区。分区辅助列不暴露给调用方。
    (output.repartition(key).write.mode("overwrite")
     .option("partitionOverwriteMode", "static").partitionBy(key).parquet(path))
    return read_table(frame.sparkSession, root, name, frame.schema)


def read_table(spark, root, name, schema):
    path = (root / "clean" / name).as_uri()
    return spark.read.schema(schema).parquet(path).select(*schema.fieldNames())


def anomalies(table):
    """异常只计数，保留原记录供核对。"""
    c = F.col
    if table == "prices":
        return {
            "negative_price": (c("original_price") < 0) | (c("final_price") < 0),
            "above_original": c("final_price") > c("original_price"),
            "invalid_discount": ~c("discount").between(0, 1),
        }
    if table == "reviews":
        return {
            "negative_reviews": c("review_count") < 0,
            "zh_exceeds_total": c("zh_review_count") > c("review_count"),
            "invalid_rate": ~c("positive_rate").between(0, 1) | ~c("zh_positive_rate").between(0, 1),
        }
    return {}


def table_writer(root, result):
    def write(name, frame, time="requested_at"):
        if "date" not in frame.columns:
            frame = frame.withColumn("date", beijing_date(time))
        checks = anomalies(name)
        if checks:
            counts = Observation()
            frame = frame.observe(counts, *(
                F.count_if(condition).alias(rule) for rule, condition in checks.items()
            ))
        result.tables[name] = save_table(root, name, frame)
        result.anomalies[name] = counts.get if checks else {}

    return write
