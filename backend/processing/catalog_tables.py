"""目录价格、评测和游戏基础表共享同一份已发售游戏，并用游戏详情补充缺失信息。"""

from pyspark.sql import functions as F

from ..crawler.providers.details import DETAILS
from .games import games, released

KEY = ["appid", "source", "round_id", "requested_at"]


def _yuan(cents):
    return (cents.cast("decimal(20,0)") / 100).cast("decimal(20,2)")


def _end(seconds):
    return F.date_format(F.timestamp_seconds(seconds), "yyyy-MM-dd'T'HH:mm:ss'Z'")


def _discount(percent):
    return F.coalesce(percent, F.lit(0)) / 100


def _prices(items):
    buy = F.col("best_purchase_option")
    original = F.when(F.col("is_free"), 0).otherwise(
        F.coalesce(buy.original_price_in_cents, buy.final_price_in_cents))
    return items.select(
        *KEY, _yuan(original).alias("original_price"),
        _yuan(buy.final_price_in_cents).alias("final_price"),
        _discount(buy.discount_pct).alias("discount"),
        _end(F.array_min(buy.active_discounts.discount_end_date)).alias("discount_end"),
    )


def _reviews(items):
    total = F.col("reviews.summary_filtered")
    zh = F.col("reviews.summary_language_specific")
    return items.select(
        *KEY, total.review_count.alias("review_count"),
        F.when(total.review_count != 0, total.percent_positive / 100).alias("positive_rate"),
        total.review_score.alias("review_score"),
        F.when(zh.review_count >= 200, zh.review_count).alias("zh_review_count"),
        F.when(zh.review_count >= 200, zh.percent_positive / 100).alias("zh_positive_rate"),
    )


def supplement(raw, catalog, write):
    """按游戏编号补充目录缺失的公司、平台信息，并记录两处不一致的游戏。"""
    if "steam_appdetails" not in raw.counts:
        return catalog

    # 详情的采集业务键就是 appid，同轮重复页已由账本取最后一次成功的结果。
    details = raw.records("steam_appdetails", dict(DETAILS, appid=int, success=bool))
    details = details.where("success").select("appid", F.struct("developers", "publishers", "platforms").alias("detail"))
    rows = catalog.join(details, "appid", "left")

    def companies(key):
        listed = F.col("basic_info." + key)
        extra = F.transform(F.col("detail." + key), lambda name: F.struct(name.alias("name")))
        return F.when(F.exists(listed, lambda x: F.trim(x["name"]) != ""), listed).otherwise(extra).alias(key)

    platform = F.col("detail.platforms")
    def compare(key):
        def normalized(names):
            return F.array_sort(F.array_distinct(F.transform(names, lambda name: F.lower(
                F.trim(F.regexp_replace(name, r"(?U)\s+", " "))))))

        listed = normalized(F.col(f"basic_info.{key}.name"))
        extra = normalized(F.col("detail." + key))
        return F.when((F.size(listed) > 0) & (F.size(extra) > 0), listed != extra).alias(key + "_differ")

    checks = rows.where("detail IS NOT NULL").select(
        "appid", "round_id", "requested_at", compare("developers"), compare("publishers"),
        F.when(F.col("platforms").isNotNull() & platform.isNotNull(),
               F.exists(F.array(*[
                   F.coalesce(F.col("platforms." + a), F.lit(False)) != F.coalesce(platform[b], F.lit(False))
                   for a, b in (("windows", "windows"), ("mac", "mac"), ("steamos_linux", "linux"))
               ]), lambda flag: flag)).alias("platforms_differ"))
    write("detail_checks", checks)

    fallback = F.when(platform.isNotNull(), F.struct(
        platform.windows.alias("windows"), platform.mac.alias("mac"), platform.linux.alias("steamos_linux"),
        F.lit(None).cast("long").alias("steam_deck_compat_category")))
    return (rows.withColumn("basic_info", F.struct(companies("developers"), companies("publishers")))
            .withColumn("platforms", F.coalesce("platforms", fallback)).drop("detail"))


def write_catalog(raw, items, tables, write):
    catalog = released(items).persist()
    try:
        write("reviews", _reviews(catalog))
        write("prices", _prices(catalog))
        enriched = supplement(raw, catalog, write)
        if raw.imported:
            # 英文名与估算值取自同一份已清洗的固定版本，避免再次解压整表。
            names = tables["steamspy"].select("appid", "name_en")
            enriched = enriched.join(names, "appid", "left")
        else:
            enriched = enriched.withColumn("name_en", F.lit(None).cast("string"))
        write("games", games(enriched, raw.dictionary()))
    finally:
        catalog.unpersist()
