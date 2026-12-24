"""全市场目录的静态游戏版本。"""

import json

from pyspark.sql import Window, functions as F

from ..common.clock import STEAM_ZONE


def beijing_date(timestamp):
    return F.to_date(F.from_utc_timestamp(timestamp, "+08:00"))


def released(items):
    release = F.col("release")
    return items.where(
        (F.col("success") == 1) & (F.col("type") == 0)
        & ~F.coalesce(release.is_coming_soon, "is_coming_soon", F.lit(False))
        & ~F.coalesce(release.is_preorder, F.lit(False))
        & (release.steam_release_date.isNull()
           | (release.steam_release_date <= F.unix_seconds(F.to_timestamp("requested_at"))))
    )


def _companies(catalog):
    """同轮跨两个角色按游戏投票，同一款游戏的同一写法只有一票。"""
    def names(role):
        cleaned = F.transform(
            F.col(f"basic_info.{role}"),
            lambda entry: F.trim(F.regexp_replace(entry["name"], r"(?U)\s+", " ")),
        )
        return F.filter(F.coalesce(cleaned, F.array()), lambda name: name != "")

    roles = catalog.select("round_id", "appid", names("developers").alias("dev"),
                           names("publishers").alias("pub"))
    votes = roles.withColumn("spelling", F.explode(F.array_union("dev", "pub")))
    by_name = Window.partitionBy("round_id", F.lower("spelling"))
    by_spelling = Window.partitionBy("round_id", "spelling")
    winners = (votes.withColumn("votes", F.count("*").over(by_spelling))
               .withColumn("winner", F.first("spelling").over(
                   by_name.orderBy(F.desc("votes"), "spelling"))))

    def companies(role):
        value = F.when(F.array_contains(role, F.col("spelling")), F.col("winner"))
        return F.sort_array(F.collect_set(value))

    return winners.groupBy("round_id", "appid").agg(
        companies("dev").alias("developers"), companies("pub").alias("publishers")
    )


def _lookup(names):
    # 字典只有数百条，常量映射不需要对每款游戏的每个标签展开再分组。
    mapping = F.from_json(F.lit(json.dumps(names, ensure_ascii=False)), "map<string,string>")
    return lambda key: mapping[key.cast("string")]


def _tags(names):
    lookup = _lookup(names)
    keys = F.transform(F.coalesce(F.col("tags"), F.array()), lambda tag: F.struct(
        (-tag.weight).alias("order"), tag.tagid.alias("tagid")
    ))
    return F.transform(F.sort_array(keys), lambda key: F.struct(
        key.tagid.alias("tagid"), (-key.order).alias("weight"), lookup(key.tagid).alias("name")
    ))


def _categories(names):
    lookup = _lookup(names)
    groups = ("supported_player_categoryids", "feature_categoryids", "controller_categoryids")
    ids = F.concat(*(F.coalesce(F.col("categories." + key), F.array()) for key in groups))
    return F.transform(F.sort_array(F.array_distinct(ids)), lambda key: F.struct(
        key.alias("categoryid"), lookup(key).alias("name")
    ))


def games(catalog, dictionary):
    level = F.col("platforms.steam_deck_compat_category")
    snapshots = (catalog.withColumn("date", beijing_date("requested_at"))
                 .join(_companies(catalog), ["round_id", "appid"], "left"))
    name = F.regexp_replace("name", r"(?U)^\s+|\s+$", "")
    fallback = F.format_string("未知游戏（%d）", "appid")
    release = F.least(
        F.nullif("release.steam_release_date", F.lit(0)),
        F.nullif("release.original_steam_release_date", F.lit(0)),
    )
    languages = F.sort_array(F.col("supported_languages"))
    zh = F.exists(languages, lambda lang:
                  (lang.elanguage == 6) & (lang.supported | lang.full_audio | lang.subtitles))
    rows = snapshots.select(
        "appid", "round_id", "requested_at", "date",
        F.when(name != "", name).otherwise(F.coalesce("name_en", fallback)).alias("name"),
        "name_en",
        F.coalesce("developers", F.array()).alias("developers"),
        F.coalesce("publishers", F.array()).alias("publishers"),
        F.to_date(F.from_utc_timestamp(F.timestamp_seconds(release), STEAM_ZONE)).alias("release_date"),
        F.coalesce("is_free", F.lit(False)).alias("is_free"),
        F.coalesce("release.is_early_access", "is_early_access", F.lit(False)).alias("is_early_access"),
        F.col("platforms").dropFields("steam_deck_compat_category").alias("platforms"),
        level.alias("deck_compatibility"),
        languages.alias("supported_languages"),
        F.when(languages.isNotNull(), F.coalesce(zh, F.lit(False))).alias("supports_zh"),
        _tags(dictionary["tag"]).alias("tags"),
        _categories(dictionary["category"]).alias("categories"),
    )
    return rows
