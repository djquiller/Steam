"""目录以外各来源的清洗表：玩家估算、月度在线、月度评测、更新公告和推荐数据。"""

from pyspark.sql import Window, functions as F

from ..crawler.providers import fronkon
from ..crawler.providers.recommendations import GROUP, RATING
from ..crawler.providers.steamspy import FIELDS as SPY_FIELDS
from ..crawler.providers.updates import HISTOGRAM


def latest(frame, *keys):
    order = Window.partitionBy(*keys).orderBy(F.desc("requested_at"))
    return frame.withColumn("version", F.row_number().over(order)).where("version=1").drop("version")


def estimates(raw):
    if raw.imported:
        estimates = raw.read(fronkon.folder(raw.data) / "games.jsonl.gz", fronkon.FIELDS)
        bounds = F.split("owners", r" \.\. ")
        return (estimates.withColumn("owners_low", bounds[0].cast("long"))
                .withColumn("owners_high", bounds[1].cast("long"))
                .withColumn("owners_mid", (F.col("owners_low") + F.col("owners_high")) / 2)
                .withColumn("round_id", F.lit(raw.imported["revision"]))
                .withColumn("requested_at", F.lit(raw.imported["imported_at"]))
                .withColumn("source", F.lit("steamspy")))
    return raw.records("steamspy", dict(SPY_FIELDS, owners_low=int, owners_high=int, owners_mid=float))


def write_monthly_players(raw, write):
    history = raw.records("steamcharts", {
        "appid": int, "part": str, "status": str,
        "months": [{"month": str, "avg_players": float, "peak_players": int}],
    })
    keys = ["appid", "source", "round_id", "requested_at"]
    monthly = history.select(*keys, F.explode("months").alias("m")).select(*keys, "m.*")
    monthly = latest(monthly, "appid", "month")
    write("monthly_players", monthly.withColumn("date", F.to_date(F.concat("month", F.lit("-01")))))


def monthly(history):
    # 先把周桶拆成 7 个自然日，累加整数分子后再除，避免逐日取整或逐日舍入。
    keys = ["appid", "requested_at", "source", "round_id"]
    buckets = (history
               .select(*keys, (F.col("rollup_type") == "week").alias("from_weekly"),
                       F.explode("rollups").alias("bucket"))
               .withColumn("day", F.to_date(F.timestamp_seconds("bucket.date"))))
    dates = F.sequence("day", F.date_add("day", F.when(F.col("from_weekly"), 6).otherwise(0)))
    days = buckets.withColumn("day_in_bucket", F.explode(dates))
    divisor = F.when(F.col("from_weekly"), 7).otherwise(1)
    return (days.groupBy(*keys, "from_weekly", F.trunc("day_in_bucket", "month").alias("date"))
            .agg(F.sum("bucket.recommendations_up").alias("up"), F.sum("bucket.recommendations_down").alias("down"))
            .select(*keys, "date", F.date_format("date", "yyyy-MM").alias("month"), "from_weekly",
                    (F.col("up") / divisor).alias("positive"), (F.col("down") / divisor).alias("negative")))


def announcements(raw):
    """公告按游戏和公告编号去重。"""
    events = raw.records("steam_events", {"appid": int, "events": [{
        "gid": str, "published": int, "event_type": int, "title": str, "votes_up": int, "votes_down": int,
    }]})
    rows = events.select("appid", "source", "requested_at", "round_id", F.explode("events").alias("e"))
    category = (F.when(F.col("e.event_type") == 12, "minor").when(F.col("e.event_type") == 13, "regular")
                .when(F.col("e.event_type") == 14, "major").otherwise("other"))
    return latest(rows.select(
        "appid", "source", "requested_at", "round_id", "e.gid", "e.title", "e.votes_up", "e.votes_down",
        F.timestamp_seconds("e.published").alias("published_at"), category.alias("update_type")),
        "appid", "gid")


def write_updates(raw, write):
    if "steam_review_histogram" in raw.counts:
        history = raw.records("steam_review_histogram", dict(HISTOGRAM, appid=int))
        write("monthly_reviews", monthly(history))
    if "steam_events" in raw.counts:
        write("events", announcements(raw), "published_at")


def write_recommendations(raw, write):
    """官方「更多类似」保留原顺序；鉴赏家同一游戏只留最新态度。"""
    if "steam_morelike" in raw.counts:
        pages = raw.records("steam_morelike", {"appid": int, "matches": [int]})
        rows = pages.select("appid", "requested_at", "round_id", "source",
                            F.posexplode("matches").alias("position", "similar_appid"))
        write("similar", rows.withColumn("rank", F.col("position") + 1).drop("position"))

    if "steam_curators" not in raw.counts:
        return
    pages = raw.records("steam_curators", {
        "curator_id": int, "groups": [GROUP], "ratings": [RATING], "selected": [int],
    })
    # 仅保留本轮目录最终选中的鉴赏家，以及同轮采集的推荐。
    leaders = (pages.where("selected IS NOT NULL").orderBy(F.desc("requested_at"))
               .limit(1).select("round_id", F.posexplode("selected").alias("position", "curator_id")))
    groups = (pages.select("round_id", "requested_at", F.explode("groups").alias("g"))
              .select("round_id", "requested_at", "g.*").join(leaders, ["round_id", "curator_id"]))
    names = (groups.groupBy("curator_id", "position").agg(F.max_by("name", "requested_at").alias("name"),
                                                         F.max_by("followers", "requested_at").alias("followers")))
    ratings = (pages.select("curator_id", "source", "requested_at", "round_id", F.explode("ratings").alias("r"))
               .select("curator_id", "source", "requested_at", "round_id", "r.appid", "r.attitude",
                       F.to_date("r.review_date").alias("date")))
    priority = F.when(F.col("attitude") == "recommended", 0).when(F.col("attitude") == "informational", 1).otherwise(2)
    version = Window.partitionBy("curator_id", "appid").orderBy(F.desc("date"), priority, F.desc("requested_at"))
    current = ratings.withColumn("version", F.row_number().over(version)).where("version=1").drop("version")
    write("curator_reviews", current.join(F.broadcast(names.drop("position")), "curator_id"))
