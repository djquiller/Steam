"""各模块共用的时区和 UTC 时间格式。"""

from datetime import UTC, datetime, timedelta, timezone

BEIJING = timezone(timedelta(hours=8))
# Steam 商店页面按太平洋时间显示发售日期，含夏令时。
STEAM_ZONE = "America/Los_Angeles"


def utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
