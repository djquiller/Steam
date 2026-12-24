"""SteamSpy 字段和离线回放适配器。正式采集由 fronkon 导入固定整表。"""

import re

from .catalog import project
from ..core.sources import Page, Source


FIELDS = {"appid": int, "positive": int, "negative": int, "ccu": int, "average_forever": int,
          "average_2weeks": int, "owners": str}


def sanitize(body):
    if body == []:
        return []
    if not isinstance(body, dict) or not body:
        raise ValueError("SteamSpy 响应不是应用列表")
    result = {}
    for key, value in body.items():
        item = project(value, FIELDS)
        if str(item["appid"]) != key or item["appid"] <= 0:
            raise ValueError("SteamSpy 应用编号无效")
        result[key] = item
    return result


def parse(body):
    rows = []
    if body == []:
        return Page([])
    for item in body.values():
        match = re.fullmatch(r"([0-9,]+)\s*\.\.\s*([0-9,]+)", item["owners"])
        if not match:
            raise ValueError("SteamSpy 拥有者区间无效")
        low, high = (int(s.replace(",", "")) for s in match.groups())
        if low > high or any(item[key] < 0 for key in FIELDS if key != "owners"):
            raise ValueError("SteamSpy 估计值无效")
        rows.append(dict(item, owners_low=low, owners_high=high, owners_mid=(low + high) / 2))
    return Page(rows)


STEAMSPY = Source("steamspy", "steamspy.com",
                  lambda cursor: f"/api.php?request=all&page={int(cursor or 0)}", sanitize, parse)
