"""简体中文商店目录。保留商店的原始单位和缺失字段，清洗时再判断是否已发售。"""

import json
import re
from urllib.parse import urlencode

from ..core.sources import API, Page, ParseError, Source

PAGE_SIZE = 1000


def store_request():
    return {
        "context": {"language": "schinese", "elanguage": 6, "country_code": "CN"},
        "data_request": {
            "include_basic_info": True, "include_release": True,
            "include_best_purchase_option": True, "include_tag_count": 20,
            "include_categories": True, "include_platforms": True,
            "include_supported_languages": True, "include_reviews": True,
        },
    }


def store_path(endpoint, **options):
    payload = {**store_request(), **options}
    params = urlencode({"input_json": json.dumps(payload, separators=(",", ":"))})
    return f"/{endpoint}/v1/?" + params


def catalog_path(cursor: str | None) -> str:
    query = {
        "start": int(cursor or 0), "count": PAGE_SIZE,
        # 固定按商店条目 ID 升序，默认顺序在不同请求之间会变化。
        "sort": 2, "filters": {"type_filters": {"include_games": True}},
    }
    return store_path("IStoreQueryService/Query", query_name="market_catalog", query=query)


# 开发商和发行商与短描述在同一个字段组。只保留公开名称，不保留描述、链接或群组账号。
SUMMARY = {"review_count": int, "percent_positive": int, "review_score": int}
ITEM = {
    "id": int, "appid": int, "success": int, "visible": bool, "name": str, "type": int,
    "content_descriptorids": [int],
    "is_free": bool, "is_coming_soon": bool, "is_early_access": bool,
    "basic_info": {"developers": [{"name": str}], "publishers": [{"name": str}]},
    "release": {
        "steam_release_date": int, "original_steam_release_date": int,
        "original_release_date": int, "is_coming_soon": bool, "coming_soon_display": str,
        "is_early_access": bool, "release_from_early_access_date": int, "is_preorder": bool,
    },
    "best_purchase_option": {
        "final_price_in_cents": str, "original_price_in_cents": str, "discount_pct": int,
        "price_before_bundle_discount": str, "bundle_discount_pct": int,
        "combined_discount_pct": int, "active_discounts": [{"discount_end_date": int}],
    },
    "tags": [{"tagid": int, "weight": int}],
    "categories": {
        "supported_player_categoryids": [int], "feature_categoryids": [int],
        "controller_categoryids": [int],
    },
    "platforms": {"windows": bool, "mac": bool, "steamos_linux": bool,
                  "steam_deck_compat_category": int},
    "supported_languages": [{
        "elanguage": int, "eadditionallanguage": int, "supported": bool,
        "full_audio": bool, "subtitles": bool,
    }],
    "reviews": {
        "summary_filtered": SUMMARY, "summary_unfiltered": SUMMARY,
        "summary_language_specific": SUMMARY, "counts_all_purchases": bool,
    },
}
METADATA = {"start": int, "count": int, "total_matching_records": int}
PRIVATE_TEXT = re.compile(
    r"7656119\d{10}|https?://\S+|steamcommunity\.com/\S+|[\w.%+-]+@[\w.-]+\.\w+|"
    r"\b(?:\d{1,3}\.){3}\d{1,3}\b|(?:sessionid|webapi_token|access_token|browserid|"
    r"steamLoginSecure|steamCountry|authorization|cookie)\s*[:=]\s*\S+",
    re.IGNORECASE,
)


def project(value, allowed):
    """按嵌套白名单选取可选字段，拒绝字段变成其他类型或夹带嵌套对象。"""
    if isinstance(allowed, dict) and isinstance(value, dict):
        return {k: project(value[k], rule) for k, rule in allowed.items() if k in value}
    if isinstance(allowed, list) and isinstance(value, list):
        return [project(entry, allowed[0]) for entry in value]
    if type(value) is not allowed:
        raise ParseError("字段类型变化")
    if allowed is str:
        return PRIVATE_TEXT.sub("REDACTED", value)
    return value


def sanitize_catalog(body: dict) -> dict:
    response = body["response"]
    return {"response": {
        "metadata": project(response["metadata"], METADATA),
        "store_items": project(response["store_items"], [ITEM]),
    }}


def validate_items(rows):
    for row in rows:
        if row["appid"] <= 0 or row["id"] <= 0:
            raise ValueError("目录条目标识无效")
        if row["success"] == 1:
            if not {"name", "type"} <= row.keys():
                raise ValueError("商店条目缺少名称或类型")
        elif row["visible"] is not False:
            raise ValueError("商店条目状态异常")


def parse_catalog(body: dict) -> Page:
    response = body["response"]
    meta = response["metadata"]
    rows = response["store_items"]
    start, count, total = meta["start"], meta["count"], meta["total_matching_records"]
    if start < 0 or not 0 < count <= PAGE_SIZE or count != len(rows) or start + count > total:
        raise ValueError("目录分页信息与条目数不符")
    validate_items(rows)
    # 不可见条目仍占一个分页位置。别名可能指向相同 appid，按去重前的页长推进。
    end = start + count
    return Page(rows, cursor=str(end) if end < total else None, offset=start, progress=end / total)


CATALOG = Source("steam_catalog", API, catalog_path, sanitize_catalog, parse_catalog)
