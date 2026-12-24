"""标签、分类分别请求简体中文名称，共用一个轮次。"""

from .catalog import project
from ..core.sources import API, Page, Source


def dictionary_path(cursor):
    endpoint = "IStoreBrowseService/GetStoreCategories" if cursor else "IStoreService/GetTagList"
    return f"/{endpoint}/v1/?language=schinese"


def sanitize_dictionary(body):
    return project(body, {"response": {
        "tags": [{"tagid": int, "name": str}],
        "categories": [{"categoryid": int, "display_name": str}],
    }})


def parse_dictionary(body):
    response = body["response"]
    if "tags" in response:
        offset, cursor = 0, "1"
        rows = [{"kind": "tag", "id": t["tagid"], "name": t["name"]} for t in response["tags"]]
    else:
        offset, cursor = 1, None
        rows = [{"kind": "category", "id": c["categoryid"], "name": c["display_name"]}
                for c in response["categories"]]
    if any(r["id"] <= 0 or not r["name"].strip() for r in rows):
        raise ValueError("字典缺少有效的编号或名称")
    if len({r["id"] for r in rows}) != len(rows):
        raise ValueError("字典内编号重复")
    return Page(rows, cursor=cursor, offset=offset, progress=(offset + 1) / 2)


TAGS = Source("steam_tags", API, dictionary_path, sanitize_dictionary, parse_dictionary,
              key=("kind", "id"))
