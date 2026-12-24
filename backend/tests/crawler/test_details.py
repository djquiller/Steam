"""商店详情和公开数据集英文名从原始层到清洗表。"""

import asyncio
import json
from datetime import timedelta

import httpx

from backend.crawler.providers import fronkon
from backend.tests.crawler.test_fronkon import pin_sample

from backend.processing.cleaning import clean
from backend.crawler.providers.tags import TAGS
from backend.crawler.engine import Crawler, Replay
from backend.crawler.providers.catalog import CATALOG
from backend.crawler.providers.details import Details
from backend.crawler.core.sources import API, STORE
from backend.tests.helpers import SAMPLES
from backend.tests.crawler.test_pool import NOW, catalog, game


FOLDER = SAMPLES / "details"


def test_details_and_english_names(spark, tmp_path, monkeypatch):
    now = NOW

    def get(url):
        if url.endswith("robots.txt"):
            return httpx.Response(404)
        if "IStoreQueryService" in url:
            # 原始顺序相同，按权重排序后 9130 分别排第 3、第 4。
            def fields(weight):
                return dict(tags=[dict(tagid=9130, weight=weight), dict(tagid=9, weight=100),
                                  dict(tagid=1091588, weight=90), dict(tagid=19, weight=80)],
                            reviews={"summary_filtered": {"review_count": 1500, "percent_positive": 96,
                                                          "review_score": 9}})

            return catalog([game(570, 1500, basic_info={"developers": [{"name": "原开发商"}]}, **fields(85)),
                            game(730, 1500, name="另一个 Dota 游戏", **fields(75))])
        assert "appdetails" in url and "appids=570" in url
        return Replay(FOLDER / "details.json")(url)

    sources = [CATALOG, Details([570]).source()]
    with Crawler(tmp_path, sources=sources, get=get, now=lambda: now) as crawler:
        asyncio.run(crawler.step(API))
        for _ in range(2):
            asyncio.run(crawler.step(STORE))
            now += timedelta(seconds=2)
    tags = Replay(SAMPLES / "steam_tags/tags.json", SAMPLES / "steam_tags/categories.json")
    with Crawler(tmp_path, sources=[TAGS], get=tags, now=lambda: now) as crawler:
        for _ in range(2):
            now += timedelta(seconds=1)
            asyncio.run(crawler.step(API))
    content = (",".join(fronkon.COLUMNS) + "\n570, Dota 2 ,0 - 0,1,2,3,4,5\n"
               "730,Counter-Strike 2,0 - 0,1,2,3,4,5\n").encode()
    pin_sample(monkeypatch, content)
    fronkon.publish(tmp_path, tmp_path, iter([content]))
    tables = clean(spark, tmp_path).tables
    games = {g.appid: g for g in tables["games"].collect()}
    assert games[570].name_en == "Dota 2" and games[730].name_en == "Counter-Strike 2"
    assert games[570].developers == ["原开发商"] and games[570].publishers == ["Valve"]
    assert games[570].platforms.steamos_linux
    assert {t.tagid: t.name for t in games[570].tags}[9130] == "动漫色情"
    check = tables["detail_checks"].where("appid=570").first()
    assert check.developers_differ and check.publishers_differ is None


def test_details_sample():
    sample = json.loads((FOLDER / "details.json").read_bytes())
    assert set(sample) == {"status", "body"}
    assert set(sample["body"]["570"]["data"]) <= {"developers", "publishers", "platforms", "release_date"}
