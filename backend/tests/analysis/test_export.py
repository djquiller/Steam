"""离线大屏导出的外部行为：单个 HTML 不依赖后端和网络，内嵌接口的应答与只读 API 相同，10 个 Tab 都能画出并截图。"""

import json
import struct

import pytest
from playwright.sync_api import sync_playwright

from backend.api.export import build, capture

# 页面会发出的请求：各代号、搜索（含翻页、按 appid、按标签、首尾空白）和单款推荐。
PATHS = ["overview", "supply", "recommender", "recommender/search?q=", "recommender/search?q=&offset=20",
         "recommender/search?q=%E5%B0%84%E5%87%BB", "recommender/search?q=%20%20SIMULATOR%20",
         "recommender/search?q=2583300", "recommender/search?q=of%20the&offset=20",
         "recommender/search?q=%E4%B8%8D%E5%AD%98%E5%9C%A8%E7%9A%84%E6%B8%B8%E6%88%8F",
         "recommender/games/3164500"]


@pytest.fixture(scope="module")
def offline(analysis, tmp_path_factory):
    data, _ = analysis
    path = tmp_path_factory.mktemp("export") / "dashboard.html"
    path.write_text(build(data), encoding="utf-8")
    return path


def test_page_is_self_contained(offline):
    html = offline.read_text(encoding="utf-8")
    assert "<script src=" not in html
    assert "window.OFFLINE_DATA = " in html and "window.OFFLINE_API" in html


def test_offline_answers_match_api(offline, api):
    with sync_playwright() as p:
        browser = p.chromium.launch()
        try:
            page = browser.new_page()
            page.route("**/*", lambda route: route.continue_() if route.request.url.startswith("file:") else route.abort())
            page.goto(offline.as_uri())
            answer = "path => window.OFFLINE_API(path).then(b => b, e => ({error: e.message}))"
            for path in PATHS:
                assert page.evaluate(answer, path) == api.get("/api/v1/" + path).json(), path
            missing = page.evaluate(answer, "recommender/games/1")
            assert missing == {"error": api.get("/api/v1/recommender/games/1").json()["message"]}
        finally:
            browser.close()


def test_captures_every_tab(offline, tmp_path):
    shots = capture(offline, tmp_path / "shots")
    assert [s.name for s in shots] == [f"{i:02d}-{key}.png" for i, key in enumerate(
        ["supply", "concentration", "opportunity", "features", "pricing", "discounts",
         "timing", "lifecycle", "curators", "recommender"], 1)]
    for shot in shots:
        head = shot.read_bytes()[:24]
        assert head[:8] == b"\x89PNG\r\n\x1a\n"
        assert struct.unpack(">II", head[16:24]) == (1920, 1080)


def test_refuses_incomplete_results(analysis, tmp_path):
    data, _ = analysis
    folder = tmp_path / "data"
    (folder / "results").mkdir(parents=True)
    (folder / "clean").mkdir()
    for name in ("clean/manifest.json",):
        source = data / name
        if source.is_file():
            (folder / name).write_bytes(source.read_bytes())
    index = json.loads((data / "results/analysis.json").read_bytes())
    del index["results"]["curators"]
    for entry in index["results"].values():
        (folder / "results" / entry["file"]).write_bytes((data / "results" / entry["file"]).read_bytes())
    (folder / "results/analysis.json").write_text(json.dumps(index), encoding="utf-8")
    with pytest.raises(RuntimeError, match="curators"):
        build(folder)
