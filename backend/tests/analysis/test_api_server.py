"""只读 API 的外部行为：未就绪、错误响应体、大屏页面，以及结果与清单不一致时拒绝启动。"""

import json
import shutil

import pytest

from backend.api.app import PAGE, create_app
from backend.tests.analysis.client import failure, fetch, serve
from contracts.tools.check import codes

# 带参数的两个接口用一个合法参数访问，其余接口路径就是代号。
PATHS = {"recommender-search": "/api/v1/recommender/search?q=steam",
         "recommender-game": "/api/v1/recommender/games/3164500"}  # 追踪池里的游戏


def test_every_endpoint_not_ready_without_results(tmp_path):
    with serve(create_app(tmp_path)) as client:
        for code in codes():
            body = fetch(client, code, PATHS.get(code))
            assert body["status"] == "not_ready"
            assert body["notice"] == "分析结果尚未生成，请先运行分析。"


def test_listed_results_ok_and_others_not_ready(api, analysis):
    _, index = analysis
    for code in codes():
        body = fetch(api, code, PATHS.get(code))
        ready = code in index["results"] or (code.startswith("recommender-") and "recommender" in index["results"])
        assert body["status"] == ("ok" if ready else "not_ready"), code
        if ready:
            assert body["generated_at"] == index["generated_at"]


def test_error_bodies(api):
    failure(api, "GET", "/api/v1/nothing", 404, "not_found")
    failure(api, "GET", "/api/v2/overview", 404, "not_found")
    failure(api, "POST", "/api/v1/overview", 405, "method_not_allowed")
    failure(api, "DELETE", "/api/v1/recommender/games/10", 405, "method_not_allowed")
    for appid in ("0", "-5", "abc", "12.5", "007"):
        body = failure(api, "GET", f"/api/v1/recommender/games/{appid}", 400, "bad_request")
        assert "appid" in body["message"]
    failure(api, "GET", "/api/v1/recommender/search?q=" + "a" * 101, 400, "bad_request")
    for offset in ("", "-1", "1.5", "abc", "1" * 10):
        body = failure(api, "GET", f"/api/v1/recommender/search?offset={offset}", 400, "bad_request")
        assert "offset" in body["message"]
    # 首尾空白不计入长度；未约定的查询参数忽略。
    assert fetch(api, "recommender-search", "/api/v1/recommender/search?q=%20" + "a" * 100 + "%20")
    assert fetch(api, "overview", "/api/v1/overview?unused=1")["status"] == "ok"


def test_serves_dashboard_page_at_root(tmp_path):
    # 大屏与接口同源：/ 返回页面原文，结果未生成时页面照常返回，接口为 not_ready。
    page = tmp_path / "page.html"
    page.write_text("<!DOCTYPE html><title>大屏</title>", encoding="utf-8")
    with serve(create_app(tmp_path, page)) as client:
        response = client.get("/")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/html")
        assert response.content == page.read_bytes()
        assert fetch(client, "overview")["status"] == "not_ready"
        failure(client, "POST", "/", 405, "method_not_allowed")
    with serve(create_app(tmp_path, tmp_path / "missing.html")) as client:
        failure(client, "GET", "/", 404, "not_found")
    # 默认托管仓库里的单文件大屏。
    with serve(create_app(tmp_path)) as client:
        assert client.get("/").content == PAGE.read_bytes()


def test_serves_chart_library_next_to_page(tmp_path):
    # 页面引用的图表库与页面同源：页面目录下的 vendor/echarts.min.js 按同一相对路径原样返回。
    folder = tmp_path / "web"
    (folder / "vendor").mkdir(parents=True)
    page = folder / "index.html"
    page.write_text("<!DOCTYPE html><title>大屏</title>", encoding="utf-8")
    script = folder / "vendor/echarts.min.js"
    script.write_text("window.echarts = {};", encoding="utf-8")
    with serve(create_app(tmp_path, page)) as client:
        response = client.get("/vendor/echarts.min.js")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/javascript")
        assert response.content == script.read_bytes()
        failure(client, "POST", "/vendor/echarts.min.js", 405, "method_not_allowed")
        failure(client, "GET", "/vendor/other.js", 404, "not_found")
    script.unlink()
    with serve(create_app(tmp_path, page)) as client:
        failure(client, "GET", "/vendor/echarts.min.js", 404, "not_found")
    # 默认托管仓库里的图表库，页面从同源加载它。
    with serve(create_app(tmp_path)) as client:
        assert client.get("/vendor/echarts.min.js").content == (PAGE.parent / "vendor/echarts.min.js").read_bytes()
        assert b'src="/vendor/echarts.min.js"' in client.get("/").content


def test_refuses_to_start_when_results_do_not_match(analysis, tmp_path):
    data, index = analysis
    copy = tmp_path / "data"
    shutil.copytree(data / "results", copy / "results")
    create_app(copy)  # 原样复制可以启动

    tampered = copy / "results" / index["results"]["overview"]["file"]
    body = json.loads(tampered.read_bytes())
    body["data"]["kpis"][0]["value"] += 1
    tampered.write_text(json.dumps(body, ensure_ascii=False), encoding="utf-8")
    with pytest.raises(RuntimeError, match="重新运行分析"):
        create_app(copy)

    shutil.copy2(data / "results" / tampered.name, tampered)
    # 推荐的两个结果文件要同时列在清单里。
    listed = copy / "results/analysis.json"
    partial = json.loads(listed.read_bytes())
    del partial["results"]["recommender_games"]
    listed.write_text(json.dumps(partial, ensure_ascii=False), encoding="utf-8")
    with pytest.raises(RuntimeError, match="推荐结果不完整"):
        create_app(copy)

    shutil.copy2(data / "results/analysis.json", listed)
    (copy / "clean").mkdir()
    (copy / "clean/manifest.json").write_text("{}", encoding="utf-8")
    with pytest.raises(RuntimeError, match="清洗清单"):
        create_app(copy)


def test_analysis_requires_verified_clean_tables(spark, tmp_path):
    from backend.analysis.job import load

    with pytest.raises(RuntimeError, match="clean.cmd"):
        load(spark, tmp_path)
