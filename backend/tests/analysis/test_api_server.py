"""只读 API 的外部行为：未就绪、错误响应体，以及结果与清单不一致时拒绝启动。"""

import json
import shutil

import pytest

from backend.api.app import create_app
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
    # 首尾空白不计入长度；未约定的查询参数忽略。
    assert fetch(api, "recommender-search", "/api/v1/recommender/search?q=%20" + "a" * 100 + "%20")
    assert fetch(api, "overview", "/api/v1/overview?unused=1")["status"] == "ok"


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
