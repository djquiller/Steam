"""接口契约的自校验：Schema、样例和接口约定彼此一致。只读文件，不写任何东西。"""

import copy
import json
import re
import sys
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

CONTRACTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CONTRACTS / "tools"))

import check  # noqa: E402
from generate import api as make_api  # noqa: E402


def load(path):
    return json.loads((CONTRACTS / path).read_text("utf-8"))


def test_files_match_generator_output():
    files = make_api.bundle()
    on_disk = {p.relative_to(CONTRACTS).as_posix() for folder in ("schemas", "samples")
               for p in (CONTRACTS / folder).rglob("*") if p.is_file()}
    assert on_disk == set(files)
    for path, text in files.items():
        assert (CONTRACTS / path).read_text("utf-8") == text, f"{path} 与生成脚本的输出不一致"


def test_schemas_are_valid():
    for path in sorted((CONTRACTS / "schemas").glob("*.schema.json")):
        schema = json.loads(path.read_text("utf-8"))
        Draft202012Validator.check_schema(schema)
        assert schema["$id"] == path.name


def test_endpoints_match_api_doc():
    # api.md 第 2 节的接口表：代号、路径各占一列。
    text = (CONTRACTS / "api.md").read_text("utf-8")
    rows = re.findall(r"^\| `([a-z-]+)` \| `(/api/v1/[^`]*)` \|", text, re.M)
    assert [code for code, _ in rows] == list(make_api.ENDPOINTS)
    assert sorted(make_api.ENDPOINTS) == check.codes()
    assert all(path.split("?")[0].startswith(f"/api/v1/{code.split('-')[0]}") for code, path in rows)


@pytest.mark.parametrize("code", list(make_api.ENDPOINTS))
def test_samples_pass_check(code):
    for path in sorted((CONTRACTS / "samples" / code).glob("*.json")):
        body = load(path)
        assert check.check_response(code, body) == [], path.name
        assert len(path.read_bytes()) <= 300_000
    assert (CONTRACTS / "samples" / code / "ok.json").is_file()
    assert check.check_response(code, load("samples/not_ready.json")) == []


def test_error_samples_pass_check():
    paths = sorted((CONTRACTS / "samples/error").glob("*.json"))
    assert {p.stem for p in paths} == set(make_api.ERRORS)
    for path in paths:
        assert check.check_error(load(path)) == [], path.name
        assert load(path)["error"] == path.stem


def mutate(code, change):
    body = load(f"samples/{code}/ok.json")
    change(body)
    return check.check_response(code, body)


def set_tier_label(body):
    body["data"]["main"]["tiers"][1]["label"] = "0-10元"


def set_ratio(body):
    body["data"]["kpis"][1]["value"] = 14.57


def add_envelope_field(body):
    body["schema_version"] = "1.0.0"


def drop_conclusion(body):
    del body["data"]["conclusion"]


def swap_cells(body):
    cells = body["data"]["main"]["cells"]
    cells[0], cells[1] = cells[1], cells[0]


def shuffle_side(body):
    features = body["data"]["side"]["features"]
    features[0], features[1] = features[1], features[0]


def local_time(body):
    body["generated_at"] = "2026-12-24T16:00:00+08:00"


def empty_box(body):
    body["data"]["main"]["tiers"][0]["n"] = 0


def unsorted_layers(body):
    layers = body["data"]["main"]["layers"]
    layers[0], layers[1] = layers[1], layers[0]


def include_self(body):
    body["data"]["recommendations"][0]["appid"] = body["data"]["game"]["appid"]


@pytest.mark.parametrize("code,change,where", [
    ("pricing", set_tier_label, "data/main/tiers/1/label"),
    ("overview", set_ratio, "data/kpis/1/value"),
    ("supply", add_envelope_field, "schema_version"),
    ("timing", drop_conclusion, "conclusion"),
    ("curators", swap_cells, "main.cells"),
    ("timing", swap_cells, "main.cells"),
    ("features", shuffle_side, "side.features"),
    ("lifecycle", local_time, "generated_at"),
    ("pricing", empty_box, "main.tiers free"),
    ("supply", unsorted_layers, "main.layers"),
    ("recommender-game", include_self, "选中的游戏"),
])
def test_contract_rejects_bad_responses(code, change, where):
    errors = mutate(code, change)
    assert len(errors) == 1 and where in errors[0], errors


def test_contract_rejects_bad_envelopes():
    ready = copy.deepcopy(load("samples/not_ready.json"))
    ready["data"] = {}
    assert check.check_response("supply", ready)
    assert check.check_response("unknown", load("samples/not_ready.json"))
    assert check.check_error({"error": "teapot", "message": "未知错误"})
    assert check.check_error({"detail": "Not Found"})
