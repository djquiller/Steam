"""冻结导入、归档替换与重启，不向外部发请求。"""

import csv
import gzip
import hashlib
import io
import json
import os
import re

import httpx
import pytest

from backend.crawler.providers import fronkon
from backend.processing.cleaning import clean
from backend.crawler.core.transport import anonymous_client
from backend.pipeline.frozen_run import publish_meta
from backend.pipeline.sample_replay import SAMPLES, replay_estimates
from backend.tests.crawler.test_meta import read


SAMPLE = SAMPLES / "fronkon/games.json"


def recorded():
    # 旧录制样本没有英文名，用测试列模拟新版导入。
    header, *rows = json.loads(SAMPLE.read_bytes())["body"].splitlines()
    return header + ",Name\n" + "".join(f"{r},Game {i}\n" for i, r in enumerate(rows))


def test_fronkon_sample_privacy():
    sample = json.loads(SAMPLE.read_bytes())
    assert set(sample) == {"status", "body"} and sample["status"] == 206
    header, *rows = csv.reader(io.StringIO(sample["body"]))
    assert header == ["AppID", "Estimated owners", "Peak CCU", "Positive", "Negative",
                      "Average playtime forever", "Median playtime forever"]
    assert len(rows) == 4
    for row in rows:
        assert len(row) == 7 and re.fullmatch(r"[0-9]+ - [0-9]+", row[1])
        assert all(re.fullmatch("[0-9]+", n) for n in (row[0], *row[2:]))
    assert not re.search(r"7656119\d{10}|@|://|sessionid|token|cookie|avatar", SAMPLE.read_text("utf-8"), re.I)


def pin_sample(monkeypatch, content):
    monkeypatch.setattr(fronkon, "LFS_SIZE", len(content))
    monkeypatch.setattr(fronkon, "LFS_SHA256", hashlib.sha256(content).hexdigest())


def test_anonymous_import_and_metadata(tmp_path, monkeypatch):
    # 在录制片段两侧加测试列和含换行的字段，检查 CSV 引号处理和落盘白名单。
    header, *rows = recorded().splitlines()
    text = "Website," + header + ",Support email\n"
    text += "".join(f'"不保留,\n第二行",{r},private\n' for r in rows)
    content = text.encode("utf-8-sig")
    pin_sample(monkeypatch, content)
    calls = []

    def send(request):
        assert not {"authorization", "cookie"} & set(request.headers)
        calls.append(str(request.url))
        if request.url.path == "/robots.txt":
            return httpx.Response(404, headers={"Set-Cookie": "test=value"})
        if str(request.url) == fronkon.URL:
            return httpx.Response(302, headers={"location": "https://us.aws.cdn.hf.co/file?signature=test"})
        return httpx.Response(200, content=content)

    client = anonymous_client(transport=httpx.MockTransport(send))
    monkeypatch.setattr(fronkon, "anonymous_client", lambda: client)
    monkeypatch.setattr(fronkon.time, "sleep", lambda _: None)
    info = fronkon.run(tmp_path, tmp_path)
    assert fronkon.run(tmp_path, tmp_path) == info
    assert len(calls) == 4 and calls[1].endswith("/resolve/6acd6844251afcc943146b3c8d482c9e571062fd/games.csv")
    assert info["size"] == len(content) and info["sha256"] == hashlib.sha256(content).hexdigest()
    assert info["rows"] == 4
    folder = fronkon.folder(tmp_path)
    assert set(p.name for p in folder.iterdir()) == {"games.jsonl.gz", "manifest.json"}
    with gzip.open(folder / "games.jsonl.gz") as file:
        for line in file:
            assert b"private" not in line
            assert set(json.loads(line)) == {"appid", "name_en", "owners", "ccu", "positive", "negative",
                                              "average_forever", "median_forever"}
    assert not (tmp_path / "crawler/ledger.sqlite3").exists()
    kpis, _, sources = read(tmp_path)
    assert kpis["daemon_heartbeat_at"] is None
    spy = sources["steamspy"]
    assert (spy["status"], spy["last_success_at"], spy["records_total"]) == ("ok", info["imported_at"], 4)


@pytest.mark.parametrize("change", ["hash", "length"])
def test_no_publication_on_mismatch(tmp_path, monkeypatch, change):
    content = recorded().encode()
    pin_sample(monkeypatch, content)
    wrong = content.replace(b"296", b"297") if change == "hash" else content[:-1]
    with pytest.raises(ValueError, match="LFS"):
        fronkon.publish(tmp_path, tmp_path, [wrong])
    assert not list(tmp_path.iterdir())


def test_import_retries_publish_without_reading_again(tmp_path, monkeypatch):
    content = recorded().encode()
    pin_sample(monkeypatch, content)
    rename = os.rename
    attempts = []

    def busy(source, target):
        attempts.append(source)
        if len(attempts) == 1:
            raise PermissionError("短暂占用")
        rename(source, target)

    monkeypatch.setattr(os, "rename", busy)
    info = fronkon.publish(tmp_path, tmp_path, iter([content]))
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert fronkon.receipt(tmp_path) == info


def test_reject_robots_and_untrusted_redirect(monkeypatch):
    monkeypatch.setattr(fronkon.time, "sleep", lambda _: None)
    for blocked in (True, False):
        def send(request):
            if request.url.path == "/robots.txt":
                return httpx.Response(200, text="User-agent: *\nDisallow: /") if blocked else httpx.Response(404)
            assert request.url.host == "huggingface.co" and not blocked
            return httpx.Response(302, headers={"location": "https://example.org/file"})

        with httpx.Client(transport=httpx.MockTransport(send)) as client:
            with pytest.raises((ValueError, RuntimeError)), fronkon.download(client):
                pytest.fail("不应开始下载")


def test_import_replaces_paged_estimates(spark, tmp_path, monkeypatch):
    replay_estimates(tmp_path)
    # 同一编号的后续版本不能覆盖首行；中位数和均值各自映射。
    content = (recorded() + "496350,9 - 10,1,2,3,4,5,Other\n7,20 - 40,12,34,5,60,30,\n").encode()
    pin_sample(monkeypatch, content)
    info = fronkon.publish(tmp_path, tmp_path, (content[i:i+7] for i in range(0, len(content), 7)))
    assert info["rows"] == 5
    publish_meta(tmp_path)
    _, _, sources = read(tmp_path)
    assert sources["steamspy"]["records_total"] == 5
    assert all(row["next_run_at"] is None for row in sources.values())
    old = tmp_path / "clean/steamspy/date=2026-12-01"
    old.mkdir(parents=True)
    (old / "obsolete").touch()
    result = clean(spark, tmp_path)
    assert not old.exists()
    assert result.imported["revision"] == info["revision"]
    assert result.records["steamspy"] == 5
    rows = {row.appid: row for row in result.tables["steamspy"].collect()}
    assert set(rows) == {2539430, 496350, 1034400, 3292190, 7}
    assert (rows[496350].ccu, rows[496350].owners_mid, rows[496350].positive) == (4, 10000, 296)
    assert (rows[7].owners_low, rows[7].owners_high, rows[7].owners_mid) == (20, 40, 30)
    assert (rows[7].average_forever, rows[7].median_forever, rows[7].negative) == (60, 30, 5)
