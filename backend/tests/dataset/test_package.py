"""检查作者可见的素材和压缩包，特别是第三方明细不能随示例泄漏。"""

import csv
from zipfile import ZipFile

from backend.dataset.package import POLICY, package, raw_sample
from backend.processing.raw import snapshot
from backend.common.results import SOURCES


def read(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.reader(f))


def test_materials_and_package(pipeline, tmp_path):
    root, result = pipeline.data, pipeline.clean
    assert set(POLICY) == {s["id"] for s in SOURCES}
    local = root / "materials"
    for name in result.tables:
        assert (local / f"{name}.md").is_file()
        fields = read(local / f"{name}.csv")
        assert len(fields) == len(result.tables[name].columns) + 1
        assert fields[0] == ["字段名", "类型", "非空数", "缺失率", "去重数", "最小值", "最大值"]
        assert 1 <= len(read(local / f"{name}_samples.csv")) <= 11
    assert len(read(local / "games_samples.csv")) == 11
    appid, = [r for r in read(local / "games.csv") if r[0] == "appid"]
    assert int(appid[2]) == int(appid[4]) > 1000
    assert float(appid[3]) == 0
    assert len(read(local / "prices_anomalies.csv")) == 4
    assert not (local / "gaps_list.md").exists()
    assert {r[0] for r in read(local / "sources.csv")[1:]} == {s["id"] for s in SOURCES}
    target = tmp_path / "Steam"
    with snapshot(None, root) as raw:
        note = raw_sample(raw, target, 10**10)
    with ZipFile(package(root, result, target, note)) as archive:
        assert archive.testzip() is None
        assert {p for p in archive.namelist() if p.startswith("Steam/contracts/") and not p.endswith("/")} == {
            "Steam/contracts/public/sources.json",
        }
        for path in ("scripts/crawler.cmd", "config/log4j2.properties", "common/bootstrap.py", "crawler/__main__.py", "crawler/core/ledger.py",
                     "crawler/providers/fronkon.py", "crawler/providers/catalog.py"):
            assert "Steam/backend/" + path in archive.namelist()
        assert not any(p.startswith("Steam/backend/collector/") for p in archive.namelist())
        assert "Steam/backend/processing/cleaning.py" in archive.namelist()
        assert not any(p.startswith(("Steam/backend/hadoop/", "Steam/backend/tests/")) for p in archive.namelist())
        assert any(p.startswith("Steam/raw/steam_catalog/") for p in archive.namelist())
        assert any(p.startswith("Steam/clean/games/") for p in archive.namelist())
        readme = archive.read("Steam/README.md").decode()
        assert "SteamSpy 估算，经 FronkonGames/steam-games-dataset（MIT）获取" in readme
        assert "https://huggingface.co/datasets/FronkonGames/steam-games-dataset" in readme
        assert "6acd6844251afcc943146b3c8d482c9e571062fd" in readme


def test_limit_selects_one_day_and_denies_unconfigured_sources(pipeline, tmp_path):
    with snapshot(None, pipeline.data) as raw:
        raw.db.execute("INSERT INTO main.latest VALUES ('unknown','round','key','never-read',1)")
        raw.db.execute("INSERT INTO main.latest VALUES ('steamspy','round','key','never-read',1)")
        note = raw_sample(raw, tmp_path, 1)
    days = {p.parent.name for p in tmp_path.rglob("*.jsonl.gz")}
    assert len(days) == 1
    assert days.pop()[5:] in note and "一天" in note
