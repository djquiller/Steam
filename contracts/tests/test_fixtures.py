"""回放夹具与生成脚本的输出一致。只读文件，不写任何东西。"""

import sys
from pathlib import Path

CONTRACTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CONTRACTS / "tools"))

from generate import fixtures as make_fixtures  # noqa: E402


def test_replay_fixtures_match_generator_output():
    texts = make_fixtures.bundle()
    folder = CONTRACTS / "fixtures/p1"
    assert {p.name for p in folder.iterdir()} == set(texts)
    for name, text in texts.items():
        assert (folder / name).read_text("utf-8") == text, f"{name} 与生成脚本的输出不一致"
