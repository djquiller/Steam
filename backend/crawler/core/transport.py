"""每次调用只发一次匿名 GET，重试和限速统一由主机队列处理。"""

import json
from dataclasses import replace
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path

import httpx

from .sources import Page, Source

AGENT = "SteamMarketCourse/1.0"


class _RejectCookies(DefaultCookiePolicy):
    def set_ok(self, cookie, request):
        return False


def anonymous_client(*, transport=None) -> httpx.Client:
    # 连接池按主机复用连接。收到响应时就拒收 Cookie，避免不同主机并发时相互影响。
    return httpx.Client(
        headers={"User-Agent": AGENT}, cookies=CookieJar(policy=_RejectCookies()),
        follow_redirects=False, timeout=15, transport=transport,
    )


class Replay:
    """按顺序回放，JSON 每文件一条，JSONL 每行一条。耗尽时绝不回退联网。"""

    def __init__(self, *paths: Path):
        self.samples = self._read(paths)

    @staticmethod
    def _read(paths):
        for path in paths:
            if path.suffix == ".jsonl":
                yield from path.read_bytes().splitlines()
            else:
                yield path.read_bytes()

    def __call__(self, url: str) -> httpx.Response:
        data = next(self.samples, None)
        if data is None:
            raise AssertionError("录制样本已耗尽")
        sample = json.loads(data)
        return httpx.Response(sample["status"], json=sample["body"])


def decode(source: Source, response: httpx.Response, record: Path | None,
           cursor: str | None = None) -> Page:
    body = source.read_body(response) if source.read_body else response.json()
    if body is None and response.status_code != 404:
        raise ValueError("响应体为空")
    clean = source.sanitize(body)
    page = source.parse(clean)
    if source.name == "steamspy" and page.rows:
        page = replace(page, cursor=str(int(cursor or 0) + 1))
    empty_allowed = source.name == "steamspy" and int(cursor or 0) > 0
    if not page.rows and not empty_allowed:
        raise ValueError("没有成功记录")
    if page.offset is not None and page.offset != int(cursor or 0):
        raise ValueError("响应起点与请求游标不一致")
    if record:
        record.parent.mkdir(parents=True, exist_ok=True)
        # 目录一页有上千个嵌套对象，紧凑存储以减小仓库里的样本体积。
        sample = {"status": response.status_code, "body": clean}
        options = {"separators": (",", ":")} if source.name in (
            "steam_catalog", "steamspy"
        ) else {"indent": 2}
        record.write_text(json.dumps(sample, ensure_ascii=False, **options) + "\n", encoding="utf-8")
    return page
