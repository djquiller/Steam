"""只读 API。启动时核对分析清单并读入结果文件、大屏页面和图表库，运行中不重读文件、不读清洗表、不启动 Spark。"""

import hashlib
import json
import re
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.exceptions import HTTPException

PREFIX = "/api/v1"
PAGE = Path(__file__).resolve().parents[2] / "frontend/index.html"
SCRIPT = "vendor/echarts.min.js"  # 页面引用的图表库：放在页面所在目录下，按同一相对路径提供
# 结果文件名就是代号的接口，顺序同 api.md 第 2 节。
FILE_CODES = ("overview", "supply", "concentration", "opportunity", "features", "pricing", "discounts",
              "timing", "lifecycle", "curators", "recommender")
NOT_READY = json.dumps(
    {"status": "not_ready", "generated_at": None, "data_as_of": None,
     "notice": "分析结果尚未生成，请先运行分析。", "data": None},
    ensure_ascii=False, separators=(",", ":")).encode()
MESSAGES = {
    "not_found": "路径不存在。",
    "method_not_allowed": "只支持 GET 请求。",
    "internal_error": "服务内部错误，请查看后端日志。",
}
APPID = re.compile(r"[1-9][0-9]*")
OFFSET = re.compile(r"[0-9]{1,9}")
GAMES = "recommender_games"
SEARCH_LIMIT = 20
GAME_FIELDS = ("appid", "name", "primary_tag", "is_free", "original_price", "positive_rate", "review_count")


class ApiError(Exception):
    def __init__(self, status, error, message):
        self.status, self.error, self.message = status, error, message


def _sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_results(data):
    """读入 analysis.json 列出的结果文件。清洗清单或任何文件的摘要对不上时拒绝启动。"""
    folder = Path(data) / "results"
    index_path = folder / "analysis.json"
    if not index_path.is_file():
        return {}
    index = json.loads(index_path.read_bytes())
    clean = Path(data) / "clean/manifest.json"
    if index["clean_manifest"] != (_sha256(clean) if clean.is_file() else None):
        raise RuntimeError("清洗清单与分析结果不一致，请重新运行分析。")
    bodies = {}
    for code, entry in index["results"].items():
        path = folder / entry["file"]
        if not path.is_file() or _sha256(path) != entry["sha256"]:
            raise RuntimeError(f"{entry['file']} 与分析清单不一致，请重新运行分析。")
        if code in FILE_CODES or code == GAMES:
            bodies[code] = path.read_bytes()
    if ("recommender" in bodies) != (GAMES in bodies):
        raise RuntimeError("推荐结果不完整，请重新运行分析。")
    return bodies


class Recommender:
    """搜索和单款推荐，数据来自 recommender_games.json。游戏已按评测数降序、appid 升序排好。"""

    def __init__(self, blob):
        body = json.loads(blob)
        self.head = {key: body[key] for key in ("status", "generated_at", "data_as_of", "notice")}
        self.games = body["data"]["games"]
        self.by_id = {game["appid"]: game for game in self.games}

    def reply(self, data):
        return json.dumps(dict(self.head, data=data), ensure_ascii=False, separators=(",", ":")).encode()

    def search(self, query, offset=0):
        """口径见 api.md 5.12。"""
        if not query:
            found = self.games
        else:
            needle = query.casefold()
            exact = int(query) if query.isdigit() and query.isascii() else None
            found = [g for g in self.games if g["appid"] == exact or needle in g["name"].casefold()
                     or needle in (g["name_en"] or "").casefold()
                     or (g["primary_tag"] is not None and needle in g["primary_tag"]["name"].casefold())]
            found.sort(key=lambda g: g["appid"] != exact)  # 稳定排序：appid 等于 q 的排第一，其余保持原顺序
        games = [{"appid": g["appid"], "name": g["name"], "primary_tag": g["primary_tag"],
                  "review_count": g["review_count"]} for g in found[offset:offset + SEARCH_LIMIT]]
        return self.reply({"query": query, "offset": offset, "total": len(found), "games": games})

    def game(self, appid):
        game = self.by_id.get(appid)
        if game is None:
            return None
        fields = {key: game[key] for key in GAME_FIELDS}
        return self.reply({"game": fields, "recommendations": game["recommendations"]})


def _read(path):
    return path.read_bytes() if path.is_file() else None


def _error(status, error, message=None):
    return JSONResponse({"error": error, "message": message or MESSAGES[error]}, status_code=status)


def create_app(data, page=PAGE):
    bodies = load_results(data)
    recommender = Recommender(bodies[GAMES]) if GAMES in bodies else None
    page = Path(page)
    html, script = _read(page), _read(page.parent / SCRIPT)
    app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None)

    def reply(blob):
        return Response(content=blob, media_type="application/json")

    def static(blob, media_type, missing):
        if blob is None:
            raise ApiError(404, "not_found", missing)
        return Response(content=blob, media_type=media_type, headers={"Cache-Control": "no-cache"})

    # 大屏与接口同源，页面用相对路径请求 /api/v1/… 和图表库。文件不存在时对应路径返回 404。
    @app.get("/")
    def index():
        return static(html, "text/html; charset=utf-8", "大屏页面不存在。")

    @app.get(f"/{SCRIPT}")
    def chart_library():
        return static(script, "text/javascript; charset=utf-8", "图表库文件不存在。")

    for code in FILE_CODES:
        app.add_api_route(f"{PREFIX}/{code}", lambda code=code: reply(bodies.get(code, NOT_READY)),
                          methods=["GET"])

    @app.get(f"{PREFIX}/recommender/search")
    def search(q: str | None = None, offset: str | None = None):
        query = (q or "").strip()
        if len(query) > 100:
            raise ApiError(400, "bad_request", "参数不合法：q 去掉首尾空白后不能超过 100 个字符。")
        if offset is not None and not OFFSET.fullmatch(offset):
            raise ApiError(400, "bad_request", "参数不合法：offset 必须是 1–9 位数字。")
        if recommender is None:
            return reply(NOT_READY)
        return reply(recommender.search(query, int(offset or 0)))

    @app.get(f"{PREFIX}/recommender/games/{{appid}}")
    def game(appid: str):
        if not APPID.fullmatch(appid):
            raise ApiError(400, "bad_request", "参数不合法：appid 必须是正整数。")
        if recommender is None:
            return reply(NOT_READY)
        body = recommender.game(int(appid))
        if body is None:
            raise ApiError(404, "not_found", f"appid {appid} 不在追踪池内。")
        return reply(body)

    @app.exception_handler(ApiError)
    async def api_error(request: Request, exc: ApiError):
        return _error(exc.status, exc.error, exc.message)

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, exc: HTTPException):
        if exc.status_code == 404:
            return _error(404, "not_found")
        if exc.status_code == 405:
            return _error(405, "method_not_allowed")
        return _error(500, "internal_error")

    @app.exception_handler(RequestValidationError)
    async def invalid(request: Request, exc: RequestValidationError):
        return _error(400, "bad_request", "参数不合法。")

    @app.exception_handler(Exception)
    async def unexpected(request: Request, exc: Exception):
        return _error(500, "internal_error")

    return app
