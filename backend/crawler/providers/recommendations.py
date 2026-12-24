"""仅提取公开群组和交互字段。HTML、内嵌会话和推荐正文在内存中丢弃。"""

import json
import re
from datetime import date, timedelta
from html import unescape

from .catalog import project
from ...common.clock import BEIJING
from ..core.sources import Page, ParseError, Source, Target, STORE
from .steamcharts import MONTHS


GROUP = {"curator_id": int, "name": str, "followers": int}
RATING = {"appid": int, "attitude": str, "review_date": str}
ATTITUDES = {"recommended", "not_recommended", "informational"}
MONTH_NUMBERS = {form.lower(): i for i, name in enumerate(MONTHS, 1) for form in (name, name[:3])}
MONTH_NUMBERS["sept"] = 9


class ReviewDateError(ParseError):
    """日期格式变化时保留当前页，不能逐个跳过鉴赏家。"""


def review_date(label, today):
    # 英文页面也会按地区切换日月顺序。只解析明确的月份名，避免猜测数字日期。
    text = " ".join(unescape(label).replace(",", " ").split()).lower()
    match = re.fullmatch(r"([a-z]+\.?|\d{1,2}) ([a-z]+\.?|\d{1,2})(?: (\d{4}))?", text)
    if match:
        month, day, year = match.groups()
        if month.isdigit():
            day, month = month, day
        number = MONTH_NUMBERS.get(month.rstrip("."))
        if number and day.isdigit():
            try:
                result = date(int(year or today.year), number, int(day))
                if not year and result > today + timedelta(days=1):
                    result = result.replace(year=today.year - 1)
                return result.isoformat()
            except ValueError:
                pass
    raise ReviewDateError("无法识别推荐日期")


def directory(html):
    _, sep, payload = html.partition("var g_rgTopCurators = ")
    if not sep:
        raise ParseError("未找到鉴赏家列表")
    items, _ = json.JSONDecoder().raw_decode(payload.lstrip())
    return [dict(curator_id=int(item["clanID"]), name=item["name"], followers=item["total_followers"])
            for item in items]


def reviews(html, today):
    result = []
    for row in re.split(r"""\bclass\s*=\s*["']recommendation["']""", html)[1:]:
        app = re.search(r"""data-ds-appid\s*=\s*["'](\d+)["']""", row)
        attitude = re.search(r"\bcolor_(recommended|not_recommended|informational)\b", row)
        stamp = re.search(
            r"""\bclass\s*=\s*["'][^"']*\bcurator_review_date\b[^"']*["'][^>]*>"""
            r"(?:\s*<[^/][^>]*>)*\s*([^<]+)", row)
        if not app:
            # 套装等非应用条目没有 appid。
            continue
        if not attitude or attitude[1] not in ATTITUDES or not stamp:
            raise ParseError("推荐缺少态度或日期")
        result.append(dict(appid=int(app[1]), attitude=attitude[1], review_date=review_date(stamp[1], today)))
    return result


class Curators:
    def __init__(self, db, now, limit=1000):
        self.db, self.now, self.limit = db, now, limit

    def source(self):
        return Source("steam_curators", STORE, self.path, self.sanitize,
                      self.parse, key=("curator_id", "start"),
                      target=self.target, next_cursor=self.next_group)

    def target(self):
        if not self.group:
            return None
        total = self.state["total"]
        progress = 1 - (len(self.state["pending"]) - 1) / total
        return Target(None, "ratings", progress, total, self.group)

    def next_group(self):
        remaining = self.state["pending"][1:]
        if remaining:
            return json.dumps(dict(start=0, pending=remaining, total=self.state["total"]), separators=(",", ":"))

    def path(self, cursor):
        # 游标保留截至当前页的前 N 个候选，重启不必重读完整目录。
        self.state = json.loads(cursor) if cursor else dict(start=0, leaders=[])
        state = self.state
        self.group = state.get("pending", [0])[0]
        if not self.group:
            return f"/curators/ajaxgetcurators/?start={state['start']}&count=50&sort=followers&cc=cn&l=english"
        state.setdefault("total", len(state["pending"]))
        return (f"/curator/{self.group}/ajaxgetfilteredrecommendations/render/"
                f"?start={state['start']}&count=50&sort=recent&l=english")

    def sanitize(self, body):
        if not body["success"]:
            raise ParseError("鉴赏家请求失败")
        data = {key: int(body[key]) for key in ("start", "pagesize", "total_count")}
        if "results_html" in body:
            html = body["results_html"]
            data["items"] = (reviews(html, self.now().astimezone(BEIJING).date())
                             if self.group else directory(html))
        else:
            data["items"] = body["items"]
        data["items"] = project(data["items"], [RATING if self.group else GROUP])
        if data["start"] < data["total_count"] and (not data["items"] or data["pagesize"] <= 0):
            raise ParseError("鉴赏家页面缺少记录")
        return dict(data, success=True)

    def parse(self, body):
        state = self.state
        start = body["start"]
        if start != state["start"]:
            raise ParseError("鉴赏家分页起点不一致")
        end = start + body["pagesize"]
        more = end < body["total_count"]
        items = body["items"]
        row = dict(curator_id=self.group, start=start)
        if not self.group:
            scores = dict(state["leaders"])
            scores.update((r["curator_id"], r["followers"]) for r in items)
            leaders = sorted(scores.items(), key=lambda x: (-x[1], x[0]))[:self.limit]
            row["groups"] = items
            if more:
                state = dict(start=end, leaders=leaders)
            elif leaders:
                row["selected"] = [key for key, _ in leaders]
                state = dict(start=0, pending=row["selected"], total=len(leaders))
            else:
                raise ParseError("鉴赏家目录为空")
        else:
            row["ratings"] = items
            if more:
                state = dict(state, start=end)
            else:
                return Page([row], self.next_group(), progress=self.target().progress)
        return Page([row], json.dumps(state, separators=(",", ":")))


class MoreLike:
    def __init__(self, members):
        self.members = members

    def source(self):
        return Source("steam_morelike", STORE, self.path,
                      lambda ids: project(ids, [int]), self.parse,
                      enabled=lambda: bool(self.members), next_cursor=lambda: self.next_game,
                      read_body=self.read_body, target=lambda: Target(self.appid, "similar", self.progress))

    def path(self, cursor):
        index, size = map(int, cursor.split(":")) if cursor else (0, len(self.members))
        self.appid = self.members[index]
        self.progress = (index + 1) / size
        self.next_game = f"{index + 1}:{size}" if index + 1 < size else None
        return f"/recommended/morelike/app/{self.appid}/?l=english"

    def read_body(self, response):
        if response.text.lstrip().startswith("["):
            return response.json()
        html = response.text
        if "similar_grid" not in html:
            raise ParseError("相似页未返回推荐网格")
        return [int(i) for i in re.findall(r'class="similar_grid_capsule"[^>]*data-ds-appid="(\d+)"', html)]

    def parse(self, ids):
        matches = list(dict.fromkeys(i for i in ids if i != self.appid))
        return Page([dict(appid=self.appid, matches=matches)], self.next_game, progress=self.progress)
