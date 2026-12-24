"""追踪池评测直方图和公告。先按字段白名单投影，再录制或归档。"""

from .catalog import project
from ..core.sources import Page, ParseError, Source, Target, STORE


BUCKET = {"date": int, "recommendations_up": int, "recommendations_down": int}
HISTOGRAM = {"rollup_type": str, "rollups": [BUCKET]}
EVENT = {"gid": str, "event_name": str, "event_type": int, "rtime32_start_time": int,
         "votes_up": int, "votes_down": int, "announcement_body": {"posttime": int}}
LIMIT = 50


def sanitize_histogram(body):
    if body["success"] != 1:
        raise ParseError("评测直方图请求失败")
    return {"success": 1, "results": project(body["results"], HISTOGRAM)}


def sanitize_events(body):
    if body["success"] != 1:
        raise ParseError("更新公告请求失败")
    events = []
    for event in body["events"]:
        fields = EVENT
        if event.get("gid") in (0, "0"):
            # 旧公告没有活动编号。只额外放行公告编号，不保留发布者或正文。
            fields = dict(EVENT, gid=int if event["gid"] == 0 else str,
                          announcement_body={"posttime": int, "gid": str})
        events.append(project({k: v for k, v in event.items() if v is not None}, fields))
    return {"success": 1, "events": events}


def event_key(event):
    legacy = event["gid"] in (0, "0")
    gid = event["announcement_body"]["gid"] if legacy else event["gid"]
    if not gid.isascii() or not gid.isdecimal() or not gid.strip("0"):
        raise ParseError("公告编号无效")
    # 区分两种编号空间，旧库的纯数字活动游标仍可直接使用。
    return "a" + gid if legacy else gid


class History:
    def __init__(self, members, db):
        self.members = members
        self.db = db

    def source(self, events):
        self.events = events
        return Source("steam_events" if events else "steam_review_histogram", STORE,
                      self.path, sanitize_events if events else sanitize_histogram,
                      self.parse_events if events else self.parse_histogram,
                      key=("appid", "page") if events else ("appid",),
                      enabled=lambda: bool(self.members), next_cursor=lambda: self.next_game,
                      target=lambda: Target(self.appid, "events" if events else "histogram",
                                            (self.index + 1) / self.limit, self.limit))

    def path(self, cursor):
        index, limit, self.anchor, self.head = (cursor or f"0:{len(self.members)}::").split(":")
        self.index, self.limit = int(index), int(limit)
        self.appid = self.members[self.index]
        end = self.index + 1
        self.next_game = f"{end}:{limit}::" if end < self.limit else None
        if not self.events:
            return f"/appreviewhistogram/{self.appid}?l=schinese&cc=cn"
        path = (f"/events/ajaxgetadjacentpartnerevents/?appid={self.appid}&lang_list=6_0"
                f"&count_before=0&count_after={LIMIT}")
        if self.anchor.startswith("a"):
            return path + f"&gidannouncement={self.anchor[1:]}"
        return path + (f"&gidevent={self.anchor}" if self.anchor else "")

    def parse_histogram(self, body):
        result = body["results"]
        if result.get("rollups") and result.get("rollup_type") not in ("day", "week", "month"):
            raise ParseError("未知的直方图粒度")
        for bucket in result.get("rollups", []):
            if bucket["date"] <= 0 or min(bucket["recommendations_up"], bucket["recommendations_down"]) < 0:
                raise ParseError("评测桶无效")
        return Page([dict(result, appid=self.appid)], self.next_game, progress=(self.index + 1) / self.limit)

    def parse_events(self, body):
        events = body["events"]
        if self.anchor:
            if not events or event_key(events[0]) != self.anchor:
                raise ParseError("续页未返回游标所指的公告")
            events = events[1:]
        head = self.head or (event_key(events[0]) if events else None)
        fresh = []
        for item in events:
            key = event_key(item)
            post = item.get("announcement_body", {}).get("posttime") or item.get("rtime32_start_time")
            if not post:
                raise ParseError("缺少公告时间")
            fresh.append(dict(gid=key, published=post, title=item["event_name"],
                              event_type=item.get("event_type"), votes_up=item.get("votes_up", 0),
                              votes_down=item.get("votes_down", 0)))
        row = dict(appid=self.appid, page=self.anchor, events=fresh)
        if len(fresh) == len(events) and len(events) >= LIMIT:
            last = fresh[-1]["gid"]
            if last in (self.anchor, head):
                raise ParseError("公告游标未前进")
            cursor = f"{self.index}:{self.limit}:{last}:{head}"
            return Page([row], cursor, progress=self.index / self.limit)
        return Page([row], self.next_game, progress=(self.index + 1) / self.limit)


def update_sources(members, db):
    return tuple(History(members, db).source(events) for events in (False, True))
