"""商店游戏详情。"""

from .catalog import project
from ..core.sources import Page, Source, Target, STORE


DETAILS = {"developers": [str], "publishers": [str],
           "platforms": {"windows": bool, "mac": bool, "linux": bool},
           "release_date": {"coming_soon": bool, "date": str}}


class Details:
    def __init__(self, members):
        self.members = members

    def source(self):
        return Source("steam_appdetails", STORE, self.path, self.sanitize, self.parse,
                      enabled=lambda: bool(self.members), next_cursor=lambda: self.next_game,
                      target=lambda: Target(self.appid, "details", self.end / self.limit))

    def path(self, cursor):
        i, self.limit = map(int, cursor.split(":")) if cursor else (0, len(self.members))
        self.appid = self.members[i]
        self.end = i + 1
        self.next_game = f"{self.end}:{self.limit}" if self.end < self.limit else None
        return (f"/api/appdetails?appids={self.appid}&cc=cn&l=schinese"
                "&filters=developers,publishers,platforms,release_date")

    def sanitize(self, body):
        key = str(self.appid)
        item = body[key]
        clean = project(item, {"success": bool})
        if clean["success"]:
            clean["data"] = project(item["data"], DETAILS)
        return {key: clean}

    def parse(self, body):
        item = body[str(self.appid)]
        row = dict(item.get("data", {}), appid=self.appid, success=item["success"])
        return Page([row], self.next_game, progress=self.end / self.limit)
