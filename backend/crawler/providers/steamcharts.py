"""SteamCharts 每款只取游戏页月表，录制只保存白名单数据。"""

import math
import re
from datetime import UTC

from ..core.sources import Page, ParseError, Source, Target

HOST = "steamcharts.com"
MONTHS = "January February March April May June July August September October November December".split()


def month_table(html):
    rows = []
    for tr in re.findall(r"<tr\b[^>]*>(.*?)</tr>", html, re.S | re.I):
        if "month-cell" not in tr:
            continue
        cells = [s.strip() for s in re.findall(r"<td\b[^>]*>(.*?)</td>", tr, re.S | re.I)]
        if len(cells) != 5:
            raise ParseError("月表列数不符")
        month, avg, _, _, peak = cells
        rows.append(dict(month=month, avg=float(avg.replace(",", "")), peak=int(peak.replace(",", ""))))
    return rows


def months(body):
    if not body:
        raise ParseError("没有月表")
    result = []
    for row in body:
        month, avg, peak = row["month"], row["avg"], row["peak"]
        if month != "Last 30 Days":
            name, year = month.split()
            if name not in MONTHS or not re.fullmatch("[0-9]{4}", year):
                raise ParseError("月份无效")
            month = f"{name} {year}"
        if (type(avg) not in (int, float) or not math.isfinite(avg) or avg < 0
                or type(peak) is not int or peak < 0):
            raise ParseError("月度在线无效")
        result.append(dict(month=month, avg=avg, peak=peak))
    return result


class History:
    def __init__(self, members, now):
        self.members = members
        self.now = now

    def source(self):
        return Source("steamcharts", HOST, self.path, self.sanitize, self.parse,
                      key=("appid", "part"), enabled=lambda: bool(self.members),
                      next_cursor=lambda: self.next_cursor, read_body=self.read_body,
                      target=lambda: Target(self.appid, "monthly", self.progress))

    def path(self, cursor):
        i, limit = 0, len(self.members)
        if cursor:
            if cursor.startswith("month:"):
                i, limit = map(int, cursor.split(":")[1:])
            else:
                # 旧游标每款有两页，已归档月表的游戏不用再取。
                page, _ = map(int, cursor.split(":"))
                i = (page + 1) // 2
        self.appid = self.members[i]
        self.next_cursor = f"month:{i + 1}:{limit}" if i + 1 < limit else None
        self.progress = (i + 1) / limit
        return f"/app/{self.appid}"

    def read_body(self, response):
        if response.status_code == 404:
            return None
        if response.text.lstrip().startswith("<"):
            return month_table(response.text)
        return response.json()

    def sanitize(self, body):
        if body is None:
            return None
        return months(body)

    def parse(self, body):
        row = dict(appid=self.appid, part="monthly", status="未收录" if body is None else "已收录")
        now = self.now().astimezone(UTC)
        if body is not None:
            row["months"] = []
            for item in body:
                if item["month"] == "Last 30 Days":
                    continue
                name, year = item["month"].split()
                month = f"{year}-{MONTHS.index(name) + 1:02d}"
                if month < now.strftime("%Y-%m"):
                    row["months"].append(dict(month=month, avg_players=item["avg"], peak_players=item["peak"]))
        return Page([row], self.next_cursor, progress=self.progress)
