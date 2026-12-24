"""数据源按页提供请求路径、脱敏方法与解析方法。"""

from dataclasses import dataclass
from datetime import datetime
from typing import Callable

API = "api.steampowered.com"
# 商店各来源共用同一个限速队列。
STORE = "store.steampowered.com"
Body = dict | list


class ParseError(ValueError):
    """只使用固定的诊断文案，避免把原始响应写进进度库。"""


@dataclass(frozen=True)
class Target:
    """可独立跳过的游戏或鉴赏家。多页对象按对象数计算覆盖率。"""
    appid: int | None
    part: str
    progress: float
    total: int | None = None
    curator_id: int | None = None


@dataclass(frozen=True)
class Page:
    rows: list[dict]
    cursor: str | None = None
    # 有来源时间的快照用该时间替代计划时间作为轮次。
    timestamp: datetime | None = None
    # 偏移量分页的来源在响应中回传本页起点，供框架核对请求游标。
    offset: int | None = None
    progress: float | None = None


@dataclass(frozen=True)
class Source:
    name: str
    host: str
    path: Callable[[str | None], str]
    sanitize: Callable[[Body], Body]
    parse: Callable[[Body], Page]
    key: tuple[str, ...] = ("appid",)
    enabled: Callable[[], bool] = lambda: True
    # 追踪池在构造请求时就知道下一页，不依赖响应中的分页信息。
    next_cursor: Callable[[], str | None] | None = None
    read_body: Callable | None = None
    target: Callable[[], Target | None] | None = None
