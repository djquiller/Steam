"""构造回放夹具：生成多游戏的回放输入，写到 contracts/fixtures/p1/，供清洗和采集测试使用。

为什么要构造：录制样本每类只有一两款游戏，只能测解析，测不到跨游戏的处理。
这里按录制样本脱敏后的响应体格式（status 和 body，另加请求标识 key）生成输入，
游戏取自录制的两页目录（backend/tests/samples/pool/），可以和目录当作同一个世界回放。
数值用固定种子按 appid 生成，和真实数据无关。

运行（项目根目录）：
    .\\.conda\\python.exe -B contracts\\tools\\generate\\fixtures.py           重新生成夹具
    .\\.conda\\python.exe -B contracts\\tools\\generate\\fixtures.py --check   只检查夹具是否和生成结果一致
"""

import calendar
import json
import math
import random
import sys
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "contracts/fixtures/p1"
REQUESTED_AT = datetime(2026, 12, 16, 4, 0, tzinfo=UTC)
STEAM = ZoneInfo("America/Los_Angeles")          # Steam 商店页面的发售日期按太平洋时间显示
CATALOG = ["backend/tests/samples/pool/catalog_00.json", "backend/tests/samples/pool/catalog_01.json"]

# SteamSpy all 分页每页 1000 条；最后一页之后返回空列表 []，表示没有更多。
SPY_PAGE = 1000
# SteamSpy 的拥有者区间（下限、上限），和真实接口一致。
OWNER_BUCKETS = [(0, 20_000), (20_000, 50_000), (50_000, 100_000), (100_000, 200_000), (200_000, 500_000),
                 (500_000, 1_000_000), (1_000_000, 2_000_000), (2_000_000, 5_000_000), (5_000_000, 10_000_000),
                 (10_000_000, 20_000_000), (20_000_000, 50_000_000), (50_000_000, 100_000_000),
                 (100_000_000, 200_000_000)]
# 不在目录夹具里的 appid：SteamSpy 会返回目录之外的应用（例如 DLC、已下架的游戏），管线要能忽略它们。
EXTRA_APPIDS = list(range(9_900_001, 9_900_021))


def catalog_items():
    items = []
    for rel in CATALOG:
        items += json.loads((ROOT / rel).read_text("utf-8"))["body"]["response"]["store_items"]
    return items


def review_count(item):
    rv = (item.get("reviews") or {}).get("summary_filtered") or {}
    return int(rv.get("review_count") or 0)


def fmt(n):
    return f"{n:,}"


def spy_row(appid, n, rng):
    """一款应用的 SteamSpy 字段。拥有者约为评测数的 20–60 倍，落进对应区间。"""
    owners = n * rng.uniform(20, 60)
    lo, hi = next(((lo, hi) for lo, hi in OWNER_BUCKETS if owners < hi), OWNER_BUCKETS[-1])
    # 约四分之一的应用在线为 0（不活跃），其余按评测数的 0.2%–5%。
    ccu = 0 if rng.random() < 0.25 else int(n * rng.uniform(0.002, 0.05)) + 1
    pos = int(n * rng.uniform(0.6, 0.95))
    return {"appid": appid, "positive": pos, "negative": max(n - pos, 0), "ccu": ccu,
            "average_forever": rng.randint(0, 3000), "average_2weeks": rng.randint(0, 300),
            "owners": f"{fmt(lo)} .. {fmt(hi)}"}


def steamspy():
    rows = []
    for item in catalog_items():
        appid = int(item["appid"])
        rng = random.Random(f"steamspy:{appid}")
        # 约 15% 的目录应用 SteamSpy 没有收录，用来测匹配率。
        if rng.random() < 0.15:
            continue
        rows.append(spy_row(appid, review_count(item), rng))
    for appid in EXTRA_APPIDS:
        rows.append(spy_row(appid, 1000, random.Random(f"steamspy:{appid}")))
    # 真实接口按拥有者降序；同区间内顺序不影响任何口径，这里按 appid 固定下来。
    rows.sort(key=lambda r: (-int(r["owners"].split(" .. ")[1].replace(",", "")), r["appid"]))
    pages = [rows[i:i + SPY_PAGE] for i in range(0, len(rows), SPY_PAGE)]
    files = {f"steamspy/page_{i}": {"status": 200, "body": {str(r["appid"]): r for r in page}}
             for i, page in enumerate(pages)}
    files[f"steamspy/page_{len(pages)}"] = {"status": 200, "body": []}
    return files


# ================================================================ 逐款历史和推荐数据
#
# 时钟：全量分析日期 2026-12-16（北京时间），最后一个过完的月份是 2026-11。
# 请求标识（每类数据源写进一个 JSONL，没有对应标识的请求一律按 404 回放）：
#   steamcharts/<appid>        SteamCharts 游戏页月表（已解析成行，和录制样本 steamcharts/monthly.json 相同）
#   histogram/<appid>          评测直方图（rollups 含当月未满的桶，recent 是近 30 天逐日）
#   events/<appid>             更新公告，一页就是完整历史（不足 50 条，没有下一页）
#   curators/groups_<start>    鉴赏家列表分页，每页 50 个
#   curators/<curator_id>_<start>  鉴赏家推荐分页，每页 50 条，按日期降序
#   morelike/<appid>           官方「更多类似」列表（已解析成 appid 列表，可能有重复和查询游戏本身）

ANALYSIS = date(2026, 12, 16)
LAST_DONE = 2026 * 12 + 10          # 2026-11 的月序号（年 × 12 + 月 − 1）
MONTHS_EN = ["January", "February", "March", "April", "May", "June", "July", "August", "September",
             "October", "November", "December"]


def midx(d):
    return d.year * 12 + d.month - 1


def month_start(i):
    return date(i // 12, i % 12 + 1, 1)


def ts(d, hour=0, minute=0):
    return calendar.timegm((d.year, d.month, d.day, hour, minute, 0))


def world():
    """目录夹具里已发售的游戏，只解析构造夹具要用的字段。"""
    games = []
    for item in catalog_items():
        rel = item.get("release") or {}
        if (item.get("type") != 0 or item.get("success", 1) != 1 or rel.get("is_coming_soon") or rel.get("is_preorder")
                or (rel.get("steam_release_date") or 0) > REQUESTED_AT.timestamp()):
            continue
        stamps = [rel[k] for k in ("steam_release_date", "original_steam_release_date") if rel.get(k)]
        n = review_count(item)
        tags = sorted(((t["tagid"], t["weight"]) for t in item.get("tags") or []), key=lambda t: (-t[1], t[0]))
        games.append({
            "appid": item["appid"], "n": n, "tags": tags, "top5": [t for t, _ in tags[:5]],
            "primary": tags[0][0] if tags else None,
            "date": datetime.fromtimestamp(min(stamps), STEAM).date() if stamps else None,
            "rate": item["reviews"]["summary_filtered"]["percent_positive"] / 100 if n > 0 else None,
        })
    return sorted(games, key=lambda g: g["appid"])


def online_games(games):
    """有 SteamCharts 月表的游戏：2023 年及以前发售的全部，加上 2024 年的 45 款和 2025 年上半年的 20 款。"""
    rng = random.Random("steamcharts:pick")
    old = [g for g in games if g["date"].year <= 2023]
    y24 = [g for g in games if g["date"].year == 2024]
    y25 = [g for g in games if g["date"].year == 2025 and g["date"].month <= 6]
    return sorted(old + rng.sample(y24, 45) + rng.sample(y25, 20), key=lambda g: g["appid"])


def curve(shape, t, p, rng_r):
    """归一化月均（相对早期峰值）。"""
    kind, tau, rebound_at, rebound_level = shape
    if t < p:
        return 0.5 + 0.5 * (t + 1) / (p + 1)
    if t == p:
        return 1.0
    if kind == "burst":
        return max(0.03, math.exp(-(t - p) / tau))
    if kind == "evergreen":
        return 0.62 + 0.38 * math.exp(-(t - p) / 10)
    # revival：先衰退到 0.1 左右，rebound_at 起回流并缓慢上升
    if rebound_at is None or t < rebound_at:
        return max(0.08, math.exp(-(t - p) / tau))
    return rebound_level * (1 + 0.04 * (t - rebound_at))


def steamcharts(g):
    rng = random.Random(f"steamcharts:{g['appid']}")
    r0 = midx(g["date"])
    T = LAST_DONE - r0
    kind = rng.choices(["burst", "evergreen", "revival"], [5, 3, 3])[0]
    p = rng.choice([0, 0, 1, 2]) if kind == "burst" else rng.choice([0, 1, 3, 4])
    rebound_at, level = None, None
    if kind == "revival" and T >= 14:
        rebound_at = T - rng.randint(3, 8)
        # 约五分之一的回春型回流超过早期峰值，峰值落在最近 12 个月里，保留率算不出
        level = rng.uniform(1.15, 1.4) if rng.random() < 0.2 else rng.uniform(0.3, 0.6)
    shape = (kind, rng.uniform(2, 5), rebound_at, level)
    base = max(60.0, g["n"] * rng.uniform(0.05, 0.3))
    # 第一个有数据的月份相对发售月的偏移：多数为 0，少数 ±1，少数晚 2–5 个月（不进 D7 样本）
    off = rng.choices([0, 1, -1, 2, 4], [70, 10, 6, 8, 6])[0]
    months = {}
    for t in range(off, T + 1):
        v = base * curve(shape, max(t, 0), p, rng) * rng.uniform(0.95, 1.05)
        months[t] = round(max(v, 1.0), 2)
    drop = rng.random()
    if drop < 0.08:                       # 大量缺月：覆盖率不足
        for t in rng.sample(sorted(months), int(len(months) * 0.4)):
            del months[t]
    elif drop < 0.18:                     # 第 0–12 个月缺 3 个月：覆盖率 10/13，正好达标
        early = [t for t in sorted(months) if 0 <= t <= 12]
        for t in rng.sample(early, min(3, len(early))):
            del months[t]
    elif drop < 0.24:                     # 最近 6 个月缺 2 个：斜率算不出
        for t in rng.sample(range(T - 5, T + 1), 2):
            months.pop(t, None)
    rows = [{"month": "Last 30 Days", "avg": round(base * 0.5, 2), "peak": int(base)}]
    for t in sorted(months, reverse=True):
        m = month_start(r0 + t)
        rows.append({"month": f"{MONTHS_EN[m.month - 1]} {m.year}", "avg": months[t],
                     "peak": int(months[t] * rng.uniform(1.4, 1.9))})
    return {"status": 200, "body": rows}, months


SALE = {1, 6, 7, 12}


def updates(g, months):
    """评测直方图和更新公告。months 是这款游戏的 SteamCharts 月均（只用来挑一款「没有对照」的游戏）。"""
    rng = random.Random(f"updates:{g['appid']}")
    r0 = midx(g["date"])
    T = LAST_DONE - r0
    weekly = g["date"] >= date(2025, 1, 1)
    nocontrol = g["appid"] == NOCONTROL
    # 每月的重大更新、常规更新、小更新和其他公告
    events, major_months = [], set()
    for t in range(0, T + 1):
        lam = 0.6 if t <= 6 else 0.25
        kinds = []
        if rng.random() < (0.12 if t <= 12 else 0.05):
            kinds.append(14)
        kinds += [12] * (rng.random() < lam) + [13] * (rng.random() < lam / 2) + [28] * (rng.random() < 0.1)
        if nocontrol:
            kinds = [14] if t == NOCONTROL_MONTH else []
        for k in kinds:
            if k == 14:
                major_months.add(t)
            events.append((t, k))
    if len(events) > 45:                  # 一页放得下：多出来的先丢小更新和其他
        extra = len(events) - 45
        for i in [i for i, (t, k) in enumerate(events) if k in (12, 28)][::-1][:extra]:
            events[i] = None
        events = [e for e in events if e]
    out = []
    for i, (t, k) in enumerate(events):
        m = month_start(r0 + t)
        day = rng.randint(8, 22)
        start = ts(date(m.year, m.month, day), rng.randint(2, 12), rng.randint(0, 59))
        out.append({"gid": str(7_000_000_000_000_000 + g["appid"] * 1000 + i), "event_name": f"构造公告 {i + 1}",
                    "event_type": k, "rtime32_start_time": start, "votes_up": rng.randint(0, 500),
                    "votes_down": rng.randint(0, 80), "announcement_body": {"posttime": start + rng.randint(5, 90)}})
    out.sort(key=lambda e: -e["rtime32_start_time"])
    # 每月评测：发售初期多，之后少；重大更新的下一个月好评率略升
    rate0 = g["rate"] if g["rate"] is not None else 0.75
    per_month = {}
    for t in range(0, T + 2):             # 含当月未满的 2026-12
        n = max(0, int(rng.uniform(4, 60) * (3 if t <= 2 else 1)))
        if nocontrol:
            n = 40 if (t - NOCONTROL_MONTH) in (-1, 1) else 4
        rate = min(0.99, max(0.2, rate0 + rng.uniform(-0.08, 0.08) + (0.05 if (t - 1) in major_months else 0)))
        up = int(round(n * rate))
        per_month[t] = (up, n - up)
    rollups = []
    if not weekly:
        for t, (up, down) in per_month.items():
            rollups.append({"date": ts(month_start(r0 + t)), "recommendations_up": up, "recommendations_down": down})
        rtype = "month"
    else:
        # 周桶：从发售日所在周的周一起，每周取所在月份的月评测数的 7/30
        d = g["date"] - timedelta(days=g["date"].weekday())
        while d <= date(2026, 12, 14):
            t = midx(d) - r0
            up, down = per_month.get(max(t, 0), (0, 0))
            rollups.append({"date": ts(d), "recommendations_up": int(up * 7 / 30 + 0.5),
                            "recommendations_down": int(down * 7 / 30 + 0.5)})
            d += timedelta(days=7)
        rtype = "week"
    recent = [{"date": ts(date(2026, 11, 16) + timedelta(days=i)), "recommendations_up": rng.randint(0, 9),
               "recommendations_down": rng.randint(0, 3)} for i in range(30)]
    hist = {"status": 200, "body": {"success": 1, "results": {"rollup_type": rtype, "rollups": rollups,
                                                              "recent": recent}}}
    return hist, {"status": 200, "body": {"success": 1, "events": out}}


# 「有效事件、但没有有效对照」的那款游戏：只在重大更新前后两个月有足够评测
NOCONTROL, NOCONTROL_MONTH = None, None


def pick_nocontrol(sc_games, monthly):
    """挑一款 2024 年发售、第 10 个月不在特卖窗口、前后两个月都有月均的游戏。"""
    for g in sc_games:
        if g["date"].year != 2024:
            continue
        r0 = midx(g["date"])
        for t in range(8, 20):
            win = [(r0 + t + d) % 12 + 1 for d in (-1, 0, 1)]
            if not SALE & set(win) and all((t + d) in monthly[g["appid"]] for d in (-1, 1)):
                return g["appid"], t
    raise RuntimeError("找不到合适的游戏")


def online_and_updates():
    global NOCONTROL, NOCONTROL_MONTH
    games = world()
    sc_games = online_games(games)
    files, monthly = {}, {}
    for g in sc_games:
        files[f"steamcharts/{g['appid']}"], monthly[g["appid"]] = steamcharts(g)
    NOCONTROL, NOCONTROL_MONTH = pick_nocontrol(sc_games, monthly)
    # 2020 年及以后发售的游戏都有直方图和公告；另有 15 款没有 SteamCharts 的游戏也有（D6 里按未收录剔除）
    rng = random.Random("updates:pick")
    no_sc = [g for g in games if g["date"].year >= 2020 and g["date"] <= date(2025, 11, 30)
             and f"steamcharts/{g['appid']}" not in files]
    for g in [g for g in sc_games if g["date"].year >= 2020] + rng.sample(no_sc, 15):
        files[f"histogram/{g['appid']}"], files[f"events/{g['appid']}"] = \
            updates(g, monthly.get(g["appid"], {}))
    return files


def cosine(a, b):
    da, db = dict(a), dict(b)
    dot = sum(w * db.get(t, 0) for t, w in da.items())
    return dot / math.sqrt(sum(w * w for w in da.values()) * sum(w * w for w in db.values()))


def curators_and_morelike():
    games = world()
    by_id = {g["appid"]: g for g in games}
    cand = [g for g in games if g["rate"] is not None and g["rate"] >= 0.7 and g["n"] >= 50]
    non_cand = [g for g in games if g not in cand]
    files = {}
    # ---- 鉴赏家：80 个，各自偏好 2 个常见主要标签
    common = [t for t, _ in Counter(g["primary"] for g in cand).most_common(12)]
    ids = [9_100_001 + i * 7 for i in range(80)]
    groups = [{"curator_id": cid, "name": f"构造鉴赏家 {i + 1:02d}", "followers": 90_000 - i * 1_000}
              for i, cid in enumerate(ids)]
    for start in range(0, len(groups), 50):
        files[f"curators/groups_{start}"] = {"status": 200, "body": {
            "start": start, "pagesize": 50, "total_count": len(groups), "items": groups[start:start + 50]}}
    for i, cid in enumerate(ids):
        rng = random.Random(f"curator:{cid}")
        fav = set(rng.sample(common, 2))
        liked = [g for g in cand if fav & set(g["top5"])]
        size = rng.choice([4, 8, 12, 15, 20, 25, 30, 40, 55, 70])
        items, seen = [], []
        for _ in range(size):
            x = rng.random()
            if x < 0.75 and liked:
                appid = rng.choice(liked)["appid"]
            elif x < 0.9:
                appid = rng.choice(cand)["appid"]
            elif x < 0.95:
                appid = rng.choice(non_cand)["appid"]
            else:
                appid = 9_800_000 + rng.randint(0, 50) * 10      # 不在目录里的应用
            if seen and rng.random() < 0.06:                     # 对同一游戏的旧条目
                appid = rng.choice(seen)
            seen.append(appid)
            att = rng.choices(["recommended", "informational", "not_recommended"], [70, 20, 10])[0]
            day = date(2019, 1, 1) + timedelta(days=rng.randint(0, (date(2026, 12, 10) - date(2019, 1, 1)).days))
            items.append({"appid": appid, "attitude": att, "review_date": day.isoformat()})
        if i % 10 == 3:                                          # 同一天、态度不同的重复条目：按推荐、信息性、不推荐取第一种
            for e in [e for e in items if e["appid"] in {x["appid"] for x in items[-6:]}][-2:]:
                other = "not_recommended" if e["attitude"] != "not_recommended" else "informational"
                items.append(dict(e, attitude=other))
        items.sort(key=lambda e: (e["review_date"], e["appid"], e["attitude"]), reverse=True)
        for start in range(0, len(items), 50):
            files[f"curators/{cid}_{start}"] = {"status": 200, "body": {
                "start": start, "pagesize": 50, "total_count": len(items), "items": items[start:start + 50]}}
    # ---- 「更多类似」：260 款追踪池游戏有列表，其余按 404
    rng = random.Random("morelike:pick")
    picked = sorted(rng.sample(games, 260), key=lambda g: g["appid"])
    for k, g in enumerate(picked):
        r = random.Random(f"morelike:{g['appid']}")
        top5 = set(g["top5"])
        near = sorted((c for c in cand if c is not g and top5 & set(c["top5"])),
                      key=lambda c: (-cosine(g["tags"][:20], c["tags"][:20]), c["appid"]))[:40]
        if k % 17 == 0:                                         # 过滤后为空：不可评估
            lst = [c["appid"] for c in r.sample(non_cand, 12)]
        else:
            lst = [c["appid"] for c in r.sample(near, min(len(near), r.randint(4, 14)))]
            lst += [c["appid"] for c in r.sample(cand, 8)]
            lst += [c["appid"] for c in r.sample(non_cand, 6)]
            lst += [9_800_000 + r.randint(0, 50) * 10]
            r.shuffle(lst)
        lst.insert(r.randint(0, len(lst)), g["appid"])          # 查询游戏本身
        lst += lst[: r.randint(0, 4)]                            # 重复项
        files[f"morelike/{g['appid']}"] = {"status": 200, "body": lst}
    return files


def build():
    return {**steamspy(), **online_and_updates(), **curators_and_morelike()}


def bundle():
    """每类夹具合成一个 JSONL，一行是一次请求的应答，key 是请求标识。"""
    texts = {}
    for name, obj in build().items():
        folder, key = name.split("/")
        line = json.dumps({"key": key, **obj}, ensure_ascii=False, separators=(",", ":")) + "\n"
        texts[f"{folder}.jsonl"] = texts.get(f"{folder}.jsonl", "") + line
    return texts


def main():
    files = bundle()
    if "--check" in sys.argv:
        bad = [p for p, text in files.items() if not (OUT / p).exists() or (OUT / p).read_text("utf-8") != text]
        print("夹具是最新的" if not bad else f"夹具和生成结果不一致：{bad}")
        sys.exit(1 if bad else 0)
    for p, text in files.items():
        path = OUT / p
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")
    print(f"已写入 {len(files)} 个夹具文件到 {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
