# 运行约定

本文是采集和清洗的约定。

## 1. 回放夹具

- **用途**：录制样本每类只有一两款游戏，只够测解析。清洗测试需要多游戏的输入，由 `tools/generate/fixtures.py` 按固定种子构造，写到 `fixtures/p1/`。
- **时钟**：目录采集时间和清洗时钟都是 2026-12-16T04:00:00Z。
- **格式**：每类数据源一个 JSONL，一行是一次请求的应答。`key` 是请求标识，`status` 和 `body` 与录制样本相同，body 是脱敏后的响应体格式。没有对应 `key` 的请求按 404 回放。
- **世界**：游戏取自录制的两页目录，数值和真实数据无关。
- **内容**：
  - `steamspy.jsonl`：`page_<n>`，SteamSpy all 分页，最后一页是空列表。
  - `steamcharts.jsonl`：`<appid>`，游戏页月表，已解析成行。
  - `histogram.jsonl`：`<appid>`，评测直方图，rollups 含当月未满的桶。
  - `events.jsonl`：`<appid>`，更新公告，一页就是完整历史。
  - `curators.jsonl`：`groups_<start>` 和 `<curator_id>_<start>`，每页 50 条，推荐按日期降序。
  - `morelike.jsonl`：`<appid>`，「更多类似」列表，已解析成 appid 列表，可能有重复项和查询游戏本身。

## 2. 数据冻结与一次性采集

- **启动**。双击 `backend/scripts/crawler.cmd` 顺序运行商店目录、标签和分类字典、Fronkon 固定整表、游戏详情、更多类似、历史评测直方图、历史月度在线、历史更新公告、鉴赏家。逐款请求共用第一步选出的追踪池，范围为已发售游戏按评测数降序、appid 升序前 2,000 款。鉴赏家另取关注数前 1,000 个群组。
- **批次**。待验收批次写入 `data/pending/<批次名>/`。同名续采跳过已完成来源。验收后冻结并退出，记录跳页数，等待作者确认后再发布。分析不随采集启动。
- **正式输入**。仅使用配套的 `data/raw/` 与 `data/crawler/`。每个来源只选择本批最后一个成功轮次，同轮页面按业务键去重，更新公告也不跨轮拼接。历史记录缺页时应说明覆盖范围，不用旧批次补值。
- **冻结时刻 T_f** 取 `data/crawler/manifest.json` 的 `finished_at`。清洗使用这一时钟。起止时间、各来源实际采集时间和外部数据集版本分别记录，不能将所有记录视为同一时点的观测。录制样本沿用测试时钟。
- **采集的数据**分两类：
  - 横截面：最后一轮完整的商店目录、SteamSpy 公开数据集、「更多类似」、鉴赏家推荐（硬件调查 12-19 删除）；
  - 逐款历史数据：steamcharts 月表、评测月度时序、更新公告，按各来源实际返回的历史范围统计。
- **不再使用**：在线快照（steamcharts 近 30 天小时级、KeremTT）、评测近 30 天逐日数据、12-14 起每天重复采的目录快照。原来按「公开数据集提供 10-01 至 12-13、自采提供 12-14 起」拼接的时间范围随之取消。
- **SteamSpy 换成公开数据集**：
  - 来源 id 仍为 `steamspy`，许可说明见 `sources.json`。
  - 数据取 Hugging Face 数据集 `FronkonGames/steam-games-dataset` 的 `games.csv`，固定在修订 `6acd6844251afcc943146b3c8d482c9e571062fd`（2026-12-13）。匿名下载 1 次，不登录。
  - 自采的 SteamSpy 分页不再使用，也不和公开数据混用，避免两个时点的估算拼在一起。
  - 字段对应：

    | FronkonGames 列 | 对应的 SteamSpy 字段 |
    |---|---|
    | `AppID` | `appid` |
    | `Estimated owners`（形如 `0 - 20000`） | `owners`，按 SteamSpy 的区间格式解析出上下限 |
    | `Peak CCU` | `ccu` |
    | `Positive`、`Negative` | `positive`、`negative` |
    | `Average playtime forever`、`Median playtime forever` | `average_forever`、`median_forever`（分钟） |

  - 一个 appid 出现多行时取第一行。
- ~~**KeremTT**~~：12-19 删除，随在线快照取消。

## 3. 时间、数值和清洗取数

- **时间**：一律是带 Z 的 UTC ISO 8601，例如 `2026-12-13T11:50:00Z`。
- **日期划分**：「今日」「每天」按北京时间的日期。例外：API 调用计数按 UTC 自然日，发售日期按太平洋时间（见下面「发售日期」）。
- **价格**：人民币元，保留两位小数。免费游戏的原价为 0，`is_free` 为 true；拿不到价格时为 null。
- **免费**：是否免费只看商店的免费标记，查不到时为 null，不按现价推断。
- **比率**：一律是 0–1 的小数。折扣 `discount` 表示降价幅度，0.75 表示降价 75%。
- **计数**：人数、次数、条数都是整数。
- **中位数和分位数**：一律取精确值，线性插值，即 Spark SQL 的 `percentile(col, p)`，与 numpy 默认的 linear 方法相同；偶数个时中位数取中间两个的平均。不用 `percentile_approx`。
- **标签排序**：游戏的标签按权重降序排，权重相同时按 tagid 升序。「前 5 标签」取这样排好的前 5 个，「主要标签」取第 1 个。不依赖商店返回的数组顺序，这样前 5 标签只由权重和 tagid 决定。
- **清洗层取数**：清洗层从全市场目录（`IStoreQueryService/Query`，简体中文、国区）的商店条目里取字段。评测数、好评率、原价和发售日期都按下面的取法。
  - **游戏和已发售**：
    - `type` 为 0 的是游戏。
    - 已发售：`release.is_coming_soon` 和 `release.is_preorder` 都不为 true，并且 `steam_release_date`（有的话）不晚于本轮目录的采集时间。
  - **发售日期**：
    - 取 `release.steam_release_date` 和 `release.original_steam_release_date` 中较早的一个，换算成太平洋时间（`America/Los_Angeles`，含夏令时）的日期。
    - 为什么用太平洋时间：Steam 商店页面按这个时区显示发售日期。12-22 用追踪池里 1,992 款游戏的官方显示日期核对 `steam_release_date`，太平洋时间全部一致，UTC 为 85%，北京时间为 39%。其中 231 款从抢先体验转正，本项目按首次上架算，所以比商店显示的正式版日期早。按发售日期划分的年份、月份、星期和 ISO 周都随它。
    - 为什么取较早的：游戏从抢先体验转为正式版后，`steam_release_date` 会改成正式版的日期，但评测从首次上架就开始积累，所以按首次上架算。
    - `original_release_date` 是 Steam 之外的首发日期，不用。
    - 字段值为 0 时，按没有这个字段处理。12-15 实测，全市场目录里有 24 款已发售游戏的 `steam_release_date` 为 0，它们都没有 `original_steam_release_date`。
    - 两个字段都没有时，发售日期为 null。
  - **评测数和好评率**：评测数取 `reviews.summary_filtered.review_count`，好评率取 `percent_positive ÷ 100`。评测数为 0 时，好评率为 null。
  - **简体中文评测**：
    - 简中评测数取 `reviews.summary_language_specific.review_count`，简中好评率取 `percent_positive ÷ 100`。
    - 只有简中评测达到 200 条的游戏，才有这个字段。12-22 实测，总评测不到 2,000 条的游戏也一律没有。缺这个字段只表示「没有简中汇总」，不能推断简中评测不足 200 条，也不当作 0 条。
  - **月度评测**：取自评测直方图。商店给月数据时直接使用；只给周数据时，按这一周 7 天落在各月的天数比例拆到所在月份，例如 3-31 开始的一周，1/7 计入 3 月、6/7 计入 4 月。拆分后的好评数和差评数保留小数，并标记 `from_weekly`。没有数据的月份保持缺失。
  - **支持简体中文**：`supported_languages` 里 `elanguage` 为 6 的那一项，`supported`、`full_audio`、`subtitles` 中任一项为 true，就算支持。缺 `supported_languages` 时为 null。
  - **国区原价和折扣**：
    - 原价：打折时取 `best_purchase_option.original_price_in_cents`；不打折时没有这个字段，取 `final_price_in_cents`。都除以 100，单位是元。
    - 折扣取 `discount_pct ÷ 100`，没有这个字段时为 0。
    - 免费标记为 true 时，原价为 0。
    - 付费游戏没有 `best_purchase_option` 时，原价为 null。
  - **公司名归一化**：开发商和发行商的名称都按下面的规则处理。
    - 空白：去掉首尾的空白，把中间连续的空白合成一个空格。空白按 Unicode 判断，即 Java 正则的 `(?U)\s`。
    - 大小写：经过上一步后，只有大小写不同的名称算同一家公司。
    - 显示名：取这家公司出现在最多游戏里的那种写法。游戏数相同时，按 Unicode 码位比较，取最小的写法。
    - 同一款游戏里归一化后相同的名称只算一次。处理后为空的名称丢弃。
  - **标签名**：一律使用 Steam 官方中文名，不改写。
  - **成人向内容**：清洗不标记、不剔除，统计照算。

## 4. 采集状态

采集时由爬虫每 60 秒写到该批次的 `results/meta.json`，单独导入公开数据集后也会更新，供作者直接查看。

- **KPI**：

  | key | 内容 |
  |---|---|
  | `daemon_heartbeat_at` | 采集引擎最近一次心跳 |
  | `api_calls_today` | 今日 API 调用数（UTC 日） |
  | `api_degradation` | 降级状态，value 是「正常」「一级降级」「二级降级」之一 |
  | `records_today` | 今日新增记录数 |
  | `pool_size` | 追踪池规模，detail 为 null |

- **数据块**：
  - `meta.sources`：每个数据源一行，顺序同 `public/sources.json`。内容有状态、最近成功时间、累计和今日记录数、当前轮次及进度、下次计划请求时间。所有数据源都是一次性任务：采完以后当前轮次、进度和下次计划时间都为 null；失败时下次计划时间是重试时间。
  - `meta.degradation`：最近 7 天的降级事件，按时间降序。
- **显示名**：
  - 数据源状态 `status`：`ok` 正常，`failing` 失败，`degraded` 降级中，`not_started` 未开始。
  - 降级级别 `level`：`none` 正常，`level1` 一级降级，`level2` 二级降级。
