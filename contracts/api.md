# 接口约定

本文约定分析结果的接口：分析作业写出哪些结果文件，只读 API 提供哪些路径，每个响应有哪些字段、按什么口径计算。画什么图以[规格](../docs/spec.md)「分析与可视化大屏」为准，清洗表的取数以[运行约定](conventions.md)为准。本文与规格冲突时以规格为准，并修正本文。机器可读的 Schema、样例和校验模块按本文编写，见第 6 节。

## 1. 运行方式

- **分析**：双击 `backend/scripts/analyze.cmd` 手动运行一次 Spark 作业。作业先校验清洗清单，校验不通过就停下，提示先运行清洗，不自动重新清洗；通过后从 `data/clean/` 计算全部结果，写到 `data/results/`。采集、清洗和 API 都不会自动启动它。
- **结果文件**：除推荐系统外，每个接口对应一个 `data/results/<代号>.json`，内容就是完整的响应体，API 原样返回。另有两个文件不直接返回：
  - `recommender_games.json`：追踪池每款游戏的搜索信息和前 10 个推荐，供搜索接口和单款推荐接口使用，格式由后端自定。
  - `analysis.json`：本次分析的清单，记录所用清洗清单 `data/clean/manifest.json` 的 SHA-256，以及各结果文件的 SHA-256 和 `generated_at`。
  - 各文件都用 `write_result` 在同目录原子替换，`analysis.json` 最后写。采集状态 `meta.json` 也在这个目录，不经 API 提供。
- **API**：双击 `backend/scripts/api.cmd` 启动。FastAPI，只监听 `127.0.0.1:8765`，路径前缀 `/api/v1`，只有 GET。
  - 启动时读入 `analysis.json` 列出的结果文件，核对清洗清单和各文件的摘要。不一致就拒绝启动，提示重新运行分析。运行中不重读文件，不读清洗表，不启动 Spark。
  - `analysis.json` 不存在，或者没有列出某个接口的结果文件时，该接口返回 not_ready（见 3.2）。各方向逐个实现时，未实现的 Tab 显示空态。
  - 测试自行用临时端口启动 API，不占用 8765。
- **前端**：单个 HTML 文件 `frontend/index.html`，由 API 在 `/` 提供，与接口同源。页面引用的图表库是 `frontend/vendor/echarts.min.js`（ECharts 5.6.0），由 API 在 `/vendor/echarts.min.js` 提供。API 启动时读入这两个文件，文件不存在时对应路径返回 404（not_found）。页面用相对路径请求 `/api/v1/…`，不写死主机和端口；字体用系统自带的非衬线体，页面不请求外网。双击 `backend/scripts/dashboard.cmd` 启动 API，开始监听后用默认浏览器打开大屏；`api.cmd` 只启动，不打开浏览器。

## 2. 接口一览

| 代号 | 路径 | 用途 |
|---|---|---|
| `overview` | `/api/v1/overview` | 页头指标卡 |
| `supply` | `/api/v1/supply` | ① 供给趋势 |
| `concentration` | `/api/v1/concentration` | ② 市场集中度 |
| `opportunity` | `/api/v1/opportunity` | ③ 赛道机会 |
| `features` | `/api/v1/features` | ④ 功能投入 |
| `pricing` | `/api/v1/pricing` | ⑤ 定价区间 |
| `discounts` | `/api/v1/discounts` | ⑥ 折扣节奏 |
| `timing` | `/api/v1/timing` | ⑦ 发售档期 |
| `lifecycle` | `/api/v1/lifecycle` | ⑧ 运营周期 |
| `curators` | `/api/v1/curators` | ⑨ 鉴赏家投放 |
| `recommender` | `/api/v1/recommender` | ⑩ 默认游戏和召回率折线图 |
| `recommender-search` | `/api/v1/recommender/search?q=<关键词>` | ⑩ 搜索框 |
| `recommender-game` | `/api/v1/recommender/games/<appid>` | ⑩ 关系网络图和推荐列表 |

前 11 个接口的结果文件名就是代号，例如 `supply.json`。后两个接口读 `recommender_games.json`，它们和 `recommender` 同时就绪。

## 3. 通用格式

### 3.1 信封

所有 HTTP 200 的响应都是同一种信封（本文的示例为便于阅读做了缩进，数值仅示意）：

```json
{
  "status": "ok",
  "generated_at": "2026-12-24T08:00:00Z",
  "data_as_of": "2026-12-22T07:21:26Z",
  "notice": null,
  "data": {}
}
```

| 字段 | 规则 |
|---|---|
| `status` | `ok` 或 `not_ready` |
| `generated_at` | 本次分析写完结果的时间。同一次分析的各接口相同 |
| `data_as_of` | 冻结时刻 T_f，即 `data/crawler/manifest.json` 的 `finished_at`，截到整秒 |
| `notice` | 给用户看的提示。ok 时为 null |
| `data` | ok 时是对象，结构见第 5 节。not_ready 时为 null |

### 3.2 not_ready

结果还没生成时，返回 200 和下面的信封，前端按空态显示 `notice`：

```json
{"status": "not_ready", "generated_at": null, "data_as_of": null, "notice": "分析结果尚未生成，请先运行分析。", "data": null}
```

带参数的接口先检查参数格式，格式错误返回 400；再判断结果是否就绪；就绪后才检查 appid 是否在追踪池。

### 3.3 错误

4xx 和 5xx 的响应体一律是 `{"error": 代码, "message": 中文说明}`，替换 FastAPI 默认的 `{"detail": …}`。

| error | 状态码 | 场景 |
|---|---|---|
| `bad_request` | 400 | 参数不合法：`appid` 不是正整数，`q` 去掉首尾空白后超过 100 个字符 |
| `not_found` | 404 | 路径不存在；`appid` 不在追踪池 |
| `method_not_allowed` | 405 | 请求方法不是 GET |
| `internal_error` | 500 | 未预期的错误。message 不含堆栈和本机路径 |

```json
{"error": "not_found", "message": "appid 1234567 不在追踪池内。"}
```

未约定的查询参数一律忽略。

### 3.4 数值和文字

- **JSON**：UTF-8，不转义中文，不缩进，分隔符不带空格。不出现 NaN 和 Infinity，没有定义的值写 null。单个响应不超过 300 KB。
- **时间**：带 Z 的 UTC ISO 8601，精确到秒，例如 `2026-12-22T07:21:26Z`。日期写成 `2026-12-21`。
- **数值**：比率是 0–1 的小数；价格是人民币元，最多两位小数；计数是整数；中位数和分位数按运行约定第 3 节取精确值，可能带小数。接口不做舍入，显示格式由前端决定。
- **评测数**：接口给原始评测数，不加 1。画对数轴时由前端按「评测数 + 1」画。分位数用线性插值，加 1 后仍是对应的分位数，所以前端可以直接加。
- **顺序**：数组已按显示顺序排好，前端不重排。排序规则见各接口，同值时按 id（appid、tagid、curator_id）升序。
- **文字**：给用户看的文字都用中文，包括 label、note、notice、conclusion、detail 和 message。机器读的取值（key、status、error、format）用英文。文字里的整数带千位分隔符，年份、appid 和日期除外；比率写成百分数，保留 1 位小数；不是整数的中位数保留 1 位小数。

### 3.5 通用对象

| 对象 | 字段 |
|---|---|
| 游戏 | `{appid, name}`。`name` 取 games 表的 `name` |
| 标签 | `{tagid, name}`。`name` 是 Steam 官方中文名 |
| 分档 | `{key, label, …}`。`key` 是机器读的档名，`label` 是显示名，取值见第 4 节 |
| 箱线 | `{low, q1, median, q3, high}`。`q1`、`median`、`q3` 是 25%、50%、75% 分位数，`low`、`high` 是须线两端，取 5% 和 95% 分位数（作者 12-23 确认）。不输出离群点 |

### 3.6 分析 Tab 的 data

`supply` 到 `curators` 这 9 个接口的 `data` 结构相同：

| 字段 | 规则 |
|---|---|
| `main` | 主图 |
| `side` | 副图。规格写明无副图的 ③、⑤ 为 null |
| `conclusion` | Tab 底部的一句结论，写这张图支持的商业判断。分析作业按该 Tab 的模板，用本次结果填数生成，引用的数字必须与 data 一致。模板在实现该 Tab 时补进第 5 节 |

每张图（`main` 和 `side`）都有：

| 字段 | 规则 |
|---|---|
| `n` | 进入这张图的游戏数。另有说明的以各图为准 |
| `note` | 图上的注释，例如「不代表因果」和价格快照说明。没有时为 null |

其余字段各图不同，见第 5 节。图标题、轴名和象限名是固定文字，写在前端；分档名、功能名和注释跟口径有关，由接口给出。

## 4. 共用口径

规格「分析与可视化大屏」没有写明的细节，按下面处理。

- **范围**：没注明范围的统计用 games 表的全部游戏，它们都已发售。
- **付费游戏**：`is_free` 为 false 的游戏。涉及原价或折扣的统计（指标卡、⑤、⑥）再去掉原价为 null 的，称为「有价付费游戏」。原价为 null 的游戏没有购买选项，清洗时折扣记为 0，算进去会被当成不打折。
- **正在打折**：`discount` 大于 0。
- **价格快照日期**：prices 表的 `date`，本批为 2026-12-21。
- **主要标签**：games 表 `tags` 的第 1 个，即运行约定第 3 节「标签排序」排在最前的标签。没有标签的游戏没有主要标签：在 ① 里计入「其他」，在 ③ 里不计，在 ⑨ 里不属于任何标签列。
- **前 p%**：游戏按评测数降序、appid 升序排列，取前 ⌈N × p⌉ 款，N 是参加排序的游戏数。
- **发售日期派生量**：发售年份、月份和星期都取 games 表的 `release_date`（太平洋时间）。星期按 ISO 编号，1 是周一，7 是周日。发售日期为 null 的游戏不参加按发售日期分组的统计。
- **发售年数**：价格快照日期的年份减去发售日期的年份；快照日期的月日早于发售日期的月日时，再减 1。
- **月份偏移**：两个月份相差的自然月数，例如 2025-11 相对 2025-08 为 +3。
- **中位数**：评测数的中位数统计该组全部游戏，包括评测数为 0 的；好评率的中位数只统计好评率不为 null 的游戏。组里没有游戏时，中位数、比率和箱线都为 null。
- **前 N 个**：取前 N 个标签、发行商或鉴赏家时，不足 N 个就有几个列几个，列表随之变短。
- **分档**：

  | 分档 | key 和 label |
  |---|---|
  | 价格档 | `free` 免费、`0-10` 0–10 元、`10-30` 10–30 元、`30-50` 30–50 元、`50-100` 50–100 元、`100-200` 100–200 元、`200+` 200 元及以上 |
  | 发售年数档 | `0` 0 年、`1` 1 年、`2` 2 年、`3-4` 3–4 年、`5-7` 5–7 年、`8-10` 8–10 年、`11+` 11 年及以上 |
  | 被推荐次数档 | `0` 0 次、`1` 1 次、`2-3` 2–3 次、`4-10` 4–10 次、`11-30` 11–30 次、`31+` 31 次及以上 |

  免费游戏只进价格档 `free`，有价付费游戏按原价分进其余 6 档，含下限、不含上限。各档按上表顺序输出，没有游戏的档也输出，n 为 0，箱线为 null。

## 5. 各接口

### 5.1 overview：页头指标卡

`data` 是 `{kpis}`。kpis 固定 5 项，按下表顺序：

| key | label | format | unit | 口径 |
|---|---|---|---|---|
| `games` | 游戏总数 | `integer` | 款 | games 表的行数 |
| `free_share` | 免费游戏占比 | `ratio` | null | 免费游戏数 ÷ 游戏总数 |
| `paid_on_sale_share` | 付费游戏打折比例 | `ratio` | null | 有价付费游戏中正在打折的比例 |
| `paid_median_price` | 付费游戏原价中位数 | `cny` | 元 | 有价付费游戏原价的中位数 |
| `top1_review_share` | 前 1% 游戏评测占比 | `ratio` | null | 评测数前 1% 的游戏的评测数之和 ÷ 全部评测数，与 ② 的 1% 标记相同 |

每项是 `{key, label, value, format, unit, detail}`。format 取 `integer`（整数）、`ratio`（显示成百分数）或 `cny`（人民币元）。`detail` 是补充说明，没有时为 null；两项价格指标写快照日期和有价付费游戏数。

```json
{
  "kpis": [
    {"key": "games", "label": "游戏总数", "value": 134750, "format": "integer", "unit": "款", "detail": null},
    {"key": "free_share", "label": "免费游戏占比", "value": 0.1457, "format": "ratio", "unit": null, "detail": null},
    {"key": "paid_on_sale_share", "label": "付费游戏打折比例", "value": 0.592, "format": "ratio", "unit": null, "detail": "价格快照 2026-12-21，有价付费游戏 114,669 款"},
    {"key": "paid_median_price", "label": "付费游戏原价中位数", "value": 25.0, "format": "cny", "unit": "元", "detail": "价格快照 2026-12-21，有价付费游戏 114,669 款"},
    {"key": "top1_review_share", "label": "前 1% 游戏评测占比", "value": 0.7817, "format": "ratio", "unit": null, "detail": "前 1,348 款游戏"}
  ]
}
```

### 5.2 supply：① 供给趋势

`main`，堆叠面积图：

| 字段 | 规则 |
|---|---|
| `n` | 2010–2026 年发售的游戏数 |
| `years` | `[2010, 2011, …, 2026]` |
| `layers` | 至多 9 层 `{tag, label, counts}`。前面是 2010–2026 年发售的游戏里游戏数前 8 的主要标签，按这一游戏数降序；最后一层是「其他」，总会输出，`tag` 为 null，包括没有主要标签的游戏。`label` 是标签名或「其他」，`counts` 与 `years` 一一对应。数组顺序就是从下往上的堆叠顺序 |
| `note` | 「目录只含现在仍在售的游戏，早年的新游戏数偏少；2026 年的数据截至 12-21。」日期取 games 表最晚的 `requested_at`，即目录采集时刻，换成太平洋时间，与发售日期同一时区 |

`side`，条形图：

| 字段 | 规则 |
|---|---|
| `n` | 这 8 个标签在 2023 年和 2025 年发售的游戏数之和 |
| `bars` | 每个 layers 里的主要标签一项 `{tag, games_2023, games_2025, growth}`。growth = games_2025 ÷ games_2023 − 1，games_2023 为 0 时为 null。按 growth 降序，null 排在最后 |

结论模板。「最快」「最慢」是 bars 里 growth 不为 null 的第一项和最后一项；变化为负时写「减少 x%」：

- 至少两项：「2025 年比 2023 年，〈最快〉的新游戏数增长 x%，在这 〈bars 项数〉 个主要标签里增长最快，赛道正在升温，立项要预期更多同类竞品；〈最慢〉增长 y%，增长最慢，供给扩张相对温和。」
- 只有一项：「2025 年比 2023 年，〈最快〉的新游戏数增长 x%。」
- 没有：「这些主要标签 2023 年都没有新游戏，无法比较增长。」

### 5.3 concentration：② 市场集中度

`main`，累计占比曲线：

| 字段 | 规则 |
|---|---|
| `n` | 游戏总数 N |
| `total_reviews` | 全部游戏的评测数之和 |
| `points` | 1,001 个点 `{top, share}`。top = i ÷ 1000（i = 0…1000）；share 是前 ⌈N × top⌉ 款游戏的评测数之和 ÷ total_reviews。第一个点是 top 0、share 0，最后一个是 top 1、share 1 |
| `marks` | 2 项 `{top, games, share}`，top 依次为 0.01 和 0.1，games = ⌈N × top⌉，share 的算法同 points |

`side`，条形图：

| 字段 | 规则 |
|---|---|
| `n` | 至少有一个发行商的游戏数 |
| `publishers` | 至多 15 项 `{name, reviews, games}`：评测总数前 15 的发行商，按 reviews 降序，同值按 name 的 Unicode 码位升序。name 是 games 表里归一化后的发行商显示名，games 是该发行商的游戏数 |
| `note` | 「多个发行商的游戏，每个发行商各计全额。」 |

结论模板：「评测数前 1% 的 〈marks 第 1 项的 games〉 款游戏拿走了 〈其 share〉 的评测，前 10% 拿走了 〈marks 第 2 项的 share〉，〈判断〉；评测总数最多的发行商是〈publishers 第 1 项的 name〉，〈其 games〉 款游戏共 〈其 reviews〉 条评测。」

- 前 1% 的 share 不低于 50% 时，判断写「流量高度集中在头部，新品要靠差异化和推广争取曝光」，否则写「流量没有集中在少数头部游戏，长尾游戏也能分到关注」。
- publishers 为空时省略分号后的部分。

### 5.4 opportunity：③ 赛道机会

`main`，象限散点图：

| 字段 | 规则 |
|---|---|
| `n` | 这些标签的游戏数之和 |
| `tags` | 游戏数不少于 500 的主要标签 `{tag, games, median_reviews, median_positive_rate}`，按 games 降序。games 是以它为主要标签的游戏数 |
| `split` | 象限分界线 `{games, median_reviews}`，分别是 tags 里 games 的中位数和 median_reviews 的中位数。tags 为空时为 null |

`side` 为 null。

结论模板：「在 〈tags 项数〉 个游戏数不少于 500 的主要标签里，〈机会标签〉的游戏数少于分界线、单款评测数中位数高于分界线，处在供给少、需求高的象限，立项可以优先考虑；〈拥挤标签〉有 〈games〉 款游戏，单款评测数中位数只有 〈median_reviews〉，竞争最拥挤。」

- 机会标签：games 小于 split.games 且 median_reviews 大于 split.median_reviews 的标签，按 median_reviews 降序、tagid 升序，至多列 3 个，用「、」连接；超过 3 个时接着写「等 〈个数〉 个标签」。没有时，「〈机会标签〉的……优先考虑」改为「没有标签同时满足游戏数少于分界线、单款评测数中位数高于分界线」。
- 拥挤标签：games 大于 split.games 且 median_reviews 小于 split.median_reviews 的标签里 games 最多的一个。没有时省略分号后的部分。
- tags 为空时写「没有游戏数不少于 500 的主要标签，无法划分象限。」

### 5.5 features：④ 功能投入

只统计付费游戏。11 项功能按下表判断，该项取值为 null 的游戏不计入这一项的任何一组：

| key | label | 有该功能 |
|---|---|---|
| `supports_zh` | 支持简中 | `supports_zh` 为 true |
| `deck_verified` | Steam Deck 已验证 | `deck_compatibility` 为 3 |
| `mac` | Mac | `platforms.mac` 为 true |
| `linux` | Linux | `platforms.steamos_linux` 为 true |
| `early_access` | 抢先体验 | `is_early_access` 为 true |
| `achievements` | Steam 成就 | `categories` 含 categoryid 22 |
| `cloud` | Steam 云 | `categories` 含 categoryid 23 |
| `controller` | 完全支持控制器 | `categories` 含 categoryid 28 |
| `multiplayer` | 多人 | `categories` 含 categoryid 1 |
| `remote_play_together` | 远程同乐 | `categories` 含 categoryid 44 |
| `trading_cards` | Steam 集换式卡牌 | `categories` 含 categoryid 29 |

商店目录省略取值为 false 的字段，`platforms` 里只列出支持的平台：`platforms` 不为 null 而没有 `mac` 或 `steamos_linux` 时，记为没有该功能；`platforms` 为 null 时这两项为 null。

`main`，偏差条形图：

| 字段 | 规则 |
|---|---|
| `n` | 付费游戏数 |
| `features` | 11 项 `{key, label, median_with, median_without, ratio, n_with, n_without}`。两个中位数分别是有、没有该功能的游戏的评测数中位数，ratio = median_with ÷ median_without，median_without 为 0 时为 null。按 ratio 降序，null 排在最后，同值按上表顺序 |
| `note` | 「只说明关联，不代表因果。」 |

`side`，条形图：

| 字段 | 规则 |
|---|---|
| `n` | 付费游戏数 |
| `features` | 11 项 `{key, label, adoption, n_with, n_known}`。n_known 是该项取值不为 null 的付费游戏数，adoption = n_with ÷ n_known，n_known 为 0 时为 null。顺序与 main 相同 |

结论模板：「付费游戏里，有〈第一项的 label〉的游戏评测数中位数是没有的 〈其 ratio〉 倍，关联最强，采用率为 〈其 adoption〉；〈ratio 不为 null 的最后一项的 label〉只有 〈其 ratio〉 倍。只说明关联，不代表因果。」

- 倍数保留 1 位小数。第一项和最后一项都按 main.features 的顺序，只看 ratio 不为 null 的项。
- 只有一项 ratio 不为 null 时省略分号后的部分；都为 null 时写「没有能比较评测数中位数的功能。只说明关联，不代表因果。」

### 5.6 pricing：⑤ 定价区间

`main`，箱线图：

| 字段 | 规则 |
|---|---|
| `n` | 免费游戏数与有价付费游戏数之和 |
| `tiers` | 7 档 `{key, label, n, box}`，按价格档。box 是该档评测数的箱线 |
| `note` | 价格快照说明：「价格为 〈价格快照日期〉 单次快照，当时 〈x〉 的有价付费游戏在打折，只代表这个时点。」x 是正在打折的有价付费游戏占全部有价付费游戏的比例 |

`side` 为 null。

```json
{
  "main": {
    "n": 134297,
    "tiers": [
      {"key": "free", "label": "免费", "n": 19628, "box": {"low": 0, "q1": 2, "median": 9, "q3": 48, "high": 2310.5}},
      {"key": "0-10", "label": "0–10 元", "n": 30512, "box": {"low": 0, "q1": 1, "median": 4, "q3": 17, "high": 398}}
    ],
    "note": "价格为 2026-12-21 单次快照，当时 59.2% 的有价付费游戏在打折，只代表这个时点。"
  },
  "side": null,
  "conclusion": "……"
}
```

示例的 tiers 只列出 2 档，实际为 7 档。

结论模板：「有价付费游戏里，原价 〈最高档〉的游戏单款评测数中位数最高，为 〈其中位数〉，〈最低档〉最低，为 〈其中位数〉，定价可以参考 〈最高档〉这一档；价格为 〈价格快照日期〉 的单次快照，只代表这个时点。」

- 最高档和最低档在除 `free` 外箱线不为 null 的档里按 box.median 比较，同值取靠前的档。
- 只有一档时省略「，〈最低档〉最低……这一档」；没有时写「没有有价付费游戏，无法比较价格档。价格为 〈价格快照日期〉 的单次快照，只代表这个时点。」

### 5.7 discounts：⑥ 折扣节奏

`main`，箱线图：

| 字段 | 规则 |
|---|---|
| `n` | 正在打折、有发售日期的有价付费游戏数 |
| `bins` | 7 档 `{key, label, n, box}`，按发售年数档。box 是该档折扣的箱线 |
| `note` | 价格快照说明，同 5.6 |

`side`，柱状图：

| 字段 | 规则 |
|---|---|
| `n` | 有发售日期的有价付费游戏数 |
| `bins` | 7 档 `{key, label, paid, on_sale, share}`：该档的有价付费游戏数、其中正在打折的游戏数、on_sale ÷ paid。paid 为 0 时 share 为 null |
| `note` | 价格快照说明，同 5.6 |

结论模板：「有价付费游戏里，发售 〈share 最高的档〉的打折比例最高，为 〈其 share〉，正在打折的折扣中位数为降价 〈该档 main 箱线的 median〉；发售 〈share 最低的档〉的最低，为 〈其 share〉，促销力度可以按发售年数安排。价格为 〈价格快照日期〉 的单次快照，只代表这个时点。」

- 在 side.bins 里 share 不为 null 的档中比较，同值取靠前的档。
- 该档 main 箱线为 null 时省略「，正在打折的……降价 〈〉」；只有一档时省略「；发售 〈〉的最低，为 〈〉」。
- 没有档的 share 不为 null 时写「没有有发售日期的有价付费游戏，无法比较发售年数。价格为 〈价格快照日期〉 的单次快照，只代表这个时点。」

### 5.8 timing：⑦ 发售档期

范围为 2019–2025 年发售的游戏。

`main`，热力图：

| 字段 | 规则 |
|---|---|
| `n` | 2019–2025 年发售的游戏数 |
| `cells` | 84 格 `{month, weekday, games}`。month 为 1–12，weekday 为 1–7，先按 month、再按 weekday 升序。没有游戏的格子 games 为 0 |

`side`，柱状图：

| 字段 | 规则 |
|---|---|
| `n` | 同 main |
| `weekdays` | 7 项 `{weekday, label, games, median_reviews}`，label 为「周一」到「周日」 |

结论模板：「2019–2025 年发售的游戏里，〈games 最多的星期〉发售最多，占 〈其 games ÷ n〉，〈游戏数最多的月份〉 月是发售最多的月份；〈median_reviews 最高的星期〉发售的游戏单款评测数中位数最高，为 〈其中位数〉，〈最低的星期〉最低，为 〈其中位数〉，选发售日可以优先考虑〈最高的星期〉。」

- 同值都取靠前的星期或月份。
- 最高和最低是同一天时省略分号后的部分；n 为 0 时写「2019–2025 年没有发售的游戏，无法比较档期。」

### 5.9 lifecycle：⑧ 运营周期

只用追踪池。月度在线的月份取 monthly_players 表的 `month`，发售月取发售日期的年月。

`main`，折线图：

| 字段 | 规则 |
|---|---|
| `n` | 入选的游戏数：追踪池里有发售日期、月度在线最早一个月就是发售月、历史最高月均在线大于 0 的游戏 |
| `lines` | 2 条 `{key, label, n, points}`，依次为 `free` 免费和 `paid` 付费。points 是 37 个 `{month, median, n}`：month 为 0–36，是相对发售月的月份偏移；median 是「当月月均在线 ÷ 该游戏历史最高月均在线」的中位数；n 是当月有月度在线的游戏数，为 0 时 median 为 null |
| `note` | 「只含追踪池里月度在线从发售月开始的游戏；缺失月份不计入，不插值。」 |

`side`，折线图：

| 字段 | 规则 |
|---|---|
| `n` | 计入的大版本更新数。同一游戏同月的多次大版本更新算一次 |
| `games` | 这些更新涉及的游戏数 |
| `points` | 10 个 `{offset, median, n}`，offset 为 −3 到 +6。median 是「第 offset 个月的月均在线 ÷ 第 −1 个月的月均在线」的中位数，n 是该月有月度在线的更新数，为 0 时 median 为 null。offset −1 恒为 1 |
| `note` | 「第 −1 个月记为 1；同一游戏同月多次大版本更新算一次。」 |

更新所在的月份按 `published_at` 的 UTC 年月。第 −1 个月没有月度在线或月均在线为 0 的更新不计。

结论模板：「追踪池里月度在线从发售月开始的游戏，发售后第 12 个月的月均在线中位数只剩历史最高的一部分，付费游戏为 〈paid 第 12 个月的 median〉，免费游戏为 〈free 第 12 个月的 median〉；大版本更新当月的月均在线中位数比前一个月〈变化〉，〈判断〉。」

- 变化按 side 里 offset 0 的 median 减 1，写成「增长 x%」或「减少 x%」。median 大于 1 时判断写「更新能拉回一部分玩家，值得规划持续的大版本更新」，否则写「更新对在线人数的拉动有限」。
- 第 12 个月 median 为 null 的线省略；两条都为 null 时前半句写「追踪池里没有发售后第 12 个月仍有月度在线的游戏」。offset 0 的 median 为 null 时，分号后写「没有可比较的大版本更新」。

### 5.10 curators：⑨ 鉴赏家投放

只计 games 表里的游戏。推荐指 curator_reviews 表 `attitude` 为 `recommended` 的记录，清洗表里同一鉴赏家对同一游戏只有一条。

`main`，热力图：

| 字段 | 规则 |
|---|---|
| `n` | 这 15 个鉴赏家的推荐数之和 |
| `curators` | 至多 15 项 `{curator_id, name, followers, recommended}`：推荐不少于 50 款游戏的鉴赏家里关注数前 15 的，按 followers 降序。recommended 是其推荐的游戏数 |
| `tags` | 至多 10 项 `{tag, recommendations}`：被推荐最多的前 10 个主要标签，按 recommendations 降序。recommendations 是全部鉴赏家（不只这 15 个，作者 12-23 确认）对以它为主要标签的游戏的推荐数 |
| `cells` | 每个鉴赏家和标签的组合一格 `{curator_id, tagid, share}`，共 curators 数 × tags 数格。share = 该鉴赏家推荐的游戏中以这个标签为主要标签的数量 ÷ 它的 recommended。先按 curators 的顺序，再按 tags 的顺序 |

`side`，柱状图：

| 字段 | 规则 |
|---|---|
| `n` | 游戏总数 |
| `bins` | 6 档 `{key, label, games, median_reviews}`，按被推荐次数档。被推荐次数是把这款游戏标为推荐的鉴赏家数 |
| `note` | 「只说明关联，不代表因果。」 |

结论模板：「关注数前 〈curators 项数〉 的活跃鉴赏家里，〈share 最大的格子的鉴赏家〉推荐的游戏中〈该格的标签〉占 〈其 share〉，偏好最集中，推广〈该格的标签〉游戏可以优先联系；被推荐 〈median_reviews 不为 null 的第一档〉的游戏单款评测数中位数为 〈其中位数〉，被推荐 〈不为 null 的最后一档〉的为 〈其中位数〉。只说明关联，不代表因果。」

- share 相同的格子取靠前的。cells 为空时省略分号前的部分；median_reviews 不为 null 的档少于两个时省略分号后的部分。
- 两部分都省略时写「没有可比较的鉴赏家推荐。只说明关联，不代表因果。」

### 5.11 recommender：⑩ 默认游戏和召回率

`data` 的字段：

| 字段 | 规则 |
|---|---|
| `default_game` | 打开 Tab 时默认选中的游戏 `{appid, name}`，取追踪池里评测数最高的游戏 |
| `pool` | 可搜索的游戏数，即追踪池规模 |
| `candidates` | 候选范围的游戏数 |
| `weights` | `{content, cf}`，混合权重，两者之和为 1。content 从 0、0.1、…、1 里选调参的一半召回率@10 最高的，同值取较大的 |
| `evaluation` | 召回率折线图 `{n, ks, methods, note}`。n 是报告的一半里参与计算的目标游戏数；ks 为 `[5, 10, 20]`；methods 是 3 项 `{key, label, recall}`，依次为 `content` 纯内容、`cf` 纯协同、`hybrid` 混合，recall 与 ks 一一对应；note 为「以 Steam「更多类似」为参照；appid ÷ 10 取整为偶数的一半调权重，为奇数的一半报告召回率。」 |
| `conclusion` | 一句结论，规则同 3.6 |

召回率按规格以 Steam「更多类似」为参照。目标游戏的召回率@K = 前 K 个推荐中出现在它的「更多类似」里的游戏数 ÷ 它的「更多类似」中在 games 表里的游戏数，不含它自己；分母为 0 的目标不计；各方法的召回率是目标游戏的平均值。追踪池按 appid ÷ 10 取整的奇偶分两半，偶数的一半调权重，奇数的一半报告召回率（作者 12-23 确认：Steam 的 appid 几乎都是 10 的倍数，按 appid 本身的奇偶分，正式追踪池只有 7 款奇数）。纯内容、纯协同是内容权重取 1 和 0 的混合方法，三种方法都经过同样的重排。候选范围、相似度和重排规则见规格「⑩ 相似推荐」。

结论模板：「按「更多类似」评估，混合方法（内容权重 〈weights.content，1 位小数〉）的召回率@10 为 〈混合的召回率@10〉，纯内容为 〈〉，纯协同为 〈〉，〈判断〉。」

- 混合的召回率@10 不低于另外两种时，判断写「混合推荐最接近 Steam 的相似游戏，可以用来找竞品、挑捆绑包和联合促销的伙伴」；否则写「混合在报告的一半上不如〈纯内容和纯协同里召回率@10 较高的一种，同值取纯内容〉，找竞品时可以同时参考「更多类似」」。
- evaluation.n 为 0 时写「报告的一半没有能参照「更多类似」的游戏，无法比较召回率。」

### 5.12 recommender-search：⑩ 搜索框

查询参数 `q` 可以省略，去掉首尾空白后不能超过 100 个字符。`offset` 可以省略，默认 0；给出时必须是 1–9 位数字，否则返回 400。

- q 为空时，追踪池的游戏都算匹配，total 为追踪池规模。
- 否则游戏名、英文名或主要标签名包含 q 的游戏算匹配（不区分大小写），例如 q 为「射击」时，主要标签是「射击」和「第一人称射击」的游戏都匹配；q 全是数字时，appid 等于 q 的游戏也算匹配。英文名只用来匹配，不出现在响应里。
- 匹配的游戏里 appid 等于 q 的排第一，其余按评测数降序、同值按 appid 升序。
- 返回排好序的第 offset + 1 款起的至多 20 款，下拉框滚到底时把 offset 加 20 再请求，翻完全部匹配的游戏。offset 不小于 total 时 games 为空。

| 字段 | 规则 |
|---|---|
| `query` | 去掉首尾空白后的 q |
| `offset` | 本次请求的 offset |
| `total` | 匹配的游戏总数，可能多于 20 |
| `games` | 至多 20 项 `{appid, name, primary_tag, review_count}`，primary_tag 是标签对象或 null；条数为 total − offset 和 20 中较小的一个，不足 0 时为 0 |

### 5.13 recommender-game：⑩ 关系网络图和推荐列表

路径参数 `appid` 必须是正整数，否则返回 400；不在追踪池时返回 404。

| 字段 | 规则 |
|---|---|
| `game` | 选中的游戏，字段为下表除 rank、similarity、in_morelike 以外的各项 |
| `recommendations` | 至多 10 项推荐，按 rank 升序，不含选中的游戏 |

| 字段 | 规则 |
|---|---|
| `appid`、`name` | 同游戏对象 |
| `primary_tag` | 主要标签，标签对象或 null |
| `is_free` | 是否免费 |
| `original_price` | 原价（元）。免费游戏为 0，没有价格时为 null |
| `positive_rate` | 好评率。评测数为 0 时为 null |
| `review_count` | 评测数 |
| `rank` | 按好评率和评测数重排后的名次，从 1 开始 |
| `similarity` | 混合相似度，越大越相似，保留 10 位小数，与排序所用的值相同。关系网络图的边宽按它画 |
| `in_morelike` | 是否也在选中游戏的「更多类似」里。关系网络图按它给节点上色 |

```json
{
  "game": {"appid": 100001, "name": "示例游戏甲", "primary_tag": {"tagid": 9, "name": "策略"}, "is_free": false, "original_price": 68.0, "positive_rate": 0.91, "review_count": 52310},
  "recommendations": [
    {"appid": 100002, "name": "示例游戏乙", "primary_tag": {"tagid": 9, "name": "策略"}, "is_free": false, "original_price": 88.0, "positive_rate": 0.94, "review_count": 81020, "rank": 1, "similarity": 0.83, "in_morelike": true}
  ]
}
```

示例的 recommendations 只列出 1 项。

## 6. Schema、样例和测试

- **Schema**：`contracts/schemas/` 下每个接口一份 JSON Schema（2020-12 草案），`common` 是共用类型，`error` 是错误响应体。
- **样例**：`contracts/samples/<代号>/ok.json` 是各接口的样例响应，`samples/recommender-search/empty.json` 是搜不到游戏时的响应，`samples/not_ready.json` 是共用的未就绪响应，`samples/error/` 是 4 种错误响应体。样例的数值是构造的，只示意结构；前端测试可以用它们代替 API。
- **生成**：Schema 和样例都由 `contracts/tools/generate/api.py` 生成，不手工改。改接口时先改本文，再改生成脚本并重新生成。
- **校验模块**：`contracts/tools/check.py` 的 `check_response(代号, 响应体)` 先按 Schema 校验，再检查 Schema 表达不了的规则（排序、格子与行列对应、箱线单调、空组与 null 对应）；`check_error(响应体)` 校验错误响应体。后端测试和前端测试都用它，不另写校验逻辑。
- **自校验**：`contracts/tests/test_api.py` 检查 Schema 合法、文件与生成脚本的输出一致、样例都能通过校验、第 2 节的接口表与 Schema 一一对应，以及几类错误数据会被拒绝。
- **后端测试**：用录制样本和回放夹具跑完整管线，即回放、清洗、分析，再用临时端口启动 API，经 HTTP 读取每个接口。每个响应先过 `check_response`，再断言核心数值，期望值按规格和本文从夹具独立计算。另外测试结果未生成时返回 not_ready，400、404、405 的响应体，页面和图表库的托管，以及清单与结果文件不一致时 API 拒绝启动。

## 7. 待定

暂无。
