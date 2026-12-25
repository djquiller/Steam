# 基于 Spark 的 Steam 游戏市场多源数据分析与可视化

匿名采集 Steam 市场公开数据，用 Spark 清洗成分析表，再用 Spark 完成 9 个分析方向和 1 个相似游戏推荐系统，结果经只读 API 展示在一个可视化大屏上。

- **数据**：2026-12-22 冻结的一次性全量批次。商店目录中已发售游戏 134,750 款；评测数前 2,000 款组成追踪池，另采集它们的月度在线、月度评测、更新公告和「更多类似」；鉴赏家取关注数前 1,000 个群组；SteamSpy 估算取自公开数据集。清洗后 9 张分析表共约 176 万行。
- **分析**：供给趋势、市场集中度、赛道机会、功能投入、定价区间、折扣节奏、发售档期、运营周期、鉴赏家投放，加上相似推荐（标签余弦相似度和 MLlib ALS 混合）。
- **技术栈**：Spark 3.5.10（PySpark、Spark SQL、MLlib），FastAPI，HTML、CSS 和 ECharts 5.6.0。

需求、口径和进度见[规格](docs/spec.md)，采集和清洗约定见[运行约定](contracts/conventions.md)，接口见[接口约定](contracts/api.md)。

## 目录结构

| 路径 | 内容 |
|---|---|
| `backend/crawler/` | 爬虫：`core/` 负责请求、限速和 SQLite 账本，`providers/` 按来源解析和脱敏 |
| `backend/processing/` | Spark 清洗，原始层到清洗表 |
| `backend/analysis/` | Spark 分析作业，9 个分析方向和推荐系统 |
| `backend/api/` | 只读 API、大屏服务和离线导出 |
| `backend/dataset/` | 数据集素材统计、打包和归档核对 |
| `backend/common/` | 环境引导（统一创建 SparkSession）和结果读写 |
| `backend/scripts/` | 各步骤的启动脚本和环境安装脚本 |
| `backend/config/` | conda 锁文件、pip 依赖和 log4j 配置 |
| `backend/tests/` | 后端测试和录制样本 |
| `frontend/` | 大屏页面和本地 ECharts |
| `contracts/` | 运行约定、接口约定、JSON Schema、回放夹具和契约测试 |
| `docs/` | 规格、术语表和样本脱敏清单 |
| `data/` | 原始层、清洗表、分析结果和缓存，不纳入版本控制 |

## 快速启动

### 环境配置

需要 Windows 11、JDK 17（通过 `JAVA_HOME` 或 `PATH` 能找到）和 conda（Anaconda 或 Miniconda）。另把 `winutils.exe` 和 `hadoop.dll` 放进 `backend/hadoop/bin/`。

在项目根目录运行：

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\backend\scripts\setup.ps1
```

脚本在 `.conda/` 下创建 Python 3.11 环境，安装 PySpark 等依赖、测试用的 Chromium 和 GraphFrames 依赖包。依赖缓存和临时文件都放在 `data/` 下，不写入用户目录。

### 运行步骤

以下命令都在项目根目录运行，按顺序执行。

1. **采集**（联网，耗时约 16 小时）。先做离线检查，再启动采集：

   ```powershell
   .\backend\scripts\crawler.cmd --check
   ```

   ```powershell
   .\backend\scripts\crawler.cmd
   ```

   新批次写到 `data/pending/final/`，中断后再次运行会续采同一批次。验收并确认缺页后，用其中的 `raw/` 和 `crawler/` 成对替换 `data/` 下的正式目录。已有冻结数据时跳过这一步。

2. **清洗**。生成 `data/clean/` 和 `data/materials/`，已有结果且校验通过时直接跳过：

   ```powershell
   .\backend\scripts\clean.cmd
   ```

3. **分析**。从清洗表计算全部接口的结果，写到 `data/results/`：

   ```powershell
   .\backend\scripts\analyze.cmd
   ```

4. **大屏**。启动只读 API（`http://127.0.0.1:8765/`）并用浏览器打开大屏：

   ```powershell
   .\backend\scripts\dashboard.cmd
   ```

5. **离线导出**（可选）。把大屏导出为单文件 HTML，并截取 10 个 Tab 的截图，输出到 `docs/refs/dashboard/`：

   ```powershell
   .\backend\scripts\export.cmd
   ```

运行测试：

```powershell
.\.conda\python.exe -m pytest backend -q
```

```powershell
.\.conda\python.exe -B -m pytest contracts/tests -q -p no:cacheprovider
```

## 代码使用说明

### 入口和参数

`backend/scripts/` 下的启动脚本先切到项目根目录、设置 `.conda` 环境，再运行对应的 Python 模块，参数原样传给模块。

| 脚本 | 运行的模块 | 参数 |
|---|---|---|
| `crawler.cmd` | `backend.crawler collect --interval 2 --overnight` | `--check`：改为运行 `status`，只查看批次状态，不联网 |
| `clean.cmd` | `backend.processing` | `--check`：只校验已有结果，失败时返回非零状态码；`--force`：忽略已有结果，重新清洗 |
| `analyze.cmd` | `backend.analysis` | 无 |
| `api.cmd` | `backend.api` | 无，只启动 API，不打开浏览器 |
| `dashboard.cmd` | `backend.api --open` | 无，启动后用默认浏览器打开大屏 |
| `export.cmd` | `backend.api.export` | `--out <目录>`：输出目录，默认 `docs/refs/dashboard`；`--scale 1` 或 `2`：截图像素倍率 |

直接运行采集模块时可用的参数：

- `status` 或 `collect`：查看状态或执行全量采集，默认 `status`，只有 `collect` 会联网。
- `--name <批次名>`：默认 `final`。同名续采，新名称开始独立的一轮。
- `--interval <秒>`：Steam 和 SteamCharts 请求的最小间隔，只能延长内置限速。
- `--overnight`：采集期间阻止电脑睡眠，临时断网后自动续采。

数据集打包没有启动脚本，用 `.conda` 中的 Python 运行：

```powershell
.\.conda\python.exe -m backend.dataset.package --max-raw-mib 1024
```

省略 `--max-raw-mib` 时只导出统计素材；指定时按来源许可打包数据集，原始层压缩后不超过给定的 MiB 数，输出到 `data/exports/<时间>/`。`.\.conda\python.exe -m backend.dataset.archive_check` 只读核对冻结归档的记录数。

### 各步骤的输入和输出

| 步骤 | 读取 | 写出 |
|---|---|---|
| 采集 | 网络 | `data/pending/<批次名>/` 下的 `raw/`（gzip 压缩的 JSONL）和 `crawler/`（账本、清单和日志） |
| 清洗 | `data/raw/`、`data/crawler/` | `data/clean/`（每张表一个 Parquet 目录，加 `manifest.json` 清洗清单）、`data/materials/`（字段统计、异常值计数和前 10 条示例） |
| 分析 | `data/clean/` | `data/results/` 下每个接口一个 JSON，加 `analysis.json` 分析清单 |
| API 和大屏 | `data/results/`、`data/clean/manifest.json`、`frontend/` | 无 |
| 离线导出 | 同上 | 单文件 HTML 和 10 张截图 |

清洗和分析都会先校验上一步的清单：原始数据和清洗代码都没变时，清洗直接复用已有结果；分析清单记录了每个结果文件和清洗清单的摘要，API 启动时逐一核对，对不上就拒绝启动，提示重新分析。

### 接口

只读 API 只监听 `127.0.0.1:8765`，只接受 GET 请求，共 13 个接口：

- `/api/v1/<代号>`：代号为 `overview`（页头指标卡）、`supply`、`concentration`、`opportunity`、`features`、`pricing`、`discounts`、`timing`、`lifecycle`、`curators`（9 个分析方向）和 `recommender`（默认游戏和召回率）。
- `/api/v1/recommender/search?q=<关键词>`：按名称或主要标签搜索游戏。
- `/api/v1/recommender/games/<appid>`：单款游戏的推荐列表和关系网络图数据。

返回格式和各字段的口径见[接口约定](contracts/api.md)，JSON Schema 在 `contracts/schemas/`。

### 代码组织

- **采集**：`crawler/collect.py` 按固定顺序采完一批并冻结，`pool.py` 选出追踪池，`engine.py` 让同一主机一次只发一个请求。`core/` 下，`transport.py` 发匿名 GET，`schedule.py` 按主机限速，`ledger.py` 用 SQLite 记录进度、重试和续采。`providers/` 下每个来源一个模块，负责请求路径、字段白名单脱敏和解析。
- **清洗**：`processing/raw.py` 冻结原始层索引，`catalog_tables.py` 生成游戏、价格和评测三张主表，`source_tables.py` 生成其余来源的表，`storage.py` 负责分区读写和异常值计数，`manifest.py` 负责校验、复用和发布。
- **分析**：每个分析方向一个模块，文件名就是接口代号，例如 `analysis/pricing.py`。`job.py` 读入清洗表，依次调用各模块并写出结果；`common.py` 放精确中位数、分位数等共用统计。
- **展示**：`api/app.py` 是只读 API，同时提供 `frontend/index.html` 大屏；`api/export.py` 负责离线导出和截图。
- **环境**：所有入口都经 `common/bootstrap.py` 创建 SparkSession，临时目录和检查点都放在 `data/` 下。
