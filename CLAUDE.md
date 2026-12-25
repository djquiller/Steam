# 基于 Spark 的 Steam 游戏市场多源数据分析与可视化

项目采集 Steam 市场数据，用 Spark 清洗。采集和清洗已完成，进度见规格。

## 开始工作

- 先读[规格](docs/spec.md)，需求、优先级和进度以它为准。采集和清洗口径以[运行约定](contracts/conventions.md)为准，分析结果的接口以[接口约定](contracts/api.md)为准。术语按[术语表](docs/GLOSSARY.md)，查阅方法见[领域文档指南](docs/agents/domain.md)。
- 核对课程交付物时读作者本机的 `docs/refs/项目考核.md`。
- 文档、注释和提交信息用中文。代码标识符、文件名和字段名用英文。

## 角色与分工

- **作者**：决定需求、口径和项目规则，在对话里直接交代任务，启动真实采集，决定何时推送。
- **Claude**：负责全流程，包括规格、约定、采集、清洗、测试、验收和文档。一次只做一件事。

缺作者提供的文件、规格含糊矛盾，或需要改变口径时，停下来说明卡在哪里、需要作者决定什么，保留未提交的改动。

## 交付与验收

1. 实现后运行受影响的测试，全部通过才算完成。
2. 对照规格和口径逐项验收，用正式数据核对结果，差异要能解释。不能只凭测试通过就判定合格。
3. 改动录制样本时按[脱敏清单](docs/sample-sanitization.md)检查。
4. 验收通过后更新规格里的进度并提交。汇报写明提交哈希、完成内容、验证结果和未完成事项，要点同时写进提交信息正文。

## Git

- 每次交付新增一次提交，只提交本次改动的文件：`git commit -m "<简述>" -- <文件> …`，新文件先 `git add`。
- 只提交到本地 `main`。只有作者在当前对话里明确要求时才能推送，每次要求只管当次。
- 保留作者的未提交改动。除非作者明确要求，不用 `stash`、`reset`、`checkout`、`restore`、`clean`、`pull`、`rebase` 或 `commit --amend`。
- `data/`、`.conda/`、`backend/hadoop/` 和 `docs/refs/` 不纳入版本控制。

## 约定和测试

`contracts/` 存放[采集、清洗和接口约定](contracts/README.md)。

- 只测外部行为，内部重构时保持测试不变。后端用录制样本跑完整管线，并断言核心数值。
- 核心数值的期望值根据录制样本和规格独立计算，不参考后端代码，也不能拿管线输出代替。数值不符时先按规格查管线，有依据证明期望值算错才能改期望值。

## 运行环境

Windows 11，Spark 3.5.10 本地模式，JDK 17，`.conda/` 中的 Python 3.11。根目录 [README.md](README.md) 写项目简介、目录结构和快速启动，改动目录或运行步骤时同步更新。

以下命令在项目根目录运行：

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\backend\scripts\setup.ps1              # 安装或更新环境
.\.conda\python.exe -m pytest backend -q                                                        # 全部后端测试
.\.conda\python.exe -B -m pytest contracts/tests -q -p no:cacheprovider                         # 回放夹具和接口契约测试
```

- 文件都留在项目根目录内。依赖缓存、浏览器、临时目录和 Spark 检查点都放在 `data/` 下，不写入用户目录。
- 只在进程内设环境变量。所有入口和测试都经环境引导模块创建 SparkSession。
- 测试的临时目录、检查点和结果按进程隔离，用完清理。测试自行启动临时端口服务，不连接已有服务，固定路径和端口留给正式进程。
- `winutils.exe` 和 `hadoop.dll` 由作者放在 `backend/hadoop/bin/`。

## 数据采集

- 采集是一次性全量流程，细节见[运行约定](contracts/conventions.md)第 2 节。不设定时任务，不自动启动 Spark 或浏览器。
- 唯一联网入口是 `backend/scripts/crawler.cmd`，默认只做离线检查，真实请求由作者启动。先固定目录，再顺序采集，续采只恢复同批进度。
- 正式的 `data/raw/` 和 `data/crawler/` 必须配套。新批次写到 `data/pending/<批次名>/`，验收并确认缺页后成对替换，不混入旧数据。清洗使用清单结束时间。

## 公开仓库与合规

- 代码、文档和提交只写可公开的内容。禁止写入凭据、令牌、个人信息、本机用户名和私人路径。
- 按规格「合规」一节限速，只发匿名只读请求，不登录、不带 Cookie。`api.steampowered.com` 遵守 Steam Web API 使用条款，其他主机只访问 robots 协议允许的路径。
- 写入原始层前删除个人字段。录制样本只存状态码和脱敏响应体，按[脱敏清单](docs/sample-sanitization.md)处理。
