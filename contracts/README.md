# 采集、清洗和接口约定

本目录存放采集、清洗和数据集打包使用的约定、来源表和回放夹具，以及分析结果的接口约定。

| 路径 | 内容 |
|---|---|
| `conventions.md` | 运行约定：回放夹具、数据冻结、时间和数值、清洗取数、采集状态 |
| `api.md` | 接口约定：结果文件、API 路径、信封和错误、各接口的字段和统计口径 |
| `public/sources.json` | 数据来源表：来源 id、名称和许可说明。采集、清洗和数据集打包都读它 |
| `fixtures/` | 构造夹具，每类数据源一个 JSONL，供采集和清洗测试回放 |
| `schemas/` | 各接口的 JSON Schema，由生成脚本写出 |
| `samples/` | 各接口的样例响应，由生成脚本写出，数值只示意结构 |
| `tools/generate/fixtures.py` | 生成回放夹具 |
| `tools/generate/api.py` | 生成接口的 Schema 和样例 |
| `tools/check.py` | 按接口约定校验一份响应，后端测试和前端测试共用 |
| `tests/` | 检查夹具、Schema 和样例与生成脚本的输出一致，样例能通过校验 |

修改夹具时先改生成脚本；修改接口时先改 `api.md`，再改生成脚本。然后在项目根目录重新生成：

```powershell
.\.conda\python.exe -B contracts\tools\generate\fixtures.py
```

```powershell
.\.conda\python.exe -B contracts\tools\generate\api.py
```

最后跑自校验：

```powershell
.\.conda\python.exe -B -m pytest contracts\tests -q -p no:cacheprovider
```
