# 采集和清洗约定

本目录存放采集、清洗和数据集打包使用的约定、来源表和回放夹具。

| 路径 | 内容 |
|---|---|
| `conventions.md` | 运行约定：回放夹具、数据冻结、时间和数值、清洗取数、采集状态 |
| `public/sources.json` | 数据来源表：来源 id、名称和许可说明。采集、清洗和数据集打包都读它 |
| `fixtures/` | 构造夹具，每类数据源一个 JSONL，供采集和清洗测试回放 |
| `tools/generate/fixtures.py` | 生成回放夹具 |
| `tests/` | 检查夹具与生成脚本的输出一致 |

修改夹具时先改生成脚本，再在项目根目录运行：

```powershell
.\.conda\python.exe -B contracts\tools\generate\fixtures.py
```

```powershell
.\.conda\python.exe -B -m pytest contracts\tests -q -p no:cacheprovider
```
