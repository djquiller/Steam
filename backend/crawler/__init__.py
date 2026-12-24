"""Steam 市场采集。

从项目根目录运行 python -m backend.crawler 可离线查看状态。
双击 backend/scripts/crawler.cmd 启动或继续夜间全量采集。

__main__ 是命令入口，collect 按来源顺序执行全量采集，manifest 保存批次清单，
progress 显示进度，overnight 处理断网重试，engine 负责单页请求与入账，
pool 用商店目录建立追踪池。各来源的请求和解析位于 providers，
限速、传输、账本与状态记录位于 core。
"""
