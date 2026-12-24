"""采集和清洗测试共用的录制样本与归档工具。"""

from dataclasses import replace

from backend.pipeline.sample_replay import SAMPLES, archive as save_page


def archive(ledger, source, rows):
    # 合并夹具不发逐款请求，无需生成单款采集进度。
    save_page(ledger, replace(source, target=None), rows)
