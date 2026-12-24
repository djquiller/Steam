"""分析测试共用：在回放样本上运行分析，用临时端口启动只读 API。"""

import pytest

from backend.analysis.job import run, with_pool
from backend.api.app import create_app
from backend.pipeline.sample_replay import CLOCK
from backend.tests.analysis.client import serve


@pytest.fixture(scope="session")
def analysis(spark, pipeline):
    """回放样本没有正式清洗清单，冻结时刻沿用测试时钟。"""
    tables = with_pool(spark, pipeline.clean.tables, pipeline.clean.pool_ids)
    index = run(pipeline.data, tables, CLOCK)
    return pipeline.data, index


@pytest.fixture(scope="session")
def api(analysis):
    data, _ = analysis
    with serve(create_app(data)) as client:
        yield client
