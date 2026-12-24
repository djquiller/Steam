"""页头指标卡，经 HTTP 读取后断言核心数值。"""

import pytest

from backend.tests.analysis.client import fetch


def test_overview_from_recordings(api):
    # 期望值按规格和接口约定 5.1，从两页录制目录独立算出：1,780 款游戏里免费 396 款；
    # 付费 1,384 款中有原价的 1,377 款，181 款正在打折，原价中位数 40 元；
    # 前 1% 即前 ⌈1780 × 0.01⌉ = 18 款的评测数之和 1,047,480，全部评测 1,995,615。
    body = fetch(api, "overview")
    assert (body["status"], body["data_as_of"]) == ("ok", "2026-12-16T04:00:00Z")
    kpis = {kpi["key"]: kpi for kpi in body["data"]["kpis"]}
    assert kpis["games"]["value"] == 1780
    assert kpis["free_share"]["value"] == pytest.approx(396 / 1780)
    assert kpis["paid_on_sale_share"]["value"] == pytest.approx(181 / 1377)
    assert kpis["paid_median_price"]["value"] == pytest.approx(40.0)
    assert kpis["top1_review_share"]["value"] == pytest.approx(1047480 / 1995615)
    price_detail = "价格快照 2026-12-16，有价付费游戏 1,377 款"
    assert kpis["paid_on_sale_share"]["detail"] == kpis["paid_median_price"]["detail"] == price_detail
    assert kpis["top1_review_share"]["detail"] == "前 18 款游戏"
    assert kpis["games"]["detail"] is kpis["free_share"]["detail"] is None
