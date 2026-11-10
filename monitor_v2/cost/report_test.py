"""
monitor_v2/cost/report_test.py

리포트에 '이달 예상' / '월말 예상' 이 나오지 않는가.

2026-11 MSP 빌링(Billing Transfer) 전환 뒤로 Cost Explorer GetCostForecast 가
"Insufficient amount of historical data" 로 매번 실패해, 예상 비용을 리포트에서 뺐다.
Main 1 · Thread 2 · Thread 3 · Main 3 에 누계까지만 나오고 예상 항목은 없어야 한다.

실행: python3 -m pytest monitor_v2/cost/report_test.py
"""
import os
from datetime import date

os.environ.setdefault('SLACK_BOT_TOKEN', 'not-a-real-token')
os.environ.setdefault('SLACK_CHANNEL_ID', 'C000000000')

from monitor_v2.cost.report import _build_main1, _build_thread2, _build_thread3  # noqa: E402
from monitor_v2.cost.report_analysis import _build_main3  # noqa: E402

D1 = date(2026, 11, 4)
BY_CREATOR = {'EC2': {'IAMUser:AIDA:alice': 9.58}}
BY_REGION = {'EC2': {'us-west-2': 9.58}}


def _text(blocks):
    return str([b.to_dict() if hasattr(b, 'to_dict') else b for b in blocks])


def test_main1_shows_mtd_only():
    text = _text(_build_main1(D1, {'EC2': 9.58}, {'EC2': 11.90}, 81.24))
    assert '이번달 누계' in text and '$81.24' in text
    assert '예상' not in text and '예측' not in text


def test_threads_have_no_forecast_rows_or_columns():
    text = _text(_build_thread2(BY_CREATOR, BY_CREATOR)
                 + _build_thread3(BY_REGION, BY_REGION, {'EC2': 11.90}, D1))
    assert '$9.58' in text
    assert '예상' not in text and '예측' not in text


def test_main3_has_no_month_end_field():
    analysis = {
        'd1_date': D1, 'd1_total': 9.58, 'summary': '요약',
        'service_rows': [], 'usage_type_rows': [], 'resource_rows': [],
        'mtd_total': 81.24, 'mtd_days_elapsed': 4,
    }
    text = _text(_build_main3(analysis))
    assert '이번 달 누계 (4일 경과)' in text
    assert '예상' not in text and '예측' not in text
