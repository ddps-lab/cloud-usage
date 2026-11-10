"""
monitor_v2/cost/report_test.py

리포트에 '이달 예상' / '월말 예상' 이 나오지 않는가.

2026-11 MSP 빌링(Billing Transfer) 전환 뒤로 Cost Explorer GetCostForecast 가
"Insufficient amount of historical data" 로 매번 실패해, 예상 비용을 리포트에서 뺐다.
Main 1 · Thread 2 · Thread 3 · Main 3 에 누계까지만 나오고 예상 항목은 없어야 한다.

실행: python3 -m pytest monitor_v2/cost/report_test.py

그리고 정돈한 레이아웃이 지키는 것: 메인 메시지는 짧게(표 1개 이하), 서비스명은 짧은
이름, 상세 표는 스레드.
"""
import os
from datetime import date

os.environ.setdefault('SLACK_BOT_TOKEN', 'not-a-real-token')
os.environ.setdefault('SLACK_CHANNEL_ID', 'C000000000')

from monitor_v2.cost.report import _build_main1, _build_thread1, _build_thread2, _build_thread3  # noqa: E402
from monitor_v2.cost import insights  # noqa: E402
from monitor_v2.cost.report_analysis import _build_main3, _build_main3_thread  # noqa: E402
from monitor_v2.ec2.report import _build_main2  # noqa: E402
from monitor_v2.utils.blocks import short_creator, short_service  # noqa: E402

D1 = date(2026, 11, 4)
BY_CREATOR = {'EC2': {'IAMUser:AIDA:alice': 9.58}}
BY_REGION = {'EC2': {'us-west-2': 9.58}}


def _text(blocks):
    return str([b.to_dict() if hasattr(b, 'to_dict') else b for b in blocks])


def test_main1_shows_mtd_only():
    text = _text(_build_main1(D1, {'EC2': 9.58}, {'EC2': 11.90}, 81.24))
    assert '이번 달 누계' in text and '$81.24' in text
    assert '예상' not in text and '예측' not in text


def test_threads_have_no_forecast_rows_or_columns():
    text = _text(_build_thread2(BY_CREATOR, BY_CREATOR)
                 + _build_thread3(BY_REGION, BY_REGION, {'EC2': 11.90}, D1))
    assert '$9.58' in text
    assert '예상' not in text and '예측' not in text


RAW = {
    'd1_total': 9.58, 'd2_total': 11.90, 'mtd_total': 81.24,
    'service_rows': [], 'usage_type_rows': [], 'resource_rows': [],
    'top_services': [], 'new_costs': [], 'service_mtd': {}, 'top_users_mtd': [],
}


def _analysis(**raw):
    data = {**RAW, **raw}
    return {
        'd1_date': D1, **data,
        'facts': insights.build_facts(data, D1),
        'narrative': {'headline': '요약', 'points': [], 'by_model': True},
        'mtd_days_elapsed': 4,
    }


def test_main3_has_no_month_end_field():
    text = _text(_build_main3(_analysis()))
    assert '누계 $81.24' in text and '일평균 $20.31' in text
    assert '예상' not in text and '예측' not in text


# ---------------------------------------------------------------------------
# 레이아웃
# ---------------------------------------------------------------------------

EC2_LONG = 'Amazon Elastic Compute Cloud'
EKS_LONG = 'Amazon Elastic Container Service for Kubernetes'


def _dicts(blocks):
    return [b.to_dict() if hasattr(b, 'to_dict') else b for b in blocks]


def _tables(blocks):
    return [b for b in _dicts(blocks) if b.get('type') == 'markdown']


def test_short_names():
    assert short_service(EC2_LONG) == 'EC2'
    assert short_service('Amazon ElastiCache') == 'ElastiCache'
    assert short_creator('IAMUser:AIDA:alice') == 'alice'
    assert short_creator(f'{EC2_LONG} - USW2-EBS:SnapshotUsage') == '태그 없음 · USW2-EBS:SnapshotUsage'


def test_main1_is_one_screen():
    d1 = {EC2_LONG: 28.88, EKS_LONG: 1.32, 'S3': 0.5, 'A': 0.4, 'B': 0.3, 'C': 0.2}
    blocks = _build_main1(D1, d1, {EC2_LONG: 4.11}, 284.96)
    text = _text(blocks)
    assert len(blocks) <= 6 and len(_tables(blocks)) == 1
    assert '| **EC2** | $28.88 |' in text and 'Amazon Elastic' not in text
    assert '▲ +$24.77 (+602.7%)' in text
    assert '이번 달 일평균' in text and '$71.24' in text      # 284.96 / 4일
    assert '| C |' not in text                                  # Top 5 까지만


def test_thread1_lists_every_service_with_share():
    text = _text(_build_thread1(D1, {EC2_LONG: 9.0, 'S3': 1.0}, {EC2_LONG: 9.0}))
    assert '| **합계** | **$10.00** | 100% |' in text
    assert '| EC2 | $9.00 | 90% | – 변동 없음 |' in text
    assert '| S3 | $1.00 | 10% | ▲ +$1.00 (신규) |' in text


def test_thread2_puts_yesterday_and_mtd_side_by_side():
    d1  = {EC2_LONG: {'IAMUser:AIDA:alice': 9.58}}
    mtd = {EC2_LONG: {'IAMUser:AIDA:alice': 50.0, 'IAMUser:AIDA:bob': 70.0}}
    blocks = _build_thread2(d1, mtd)
    text = _text(blocks)
    assert len(_tables(blocks)) == 1
    assert '| **alice** | _합계_ | **$9.58** | **$50.00** |' in text
    assert '| **bob** | _합계_ | **-** | **$70.00** |' in text
    assert text.index('**bob**') < text.index('**alice**')      # 이번 달 누계 순


def test_main2_is_compact():
    blocks = _build_main2(
        D1, {'g6e.xlarge': {'us-west-2': 21.37}}, {'g6.2xlarge': {'us-west-2': 64.5}},
        31.77, 4.53, 211.30,
        {'IAMUser:AIDA:hdjung': 144.37, f'{EC2_LONG} - USW2-EBS:SnapshotUsage': 9.67},
    )
    text = _text(blocks)
    assert len(blocks) <= 6 and not _tables(blocks)
    assert '1. g6e.xlarge  *$21.37*' in text and '1. hdjung  *$144.37*' in text
    assert '태그 없음 · USW2-EBS:SnapshotUsage' in text
    assert '사용 없음' in text                                   # Spot 이 0 이면 한 칸으로 접는다


def test_main3_tables_live_in_thread():
    analysis = _analysis(
        service_rows=[{'service': EC2_LONG, 'cost_d1': 9.58, 'cost_d2': 11.90, 'diff': -2.32}],
        resource_rows=[{
            'service': EKS_LONG, 'usage_type': 'USW2-AmazonEKS-Hours:perCluster',
            'resource_id': 'arn:aws:eks:us-west-2:123456789012:cluster/hyperun',
            'iam_user': f'{EC2_LONG} - USW2-EBS:VolumeUsage.gp3',
            'cost_d1': 1.32, 'cost_d2': 2.40, 'diff': -1.08,
        }],
    )
    assert not _tables(_build_main3(analysis))
    thread = _build_main3_thread(analysis)
    text = _text(thread)
    assert len(_tables(thread)) == 3
    assert '| EC2 | $9.58 | $11.90 | ▼ -$2.32 |' in text
    assert '| hyperun | USW2-AmazonEKS-Hours:perCluster | - | $1.32 | ▼ -$1.08 |' in text


def test_every_report_uses_the_same_tax_inclusive_basis():
    """Main 1 · 2 · 3 의 EC2 금액이 같아야 한다 (예전에는 Main 1 만 세전이었다)."""
    from monitor_v2.utils.tax import TAX_MULTIPLIER, rows_with_tax, with_tax
    assert with_tax(10.0) == 11.0
    assert with_tax({EC2_LONG: {'us-west-2': 10.0}}) == {EC2_LONG: {'us-west-2': 11.0}}
    row = rows_with_tax([{'service': 'EC2', 'cost_d1': 10.0, 'cost_d2': 20.0, 'diff': -10.0}])[0]
    assert (row['cost_d1'], row['cost_d2'], row['diff'], row['service']) == (11.0, 22.0, -11.0, 'EC2')
    assert TAX_MULTIPLIER == 1.10
