"""
monitor_v2/cost/insights_test.py

Main 3 의 사실 목록(build_facts)과 모델 해석(narrate)이 지키는 것.

  1. 사실은 수치에서만 나온다 — 변동 원인 · 주인 · 확인할 것이 입력 그대로 계산된다.
  2. 태그가 없어 붙은 대체 이름('<서비스명> - <usage type>')은 주인으로 취급하지 않는다.
  3. 모델 출력은 JSON 으로 받아 검사만 한다. 목록에 없는 금액을 쓴 문장은 버리고,
     결론이 버려지면 Python 이 만든 결론으로 채운다. 정규식으로 문장을 고치지 않는다.

실행: python3 -m pytest monitor_v2/cost/insights_test.py
"""
import os
from datetime import date

os.environ.setdefault('SLACK_BOT_TOKEN', 'not-a-real-token')
os.environ.setdefault('SLACK_CHANNEL_ID', 'C000000000')

from monitor_v2.cost import insights  # noqa: E402

D1  = date(2026, 11, 9)
EC2 = 'Amazon Elastic Compute Cloud'
RDS = 'Amazon Relational Database Service'
UNTAGGED = f'{EC2} - USW2-EBS:SnapshotUsage'

RAW = {
    'd1_total': 37.25, 'd2_total': 14.08, 'mtd_total': 285.25,
    'service_rows': [],
    'usage_type_rows': [
        {'service': EC2, 'usage_type': 'USW2-BoxUsage:g6e.xlarge', 'cost_d1': 19.42, 'cost_d2': 0.0, 'diff': 19.42},
        {'service': EC2, 'usage_type': 'USW2-BoxUsage:g6.2xlarge', 'cost_d1': 0.0, 'cost_d2': 58.64, 'diff': -58.64},
        {'service': EC2, 'usage_type': 'USW2-BoxUsage:t3a.large', 'cost_d1': 0.99, 'cost_d2': 1.80, 'diff': -0.81},
    ],
    'resource_rows': [
        {'service': EC2, 'usage_type': 'USW2-BoxUsage:g6.2xlarge', 'resource_id': 'i-1',
         'iam_user': 'hdjung', 'cost_d1': 0.0, 'cost_d2': 4.97, 'diff': -4.97},
    ],
    'top_services': [
        {'service': EC2, 'cost_d1': 32.09, 'breakdowns': [
            {'iam_user': 'khlee', 'usage_type': 'USW2-BoxUsage:g6e.xlarge', 'usage_human': '',
             'cost_d1': 21.37, 'count': 1, 'usage_hours': 10.0},
            {'iam_user': 'jglee', 'usage_type': 'USW2-BoxUsage:m5.4xlarge', 'usage_human': '',
             'cost_d1': 9.00, 'count': 1, 'usage_hours': 24.0},
            {'iam_user': UNTAGGED, 'usage_type': 'USW2-EBS:SnapshotUsage', 'usage_human': '',
             'cost_d1': 1.07, 'count': 16, 'usage_hours': 0.0},
        ]},
        {'service': RDS, 'cost_d1': 2.80, 'breakdowns': []},
    ],
    'new_costs': [{'service': EC2, 'iam_user': 'khlee', 'usage_type': 'USW2-BoxUsage:g6e.xlarge',
                   'usage_human': '', 'cost_d1': 21.37}],
    'service_mtd': {EC2: 90.0, RDS: 25.56},
    'top_users_mtd': [{'iam_user': 'hdjung', 'mtd_total': 144.54, 'breakdowns': []}],
}


def _facts():
    return insights.build_facts(RAW, D1)


def test_pace_compares_yesterday_with_monthly_average():
    pace = _facts()['pace']
    assert round(pace['daily_avg'], 2) == 31.69            # 285.25 / 9일
    assert round(pace['ratio_pct']) == 118 and pace['label'] == '평소 수준'


def test_drivers_are_ranked_by_size_and_carry_owner():
    drivers = _facts()['drivers']
    assert [(d['kind'], round(d['diff'], 2)) for d in drivers] == [('종료', -58.64), ('이번 달 처음', 19.42)]
    assert drivers[0]['owners'] == ['hdjung']               # 어제는 없던 항목 → Q11 에서 주인을 찾는다
    assert drivers[1]['owners'] == ['khlee'] and drivers[1]['note'] == '10시간 가동'


def test_fallback_creator_name_is_not_an_owner():
    assert insights.owner_name(UNTAGGED) == ''
    assert insights.owner_name('khlee') == 'khlee'
    item = _facts()['composition']['main'][0]['items'][-1]
    assert item['owner'] == '' and item['untagged']
    assert 'Amazon Elastic' not in insights.facts_document(_facts())


def test_watch_items():
    kinds = {w['kind']: w['text'] for w in _facts()['watch']}
    assert '신규' not in kinds                              # '어제 달라진 것' 에 이미 있다
    assert 'jglee' in kinds['종일 가동'] and '$9.00' in kinds['종일 가동']
    assert '일평균 $10.00의 321%' in kinds['평소보다 높음']       # EC2 90.0 / 9일
    assert '$1.07' in kinds['태그 없음']
    assert '집중' not in kinds                              # 한 사용자 비중은 '이번 달' 줄에만 둔다


def test_quiet_day_has_no_watch_items_or_drivers():
    quiet = {**RAW, 'usage_type_rows': [], 'new_costs': [], 'top_users_mtd': [],
             'top_services': [{'service': RDS, 'cost_d1': 2.80, 'breakdowns': []}]}
    facts = insights.build_facts(quiet, D1)
    assert facts['drivers'] == [] and facts['watch'] == []


# ---------------------------------------------------------------------------
# 모델 해석
# ---------------------------------------------------------------------------

class FakeBedrock:
    def __init__(self, answer):
        self.answer, self.calls = answer, []

    def converse(self, **kwargs):
        self.calls.append(kwargs)
        return {'output': {'message': {'content': [{'toolUse': {'input': self.answer}}]}}}


def _narrate(monkeypatch, answer):
    fake = FakeBedrock(answer)
    monkeypatch.setattr(insights.boto3, 'client', lambda *a, **k: fake)
    return insights.narrate(_facts()), fake


def test_narrate_forces_json_tool_and_keeps_valid_output(monkeypatch):
    out, fake = _narrate(monkeypatch, {
        'headline': '어제는 평소 수준이었고, khlee의 g6e.xlarge가 새로 켜진 것이 가장 큰 변화입니다.',
        'points': ['hdjung의 g6.2xlarge가 꺼지면서 $58.64가 줄었습니다.'],
    })
    assert out['by_model'] and out['points'] == ['hdjung의 g6.2xlarge가 꺼지면서 $58.64가 줄었습니다.']
    call = fake.calls[0]
    assert call['toolConfig']['toolChoice'] == {'tool': {'name': 'write_summary'}}
    assert '$19.42' in call['messages'][0]['content'][0]['text']


def test_narrate_drops_sentences_with_unknown_amounts(monkeypatch):
    out, _ = _narrate(monkeypatch, {
        'headline': '어제 비용은 $37.25입니다.',
        'points': ['월말에는 $949.86이 예상됩니다.', 'khlee의 인스턴스가 $21.37를 썼습니다.'],
    })
    assert out['headline'] == '어제 비용은 $37.25입니다.'
    assert out['points'] == ['khlee의 인스턴스가 $21.37를 썼습니다.']


def test_narrate_falls_back_when_headline_is_unusable(monkeypatch):
    for bad in ({'points': []}, {'headline': '합계는 $999.00입니다.', 'points': 'x'}, {}):
        out, _ = _narrate(monkeypatch, bad)
        assert not out['by_model'] and out['points'] == []
        assert out['headline'] == insights.fallback_headline(_facts())
    assert '$37.25' in out['headline'] and '-$58.64' in out['headline']


def test_narrate_drops_points_that_repeat_the_headline(monkeypatch):
    line = 'hdjung의 인스턴스가 꺼져 비용이 내려왔습니다.'
    out, _ = _narrate(monkeypatch, {'headline': line, 'points': [line, line, '고정 비용은 그대로입니다.']})
    assert out['points'] == ['고정 비용은 그대로입니다.']


def test_temperature_is_omitted_for_anthropic_models():
    assert insights._inference_config('amazon.nova-lite-v1:0') == {'maxTokens': 800, 'temperature': 0}
    assert insights._inference_config('us.anthropic.claude-haiku-5-5') == {'maxTokens': 800}
