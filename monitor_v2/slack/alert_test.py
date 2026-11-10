"""
monitor_v2/slack/alert_test.py

system-monitoring 알림이 무엇을 지켜야 하는가.

  1. ALERT_CHANNEL_ID 가 없으면 아무것도 보내지 않는다 (로컬, pytest).
  2. 한 invocation 에서 같은 에러는 한 번만 보내고, 다음 invocation 에는 다시 보낸다.
  3. 메시지는 헤더(상태) → 무슨 일·처리 → 리포트/기준일/에러 필드 → 에러 원문 →
     두 링크 버튼 → Function / Request ID 순서다.
     botocore ClientError 는 Code 와 Message 를 그대로 보인다.
  4. 링크는 그 invocation 의 log stream 으로 간다 (콘솔 인코딩 '$252F' 등).
  5. 단계가 실패하면 (post_error) 리포트 채널과 알림 채널 양쪽에 FAILED 로 나간다.
  6. Slack 발송이 실패해도 예외를 올리지 않는다.

Slack 은 부르지 않는다. client._client 를 기록만 하는 가짜로 바꾼다.

실행: python3 -m pytest monitor_v2/slack/alert_test.py
"""
import os
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

os.environ.setdefault('SLACK_BOT_TOKEN', 'not-a-real-token')
os.environ.setdefault('SLACK_CHANNEL_ID', 'C000000000')

from monitor_v2.slack import alert, client  # noqa: E402

CTX = SimpleNamespace(
    function_name='monitor-v2-daily-report',
    aws_request_id='req-123',
    log_group_name='/aws/lambda/monitor-v2-daily-report',
    log_stream_name='2026/11/05/[$LATEST]abc',
)

DENIED = ClientError(
    {'Error': {'Code': 'AccessDeniedException',
               'Message': 'User is not authorized to perform: athena:StartQueryExecution'}},
    'StartQueryExecution')


class FakeSlack:
    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    def chat_postMessage(self, **kw):
        if self.fail:
            raise RuntimeError('slack down')
        self.calls.append(kw)
        return {'ts': '1'}


@pytest.fixture
def slack(monkeypatch):
    fake = FakeSlack()
    monkeypatch.setattr(client, '_client', fake)
    monkeypatch.setenv('ALERT_CHANNEL_ID', 'CALERT')
    monkeypatch.setenv('AWS_REGION', 'ap-northeast-2')
    alert.set_invocation(CTX, {'report_type': 'all'})
    return fake


def _text(blocks):
    return str(blocks)


def test_no_channel_sends_nothing(monkeypatch):
    fake = FakeSlack()
    monkeypatch.setattr(client, '_client', fake)
    monkeypatch.delenv('ALERT_CHANNEL_ID', raising=False)
    alert.set_invocation(CTX)
    assert alert.notify('x', DENIED) is False
    assert fake.calls == []


def test_same_error_once_per_invocation(slack):
    assert alert.notify('Athena CUR 조회', DENIED) is True
    assert alert.notify('Athena CUR 조회', DENIED) is False
    alert.set_invocation(CTX)
    assert alert.notify('Athena CUR 조회', DENIED) is True
    assert len(slack.calls) == 2


def test_message_fields_and_buttons(slack):
    alert.notify('Athena CUR 조회', DENIED,
                 handling='Cost Explorer 데이터로 대체했습니다.', meta={'date': '2026-11-05'})
    call = slack.calls[0]
    assert call['channel'] == 'CALERT'
    assert call['text'].startswith('⚠️ 리포트 대체 발송 | ')
    header, what, message, actions, footer = call['blocks']
    assert header['text']['text'].startswith('⚠️ 리포트 대체 발송 | ')
    assert what['text']['text'] == '*Athena CUR 조회*\nCost Explorer 데이터로 대체했습니다.'
    assert [f['text'] for f in what['fields']] == [
        '*리포트*\nMain 1·2 일일 비용 요약 및 EC2 상세',
        '*기준일*\n2026-11-05',
        '*에러*\n`AccessDeniedException`',
    ]
    assert message['text']['text'] == (
        '```User is not authorized to perform: athena:StartQueryExecution```')
    buttons = actions['elements']
    assert [b['text']['text'] for b in buttons] == ['Lambda 열기', 'CloudWatch 로그 열기']
    assert buttons[0]['url'].endswith('#/functions/monitor-v2-daily-report?tab=monitoring')
    assert ('log-group/$252Faws$252Flambda$252Fmonitor-v2-daily-report'
            '/log-events/2026$252F11$252F05$252F$255B$2524LATEST$255Dabc') in buttons[1]['url']
    assert footer['elements'][0]['text'] == (
        '`monitor-v2-daily-report`  ·  Request ID `req-123`')


def test_local_run_links_log_group():
    alert.set_invocation(None)
    blocks = alert.build_blocks('x', RuntimeError('boom'), 'FAILED')
    url = blocks[3]['elements'][1]['url']
    assert url.endswith('log-group/$252Faws$252Flambda$252Fmonitor-v2-daily-report')
    assert blocks[0]['text']['text'].startswith('🚨 리포트 발송 실패 | ')
    # 기준일을 모르면 그 필드는 없다
    assert [f['text'] for f in blocks[1]['fields']] == [
        '*리포트*\nMain 1·2 일일 비용 요약 및 EC2 상세', '*에러*\n`RuntimeError`']


def test_post_error_also_alerts_failed(slack):
    # 리포트 채널 발송도 같은 가짜 _client 로 간다. 알림 채널로 간 것만 본다.
    client.post_error('cost_collect', RuntimeError('athena down'), {'report_type': 'all'})
    alert_calls = [c for c in slack.calls if c['channel'] == 'CALERT']
    assert len(alert_calls) == 1
    blocks = alert_calls[0]['blocks']
    assert blocks[0]['text']['text'].startswith('🚨 리포트 발송 실패 | ')
    assert blocks[1]['text']['text'].startswith('*비용 데이터 수집 단계 (`cost_collect`)*\n')
    # 리포트 채널로 간 실패 메시지도 같은 제목과 단계 이름을 쓴다
    report = [c for c in slack.calls if c['channel'] != 'CALERT'][0]
    assert '🚨 리포트 발송 실패' in _text(report['blocks'])
    assert '비용 데이터 수집 단계' in _text(report['blocks'])


def test_slack_failure_is_swallowed(monkeypatch):
    monkeypatch.setattr(client, '_client', FakeSlack(fail=True))
    monkeypatch.setenv('ALERT_CHANNEL_ID', 'CALERT')
    alert.set_invocation(CTX)
    assert alert.notify('x', DENIED) is False
