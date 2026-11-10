"""
monitor_v2/cost/report_analysis.py

Main 3 메시지 + 스레드 1개를 Slack에 발송한다.

메인 (위에서부터 결론 → 근거 순):
    헤더          — "🔍 AWS 비용 분석 | {d1_date} (요일) | {account}"
    핵심 수치     — 어제 총비용(그제 대비) / 평소 대비(이번 달 일평균의 N%)
    한 줄 결론    — 모델이 쓴 결론 1문장 + 해석 최대 2개 (insights.narrate)
    어제 달라진 것 — 그제 대비 크게 늘거나 준 항목과 주인
    어제 비용 구성 — 큰 서비스 3개와 그 안의 주요 항목
    확인해 볼 것   — 신규 · 종일 가동 · 평소보다 높음 · 태그 없음 · 집중
    이번 달       — 누계 · 일평균 · 서비스 비중 · 사용자 비중 (각 한 줄)
    context       — 데이터 소스 / 요약을 쓴 모델

"한 줄 결론" 말고는 전부 insights.build_facts 가 수치에서 뽑은 사실을 그대로 그린다.

스레드:
    이번 달 사용자 Top N 상세 (사용자별 주요 항목)
    어제 vs 그제 변화 표 —    Q9  서비스별 / Q10 사용 유형별 / Q11 리소스별
"""

import os
import re
from datetime import date

from ..slack import client as slack
from ..utils.blocks import (
    header as _header, section as _section, divider as _divider,
    fields_section as _fields_section, context as _context,
    table_section as _table_section,
    short_service, short_creator, title, money, kpi,
)
from . import insights
from .analysis import collect_all

ACCOUNT_NAME      = os.environ.get('ACCOUNT_NAME')
_BEDROCK_MODEL_ID = os.environ.get('BEDROCK_MODEL_ID', 'amazon.nova-lite-v1:0')
_RESOURCE_ID_MAX  = 36
_RESOURCE_TABLE_ROWS = 10


def _fmt_diff(v: float) -> str:
    if abs(v) < 0.005:
        return "–"
    return f"▲ +${v:,.2f}" if v > 0 else f"▼ -${abs(v):,.2f}"


def _short_resource(resource_id: str) -> str:
    """ARN 은 마지막 토막만 남기고, 그래도 길면 앞을 자른다. (i-xxx / vol-xxx 는 그대로)"""
    rid = resource_id or '-'
    if rid.startswith('arn:'):
        rid = re.split(r'[/:]', rid)[-1] or rid
    return rid if len(rid) <= _RESOURCE_ID_MAX else '…' + rid[-(_RESOURCE_ID_MAX - 1):]


def _creator_cell(raw) -> str:
    """태그 없는 리소스에 붙는 '<서비스> - <usage type>' 대체 이름은 표에서 '-' 로 비운다."""
    name = short_creator(raw) if raw else '-'
    return '-' if name.startswith('태그 없음') else name


def _service_rows(rows: list) -> list:
    return [
        [short_service(r['service']), money(r['cost_d1']), money(r['cost_d2']), _fmt_diff(r['diff'])]
        for r in rows
    ] or [["(데이터 없음)", "", "", ""]]


def _usage_type_rows(rows: list) -> list:
    return [
        [short_service(r['service']), r['usage_type'],
         money(r['cost_d1']), money(r['cost_d2']), _fmt_diff(r['diff'])]
        for r in rows
    ] or [["(데이터 없음)", "", "", "", ""]]


def _resource_rows(rows: list, data_source: str = 'CUR') -> list:
    empty = "(Cost Explorer 는 리소스 단위 미제공)" if data_source == 'CE' else "(데이터 없음)"
    return [
        [_short_resource(r['resource_id']), r['usage_type'], _creator_cell(r.get('iam_user')),
         money(r['cost_d1']), _fmt_diff(r['diff'])]
        for r in rows
    ] or [[empty, "", "", "", ""]]


_KIND_MARK = {'신규': '🆕', '종일 가동': '⏱️', '평소보다 높음': '📈', '태그 없음': '🏷️', '집중': '👤'}


def _signed(v: float) -> str:
    return f"+{money(v)}" if v >= 0 else f"-{money(abs(v))}"


def _summary_blocks(facts: dict, narrative: dict) -> list:
    """한 줄 결론 + 해석. 모델이 쓴 문장이고, 실패한 날은 Python 이 만든 결론 한 줄만."""
    text = f"*💡 {narrative['headline']}*"
    if narrative.get('points'):
        text += "\n" + "\n".join(f"• {p}" for p in narrative['points'])
    return [_section(text)]


def _driver_blocks(facts: dict) -> list:
    if not facts['drivers']:
        return []
    lines = []
    for d in facts['drivers']:
        arrow = "▲" if d['diff'] > 0 else "▼"
        lines.append(f"{arrow} *{_signed(d['diff'])}*  {insights.driver_line(d)}  `{d['kind']}`")
    return [_section("*어제 달라진 것*  ·  그제 대비\n" + "\n".join(lines))]


def _composition_blocks(facts: dict) -> list:
    comp = facts['composition']
    if not comp['main']:
        return []
    lines = []
    for s in comp['main']:
        lines.append(f"*{s['service']}  {money(s['cost'])}*  ({s['share_pct']:.0f}%)")
        lines += [f"      ◦ {insights.item_line(i)}" for i in s['items']]
    if comp['rest']:
        lines.append("그 외  " + "  ·  ".join(f"{n} {money(c)}" for n, c in comp['rest']))
    return [_section("*어제 비용 구성*\n" + "\n".join(lines))]


def _watch_blocks(facts: dict) -> list:
    if not facts['watch']:
        return []
    lines = [f"{_KIND_MARK.get(w['kind'], '•')} `{w['kind']}`  {w['text']}" for w in facts['watch']]
    return [_section("*확인해 볼 것*\n" + "\n".join(lines))]


def _month_line(facts: dict) -> str:
    m = facts['month']
    if m['total'] <= 0:
        return ''
    lines = [f"*이번 달*  누계 {money(m['total'])}  ·  일평균 {money(m['daily_avg'])}"]
    if m['services']:
        lines.append("서비스  " + "  ·  ".join(f"{n} {pct:.0f}%" for n, pct in m['services']))
    if m['users']:
        lines.append("사용자  " + "  ·  ".join(f"{n} {pct:.0f}%" for n, pct in m['users']))
    return "\n".join(lines)


def _build_main3(analysis: dict) -> list:
    d1_date           = analysis['d1_date']
    facts             = analysis['facts']
    narrative         = analysis['narrative']
    data_source       = analysis.get('data_source', 'CUR')
    fallback_reason   = analysis.get('fallback_reason')

    pace = facts['pace']
    kpis = [
        kpi(f"어제 ({d1_date:%m-%d}) 총비용", money(facts['d1_total']),
            f"그제 대비 {_signed(facts['diff'])}"),
        (
            kpi("평소 대비", f"일평균의 {pace['ratio_pct']:.0f}%",
                f"{pace['label']}  ·  일평균 {money(pace['daily_avg'])}")
            if pace['ratio_pct'] is not None
            else kpi("이번 달 누계", money(facts['month']['total']) if facts['month']['total'] > 0 else "데이터 없음")
        ),
    ]

    detail_blocks = [
        *_driver_blocks(facts),
        *_composition_blocks(facts),
        *_watch_blocks(facts),
    ]

    month_blocks = []
    month_line = _month_line(facts)
    if month_line:
        month_blocks.append(_section(month_line))

    # CE 로 대체한 날은 CUR 과 무엇이 다른지 맨 위에 적는다. 생성자 / 리소스 표가
    # 평소와 다르게 보이는 이유를 읽는 사람이 바로 알 수 있어야 한다.
    fallback_blocks = []
    if data_source == 'CE':
        fallback_blocks = [_context(
            f"⚠️ {fallback_reason or 'CUR 데이터 없음'} → Cost Explorer 값으로 대체했습니다, "
            "aws:createdBy 기준이라 상세한 IAM User 구분은 되지 않을 수 있습니다."
        )]
    source_label = "Cost Explorer (CUR 대체)" if data_source == 'CE' else "CUR"
    writer = _BEDROCK_MODEL_ID if narrative.get('by_model') else "모델 미사용 (자동 문장)"

    return [
        _header(title("🔍", "AWS 비용 분석", d1_date, ACCOUNT_NAME)),
        *fallback_blocks,
        _fields_section(kpis),
        *_summary_blocks(facts, narrative),
        *([_divider(), *detail_blocks] if detail_blocks else []),
        *([_divider(), *month_blocks] if month_blocks else []),
        _context(
            f"🧵 스레드에 사용자별 상세와 서비스 · 리소스별 변화 표가 있습니다.  |  "
            f"데이터 소스: {source_label}  ·  요약: {writer}"
        ),
    ]


def _build_main3_thread(analysis: dict) -> list:
    """이번 달 사용자 Top N 상세 + 어제 vs 그제 변화 표 3개. 메인을 한 화면에 두려고 스레드로 뺐다."""
    service_rows  = analysis['service_rows']
    usage_rows    = analysis['usage_type_rows']
    resource_rows = analysis['resource_rows'][:_RESOURCE_TABLE_ROWS]
    data_source   = analysis.get('data_source', 'CUR')

    top_users_section = analysis.get('top_users_section', '')
    user_blocks = [_section(top_users_section), _divider()] if top_users_section else []

    return [
        *user_blocks,
        *_table_section(
            f"*① 서비스별 변화 Top {len(service_rows)}*  ·  어제 vs 그제",
            ["서비스", "어제", "그제", "변화"],
            _service_rows(service_rows),
        ),
        _divider(),
        *_table_section(
            f"*② 사용 유형별 변화 Top {len(usage_rows)}*",
            ["서비스", "사용 유형", "어제", "그제", "변화"],
            _usage_type_rows(usage_rows),
        ),
        _divider(),
        *_table_section(
            f"*③ 리소스별 변화 Top {len(resource_rows)}*",
            ["리소스", "사용 유형", "생성자", "어제", "변화"],
            _resource_rows(resource_rows, data_source),
        ),
    ]


def send_main3_report(d1_date: date) -> None:
    """
    Main 3 발송. mtd_this 는 collect_all 내부에서 수집한다.

    Bedrock 호출이 실패한 경우 fallback 텍스트가 포함된 메인 메시지를 먼저
    발송한 뒤, 보관해 둔 예외(llm_error)를 그대로 raise 한다. 호출자
    (lambda_handler 의 ai_analysis 단계) 가 이를 catch 해 slack.post_error 로
    별도 에러 알림을 채널에 추가 발송한다.

    Args:
        d1_date: 리포트 기준일
    """
    analysis = collect_all(d1_date)
    main_ts = slack.post_blocks(
        _build_main3(analysis),
        fallback_text=f"AWS 비용 분석 {d1_date} / {ACCOUNT_NAME}",
    )
    slack.post_blocks(
        _build_main3_thread(analysis),
        fallback_text="서비스 · 리소스별 변화",
        thread_ts=main_ts,
    )

    llm_error = analysis.get('llm_error')
    if llm_error is not None:
        raise llm_error
