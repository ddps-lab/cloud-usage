"""
monitor_v2/cost/report_analysis.py

Main 3 메시지 + 스레드 1개를 Slack에 발송한다.

메인 (한 화면에 읽히도록 글만 둔다):
    헤더        — "🔍 AWS 비용 분석 | {d1_date} (요일) | {account}"
    핵심 수치   — 어제 총비용 / 이번 달 누계(N일 경과)
    AI 요약     — 요약 / 어제 비용 / 이번 달 누계 (Nova Micro)
    Top 사용자  — 이번 달 사용자 Top N, 신규 발생 (Python 렌더링)
    context     — 데이터 소스 / 모델

스레드 (어제 vs 그제 변화 표):
    Q9  서비스별 / Q10 사용 유형별 / Q11 리소스별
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
from .analysis import collect_all

ACCOUNT_NAME      = os.environ.get('ACCOUNT_NAME')
_BEDROCK_MODEL_ID = os.environ.get('BEDROCK_MODEL_ID', 'amazon.nova-micro-v1:0')
_RESOURCE_ID_MAX  = 36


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


def _split_summary(summary: str) -> tuple:
    """
    LLM 요약 텍스트를 (opening, yesterday, mtd) 3-tuple 로 분할.

    LLM 출력 구조:
        <opening line(s)>

        ■ 어제 비용 분석
        <yesterday body>

        ■ 이번 달 누계 분석
        <mtd body>

    Returns:
        (opening, yesterday_body, mtd_body) — 각 항목은 헤더 제외 본문만.
        섹션이 없으면 빈 문자열.
    """
    parts = re.split(r'\n\s*■\s*', summary.strip())
    opening = parts[0].strip() if parts else summary.strip()

    yesterday_body, mtd_body = '', ''
    for part in parts[1:]:
        if not part.strip():
            continue
        head, _, body = part.partition('\n')
        head = head.strip()
        body = body.strip()
        if '어제' in head:
            yesterday_body = body
        elif '누계' in head:
            mtd_body = body
    return opening, yesterday_body, mtd_body


def _build_main3(analysis: dict) -> list:
    d1_date           = analysis['d1_date']
    d1_total          = analysis['d1_total']
    summary           = analysis['summary']
    mtd_total         = analysis.get('mtd_total', 0.0)
    mtd_days_elapsed  = analysis.get('mtd_days_elapsed', 0)
    top_users_section = analysis.get('top_users_section', '')
    new_costs_section = analysis.get('new_costs_section', '')
    data_source       = analysis.get('data_source', 'CUR')
    fallback_reason   = analysis.get('fallback_reason')

    kpis = [
        kpi(f"어제 ({d1_date:%m-%d}) 총비용", money(d1_total)),
        (
            kpi("이번 달 누계", money(mtd_total), f"{mtd_days_elapsed}일 경과")
            if mtd_total > 0 else kpi("이번 달 누계", "데이터 없음")
        ),
    ]

    opening, yesterday_body, mtd_body = _split_summary(summary)

    summary_blocks = []
    if opening:
        summary_blocks.append(_section(f"*📝 요약*\n{opening}"))
    if yesterday_body:
        summary_blocks.append(_section(f"*어제 비용*\n{yesterday_body}"))
    if mtd_body:
        summary_blocks.append(_section(f"*이번 달 누계*\n{mtd_body}"))
    if not summary_blocks:
        # 분할 실패 fallback — 원문 그대로
        summary_blocks.append(_section(f"*📝 요약*\n{summary}"))

    # Top 사용자 / 신규 발생은 Python에서 결정론적으로 렌더링한 결과.
    # LLM이 카운트를 흔들거나 통째로 누락하는 사고를 회피하기 위해 별도 블록으로 발송.
    extra_blocks = []
    if top_users_section:
        extra_blocks.append(_section(top_users_section))
    if new_costs_section:
        extra_blocks.append(_section(new_costs_section))
    if extra_blocks:
        extra_blocks.insert(0, _divider())

    # CE 로 대체한 날은 CUR 과 무엇이 다른지 맨 위에 적는다. 생성자 / 리소스 표가
    # 평소와 다르게 보이는 이유를 읽는 사람이 바로 알 수 있어야 한다.
    fallback_blocks = []
    if data_source == 'CE':
        fallback_blocks = [_context(
            f"⚠️ {fallback_reason or 'CUR 데이터 없음'} → Cost Explorer 값으로 대체했습니다, "
            "aws:createdBy 기준이라 상세한 IAM User 구분은 되지 않을 수 있습니다."
        )]
    source_label = "Cost Explorer (CUR 대체)" if data_source == 'CE' else "CUR"

    return [
        _header(title("🔍", "AWS 비용 분석", d1_date, ACCOUNT_NAME)),
        *fallback_blocks,
        _fields_section(kpis),
        _divider(),
        *summary_blocks,
        *extra_blocks,
        _context(
            f"🧵 스레드에 서비스 · 리소스별 변화 표가 있습니다.  |  "
            f"데이터 소스: {source_label}  ·  모델: {_BEDROCK_MODEL_ID}"
        ),
    ]


def _build_main3_thread(analysis: dict) -> list:
    """어제 vs 그제 변화 표 3개. 메인 메시지를 한 화면에 두려고 스레드로 뺐다."""
    service_rows  = analysis['service_rows']
    usage_rows    = analysis['usage_type_rows']
    resource_rows = analysis['resource_rows']
    data_source   = analysis.get('data_source', 'CUR')

    return [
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
