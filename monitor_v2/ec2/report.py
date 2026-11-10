"""
monitor_v2/ec2/report.py

Main 2 메시지 (EC2 전용) + 스레드 3개를 Block Kit으로 순차 발송하고 조건부 DM을 발송한다.

발송 순서:
    1. Main 2   — 핵심 수치 4칸 + 순위 목록 4개 (인스턴스 타입 어제/이번 달, 리전, 사용자)
    2. Thread 1 — 전체 인스턴스 상세 (리전별 메시지, 구매유형 · 상태별 표)
    3. Thread 2 — 미사용 리소스 목록 (EBS + Snapshot)
    4. Thread 3 — IAM User별 EC2 비용 분석

환경변수:
    ACCOUNT_NAME: AWS 계정 별칭 (표시용)
"""

import logging
import os
from datetime import datetime, timedelta, timezone
from pprint import pprint

import boto3

from ..utils.blocks import (
    header as _header, section as _section, divider as _divider,
    context as _context, table_section as _table_section,
    fields_section as _fields_section,
    split_by_aggregate as _split_by_aggregate,
    calc_change, EC2_SERVICES,
    short_creator as _shorten_creator, title, money, trend, kpi, ranked_lines,
)
from ..utils.tax import TAX_MULTIPLIER
from .iam_resolver import get_slack_user_id
from ..slack import client as slack

ACCOUNT_NAME        = os.environ.get('ACCOUNT_NAME', 'hyu-ddps')
STOPPED_DM_HOURS    = 24
SNAPSHOT_ALERT_DAYS = 60
KST                 = timezone(timedelta(hours=9))

_BEDROCK_MODEL_ID = os.environ.get('BEDROCK_MODEL_ID', 'us.anthropic.claude-haiku-5-5')
_BEDROCK_REGION   = os.environ.get('BEDROCK_REGION', 'us-east-1')

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Spot 절감 AI 요약 (CUR 버전 전용)
# ---------------------------------------------------------------------------

_SPOT_SYSTEM_PROMPT = """\
당신은 AWS EC2 비용 최적화 분석 도우미입니다.
사용자가 On-Demand 인스턴스 사용 현황과 Spot 전환 시 절감 추정액을 제공하면,
한국어로 간결하게 요약합니다.

=== 출력 형식 ===

첫 줄: "어제 On-Demand 총비용 $X.XX, Spot 전환 시 약 $Y.YY 절감 가능 (약 Z%)입니다."
빈 줄
절감 기회 상위 항목 (절감액 큰 순, 최대 5개):
사용자명 — 인스턴스타입  실 비용 $X.XX → Spot 추정 ~$Y.YY  (▼ Z%)

=== 규칙 ===
절감액이 $0.01 미만인 항목은 제외하세요.
생성자 이름은 반드시 포함하세요.
금액은 양수만 표시하세요.
인스턴스 ID(i-xxx) 포함 금지.
마크다운(** * #) 사용 금지."""


def _build_spot_user_message(
    instance_cost: dict,
    spot_prices: dict,
    d1_date,
) -> str | None:
    """
    Bedrock에 전달할 Spot 절감 분석 user message 구성.
    절감 기회가 전혀 없으면 None 반환.
    """
    total_od   = 0.0
    total_spot = 0.0
    lines      = []

    for iid, ic in instance_cost.items():
        itype     = ic.get('instance_type', '')
        region    = ic.get('region', '')
        od_cost   = ic.get('cost', 0.0)
        usage_hrs = ic.get('usage_hours', 0.0)
        iam_user  = ic.get('iam_user', '') or '(생성자 미상)'

        if not itype or not region or usage_hrs <= 0:
            continue

        sp_hr = spot_prices.get(itype, {}).get(region)
        if not sp_hr:
            continue

        spot_est = usage_hrs * sp_hr
        savings  = od_cost - spot_est

        total_od   += od_cost
        total_spot += spot_est

        if savings > 0.01:
            pct = savings / od_cost * 100 if od_cost > 0 else 0
            lines.append({
                'iam_user': iam_user,
                'itype':    itype,
                'region':   region,
                'od_cost':  od_cost,
                'spot_est': spot_est,
                'savings':  savings,
                'pct':      pct,
            })

    if not lines:
        return None

    lines.sort(key=lambda x: x['savings'], reverse=True)

    total_savings = total_od - total_spot
    total_pct     = (total_savings / total_od * 100) if total_od > 0 else 0

    detail_text = '\n'.join(
        f"- {l['iam_user']}: {l['itype']} ({l['region']}) | "
        f"실 비용: ${l['od_cost']:.2f} | Spot 추정: ~${l['spot_est']:.2f} | "
        f"절감 가능: ~${l['savings']:.2f} ({l['pct']:.0f}%)"
        for l in lines[:10]
    )

    return (
        f"어제({d1_date}) EC2 On-Demand 인스턴스 사용 현황\n"
        f"전체 On-Demand 비용: ${total_od:.2f}\n"
        f"Spot 전환 시 예상 비용: ~${total_spot:.2f}\n"
        f"절감 가능 총액: ~${total_savings:.2f} ({total_pct:.0f}%)\n\n"
        f"인스턴스별 현황:\n{detail_text}\n\n"
        f"위 데이터를 요약하세요."
    )


def _generate_spot_ai_summary(
    instance_cost: dict,
    spot_prices: dict,
    d1_date,
) -> str:
    """
    모델로 Spot 절감 기회 요약 생성.
    절감 기회 없거나 Bedrock 실패 시 빈 문자열 반환.
    """
    user_message = _build_spot_user_message(instance_cost, spot_prices, d1_date)
    if not user_message:
        return ''

    try:
        # Converse API 는 모델 계열과 무관하게 같은 요청 형식을 쓴다 (Nova · Claude · 그 외).
        bedrock = boto3.client('bedrock-runtime', region_name=_BEDROCK_REGION)
        config  = {'maxTokens': 800}
        if 'anthropic' not in _BEDROCK_MODEL_ID:      # Anthropic 모델은 temperature 를 받지 않는다
            config['temperature'] = 0
        resp = bedrock.converse(
            modelId=_BEDROCK_MODEL_ID,
            system=[{'text': _SPOT_SYSTEM_PROMPT}],
            messages=[{'role': 'user', 'content': [{'text': user_message}]}],
            inferenceConfig=config,
        )
        # 모델에 따라 text 앞에 다른 종류의 블록이 올 수 있어 text 블록만 모은다.
        parts = resp['output']['message']['content']
        return ''.join(p['text'] for p in parts if 'text' in p).strip()

    except Exception as e:
        log.error("Spot AI 요약 Bedrock 호출 실패: %s", e)
        return ''


def _region_label(region: str) -> str:
    return f"{region}"


def _uptime_str(launch_time) -> str:
    """업타임 hh:mm:ss 형식."""
    if not launch_time:
        return '-'
    now    = datetime.now(timezone.utc)
    delta  = now - launch_time
    h, rem = divmod(int(delta.total_seconds()), 3600)
    m, s   = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def _fmt_dt(dt) -> str:
    """datetime → KST 날짜+시간 문자열. None이면 '-'."""
    if not dt:
        return '-'
    return dt.astimezone(KST).strftime('%Y-%m-%d %H:%M KST')


def _ec2_by_user(by_creator: dict) -> dict:
    """EC2 서비스만 필터링한 creator별 합산 비용."""
    totals = {}
    for svc, creators in by_creator.items():
        if svc in EC2_SERVICES:
            for creator, cost in creators.items():
                totals[creator] = totals.get(creator, 0.0) + cost
    return totals


# ---------------------------------------------------------------------------
# Main 2 본문
# ---------------------------------------------------------------------------

def _type_totals(type_cost: dict) -> list:
    """{itype: {region: cost}} → 비용 큰 순 [(itype, 합계)]."""
    return sorted(
        ((itype, sum(regions.values())) for itype, regions in type_cost.items()),
        key=lambda x: x[1], reverse=True,
    )


def _build_main2(
    d1_date,
    ec2_type_cost: dict,
    ec2_type_cost_mtd: dict,
    ec2_d1: float,
    ec2_d2: float,
    ec2_mtd: float,
    ec2_user_mtd: dict,
    spot_d1: float = 0.0,
    spot_d2: float = 0.0,
    spot_mtd: float = 0.0,
    spot_ai_summary: str = '',
) -> list:
    """
    핵심 수치 4칸 + 순위 목록 4개(2열 × 2줄).

    리전은 비용이 발생한 곳만 표시한다 (stopped 전용 리전 = $0, 미포함).
    인스턴스 타입은 어제 / 이번 달, 사용자는 이번 달 EC2 비용 기준.
    """
    d, p = calc_change(ec2_d1, ec2_d2)

    region_totals: dict = {}
    for regions in ec2_type_cost.values():
        for region, cost in regions.items():
            region_totals[region] = region_totals.get(region, 0.0) + cost
    sorted_regions = sorted(region_totals.items(), key=lambda x: x[1], reverse=True)

    top_users = sorted(
        ((_shorten_creator(c), cost) for c, cost in ec2_user_mtd.items()),
        key=lambda x: x[1], reverse=True,
    )

    if spot_d1 > 0 or spot_d2 > 0 or spot_mtd > 0:
        sd, sp    = calc_change(spot_d1, spot_d2)
        spot_note = f"{trend(sd, sp)}  ·  이번 달 {money(spot_mtd)}"
        spot_kpi  = kpi("Spot (어제)", money(spot_d1), spot_note)
    else:
        spot_kpi  = kpi("Spot", "사용 없음", "어제 · 이번 달 $0.00")

    kpis = [
        kpi(f"EC2 어제 ({d1_date:%m-%d})", money(ec2_d1)),
        kpi("전일 대비", trend(d, p), f"그제 {money(ec2_d2)}"),
        kpi("이번 달 누계", money(ec2_mtd), f"{d1_date.day}일 경과"),
        spot_kpi,
    ]

    rankings = [
        f"*인스턴스 타입 · 어제*\n{ranked_lines(_type_totals(ec2_type_cost))}",
        f"*인스턴스 타입 · 이번 달*\n{ranked_lines(_type_totals(ec2_type_cost_mtd))}",
        f"*리전 · 어제 ({len(sorted_regions)}곳)*\n{ranked_lines(sorted_regions)}",
        f"*사용자 · 이번 달*\n{ranked_lines(top_users)}",
    ]

    blocks = [
        _header(title("🖥️", "EC2", d1_date, ACCOUNT_NAME)),
        _fields_section(kpis),
        _divider(),
        _fields_section(rankings[:2]),
        _fields_section(rankings[2:]),
    ]

    if spot_ai_summary:
        blocks.extend([
            _divider(),
            _section(f"*💡 Spot 전환 시 절감 기회*\n{spot_ai_summary}"),
        ])

    blocks.append(_context("🧵 스레드에 인스턴스 상세 · 미사용 리소스 · 사용자별 EC2 비용이 있습니다."))
    return blocks


# ---------------------------------------------------------------------------
# Thread 1: 전체 인스턴스 상세 — 리전별 코드 블록
# ---------------------------------------------------------------------------

def _cost_comparison(
    iid: str,
    itype: str,
    region: str,
    purchase: str,
    instance_cost: dict,
    spot_prices: dict,
) -> str:
    """
    On-Demand 인스턴스의 실 비용 vs Spot 추정 비용 비교 문자열.

    공식: spot_estimate = CUR usage_hours × describe_spot_price_history 리전 평균 단가
    절감액이 없거나 데이터 부족 시 실 비용만 표시.
    """
    if purchase != 'On-Demand':
        return '-'
    ic = instance_cost.get(iid)
    if not ic or ic.get('usage_hours', 0) <= 0:
        return '-'
    od_cost = ic['cost']
    sp_hr   = spot_prices.get(itype, {}).get(region)
    if not sp_hr:
        return f"${od_cost:.2f}"
    spot_est = ic['usage_hours'] * sp_hr
    savings  = od_cost - spot_est
    if savings <= 0.01:
        return f"${od_cost:.2f}"
    pct = savings / od_cost * 100 if od_cost > 0 else 0
    return f"${od_cost:.2f}|Spot~${spot_est:.2f}(▼{pct:.0f}%)"


def _format_region_instances_blocks(
    region: str,
    instances: list,
    creator_map: dict,
    dm_targets: list,
    now: datetime,
    instance_cost: dict | None = None,
    spot_prices: dict | None = None,
) -> list:
    """
    리전의 인스턴스를 region >> 구매유형 >> 상태 계층으로 Markdown 테이블 블록으로 포매팅.
    업타임: hh:mm:ss (running), 실행시점 + 종료시점 KST 표시.

    Args (CUR 전용):
        instance_cost: {instance_id: {'cost','usage_hours','instance_type','region','iam_user'}}
        spot_prices:   {instance_type: {region: float}}  시간당 Spot 단가
        두 인자가 모두 존재할 때 "비용 비교" 컬럼이 테이블에 추가된다.
    """
    has_cost_cmp = bool(instance_cost)

    by_purchase: dict = {}
    for inst in instances:
        by_purchase.setdefault(inst['purchase_option'], {}).setdefault(inst['state'], []).append(inst)

    blocks = []

    for purchase in ['On-Demand', 'Spot']:
        if purchase not in by_purchase:
            continue

        for state in ['running', 'stopped', 'terminated']:
            if state not in by_purchase[purchase]:
                continue
            inst_list = by_purchase[purchase][state]
            rows      = []

            for inst in inst_list:
                iid     = inst['instance_id']
                itype   = inst['instance_type']
                name    = inst['name'] or iid
                creator = creator_map.get(iid, 'Unknown')
                short   = _shorten_creator(creator)

                launch_str = _fmt_dt(inst.get('launch_time'))

                if state == 'running':
                    uptime   = _uptime_str(inst.get('launch_time'))
                    time_col = f"업타임: {uptime}"
                else:
                    t        = inst.get('state_transition_time') or inst.get('launch_time')
                    stop_str = _fmt_dt(t)
                    time_col = f"종료: {stop_str}"

                    if state == 'stopped' and t:
                        stopped_hours = (now - t).total_seconds() / 3600
                        if stopped_hours >= STOPPED_DM_HOURS:
                            time_col += f" (!{int(stopped_hours)}h 경과)"
                            dm_targets.append({
                                'creator':     creator,
                                'instance_id': iid,
                                'name':        name,
                                'reason':      f'stopped {int(stopped_hours)}시간 경과',
                            })

                row = [name, iid, itype, launch_str, time_col, short]
                if has_cost_cmp:
                    row.append(_cost_comparison(
                        iid, itype, region, purchase,
                        instance_cost or {}, spot_prices or {},
                    ))
                rows.append(row)

            headers = ["이름", "ID", "타입", "시작", "업타임/종료", "생성자"]
            if has_cost_cmp:
                headers.append("비용 비교")

            blocks.extend(_table_section(
                f"*{purchase} · {state}*  ({len(inst_list)}대)",
                headers,
                rows,
            ))

    return blocks


# ---------------------------------------------------------------------------
# Thread 2: 미사용 리소스 목록
# ---------------------------------------------------------------------------

def _build_thread2_unused(
    unused_ebs: list,
    unused_snapshots: list,
    stopped_instances: list,
    creator_map: dict,
) -> list:
    ebs_rows = [
        [
            vol['region'],
            vol['volume_id'],
            vol['volume_type'],
            f"{vol['size_gb']}GB",
            f"{vol['age_days']}일",
            ('kubernetes  ' if vol['is_k8s'] else '') + (
                _shorten_creator(vol['iam_user']) if vol.get('iam_user') else ''
            ),
        ]
        for vol in sorted(unused_ebs, key=lambda x: x['age_days'], reverse=True)
    ] or [["없음", "", "", "", "", ""]]

    snap_rows = [
        [
            snap['region'],
            snap['snapshot_id'],
            f"{snap['size_gb']}GB",
            f"{snap['age_days']}일",
            snap.get('name') or '태그 없음',
        ]
        for snap in sorted(unused_snapshots, key=lambda x: x['age_days'], reverse=True)
    ] or [["없음", "", "", "", ""]]

    def _stopped_sort_key(inst):
        t = inst.get('state_transition_time') or inst.get('launch_time')
        return t if t else datetime.min.replace(tzinfo=timezone.utc)

    stopped_rows = [
        [
            inst['region'],
            inst['name'] or inst['instance_id'],
            inst['instance_id'],
            inst['instance_type'],
            inst['purchase_option'],
            _fmt_dt(inst.get('state_transition_time') or inst.get('launch_time')),
            _shorten_creator(
                creator_map.get(inst['instance_id'])
                or inst.get('iam_user')
                or 'Unknown'
            ),
        ]
        for inst in sorted(stopped_instances, key=_stopped_sort_key)
    ] or [["없음", "", "", "", "", "", ""]]

    return [
        _section("*② 미사용 리소스*"),
        *_table_section(
            f"*Stopped 인스턴스*  ({len(stopped_instances)}대)",
            ["리전", "이름", "ID", "타입", "구매", "중지 시각", "생성자"],
            stopped_rows,
        ),
        _divider(),
        *_table_section(
            f"*미사용 EBS 볼륨*  ({len(unused_ebs)}개)",
            ["리전", "볼륨 ID", "타입", "크기", "경과", "비고 (생성자)"],
            ebs_rows,
        ),
        _divider(),
        *_table_section(
            f"*미사용 Snapshot*  ({len(unused_snapshots)}개)",
            ["리전", "스냅샷 ID", "크기", "경과", "비고 (Name 태그)"],
            snap_rows,
        ),
    ]


# ---------------------------------------------------------------------------
# Thread 3: IAM User별 EC2 비용 분석
# ---------------------------------------------------------------------------

def _build_thread3_ec2_by_user(
    by_creator: dict,
    by_creator_mtd: dict,
    d1_date=None,
) -> list:
    d1_totals  = _ec2_by_user(by_creator)
    mtd_totals = _ec2_by_user(by_creator_mtd)

    all_creators = set(d1_totals) | set(mtd_totals)
    sorted_rows  = sorted(
        [(c, d1_totals.get(c, 0.0), mtd_totals.get(c, 0.0)) for c in all_creators],
        key=lambda x: x[2],
        reverse=True,
    )

    table_rows = []
    for c, d1, mtd in sorted_rows:
        if d1 <= 0 and mtd <= 0:
            continue
        table_rows.append([_shorten_creator(c), money(d1) if d1 > 0 else "-", money(mtd)])

    if not table_rows:
        table_rows = [["(데이터 없음)", "", ""]]

    return [
        *_table_section(
            "*③ 사용자별 EC2 비용*  ·  이번 달 누계 순",
            ["사용자", "어제", "이번 달"],
            table_rows,
        ),
    ]


# ---------------------------------------------------------------------------
# DM 발송
# ---------------------------------------------------------------------------

def _send_dms(dm_targets: list) -> None:
    for target in dm_targets:
        slack_uid = get_slack_user_id(target['creator'])
        if not slack_uid:
            print(f"[DM 스킵] IAM_SLACK_USER_MAP 미등록: {target['creator']}")
            continue

        msg = (
            f"미사용 리소스 알림\n"
            f"인스턴스: {target['name']} ({target['instance_id']})\n"
            f"사유: {target['reason']}\n"
            f"정리해주시길 부탁드립니다."
        )
        slack.send_dm(slack_uid, msg)


# ---------------------------------------------------------------------------
# 진입점
# ---------------------------------------------------------------------------

# 금액은 전부 세후(VAT 포함 추정)로 맞춘다 (utils/tax.py).
# cost_data(서비스 합계 · 사용자별)는 수집 단계에서 이미 세후다. ec2_data(인스턴스 타입 ·
# 리전 · Spot · 인스턴스별 비용 · Spot 단가)만 세전이라 여기서 곱한다.


def _apply_tax_nested(type_cost: dict, mult: float) -> dict:
    """{itype: {region: cost}} 의 모든 비용에 세금 배수를 곱한 새 dict 반환."""
    return {
        itype: {region: cost * mult for region, cost in regions.items()}
        for itype, regions in type_cost.items()
    }


def send_main2_report(cost_data: dict, ec2_data: dict) -> None:
    """
    Main 2 + 스레드 3개를 Block Kit으로 순차 발송하고, 조건부 DM을 발송한다.

    Thread 1은 리전별로 분리 발송한다. 각 리전은 코드 블록(rich_text_preformatted)으로
    표시되며, 내용이 길면 Slack이 자동으로 '간략히 보기 / 더 보기' 토글을 추가한다.

    Args:
        cost_data: cost/data.py collect_all()의 반환값
        ec2_data:  ec2/data.py collect_all()의 반환값
    """
    d1_date = cost_data['d1_date']
    #print("cost_data")
    #pprint(cost_data)

    #print("ec2_data")
    #pprint(ec2_data)
    # cost_data 에서 온 값은 이미 세후. ec2_data 에서 온 값만 ×TAX_MULTIPLIER.
    ec2_d1  = sum(v for k, v in cost_data['daily_d1'].items() if k in EC2_SERVICES)
    ec2_d2  = sum(v for k, v in cost_data['daily_d2'].items() if k in EC2_SERVICES)
    ec2_mtd = sum(
        sum(regions.values())
        for svc, regions in cost_data.get('by_region_mtd', {}).items()
        if svc in EC2_SERVICES
    )
    ec2_user_mtd      = _ec2_by_user(cost_data.get('by_creator_mtd', {}))
    ec2_type_cost     = _apply_tax_nested(ec2_data['type_cost'], TAX_MULTIPLIER)
    ec2_type_cost_mtd = _apply_tax_nested(ec2_data.get('type_cost_mtd', {}), TAX_MULTIPLIER)
    spot_d1           = ec2_data.get('spot_d1', 0.0) * TAX_MULTIPLIER
    spot_d2           = ec2_data.get('spot_d2', 0.0) * TAX_MULTIPLIER
    spot_mtd          = ec2_data.get('spot_mtd', 0.0) * TAX_MULTIPLIER
    # Spot 절감 요약과 스레드의 '비용 비교' 열도 같은 세후 기준으로 본다.
    # 실 비용과 Spot 시간당 단가에 같은 배수를 곱하므로 절감률(%)은 그대로다.
    instance_cost     = {
        iid: {**ic, 'cost': ic.get('cost', 0.0) * TAX_MULTIPLIER}
        for iid, ic in ec2_data.get('instance_cost', {}).items()
    }
    spot_prices       = _apply_tax_nested(ec2_data.get('spot_prices', {}), TAX_MULTIPLIER)

    # Spot 절감 AI 요약 (CUR 버전에서만 — instance_cost 존재 시)
    spot_ai_summary = ''
    if instance_cost and spot_prices:
        spot_ai_summary = _generate_spot_ai_summary(instance_cost, spot_prices, d1_date)

    # Main 2
    main2_ts = slack.post_blocks(
        _build_main2(
            d1_date,
            ec2_type_cost,
            ec2_type_cost_mtd,
            ec2_d1, ec2_d2, ec2_mtd,
            ec2_user_mtd,
            spot_d1, spot_d2, spot_mtd,
            spot_ai_summary,
        ),
        fallback_text=f"EC2 {d1_date} / {ACCOUNT_NAME} — 어제 {money(ec2_d1)}, 이번 달 {money(ec2_mtd)}",
    )

    # creator_map: EC2 태그(aws:createdBy) 기반
    creator_map = {
        inst['instance_id']: inst['iam_user']
        for instances in ec2_data['instances'].values()
        for inst in instances
        if inst.get('iam_user')
    }

    # Thread 1: 헤더 메시지
    total_instances = sum(len(v) for v in ec2_data['instances'].values())
    slack.post_blocks(
        [
            _section(
                f"*① 인스턴스 상세*  ·  리전 {len(ec2_data['instances'])}곳  ·  "
                f"인스턴스 {total_instances}대\n리전마다 메시지 하나씩 이어집니다."
            ),
        ],
        fallback_text="EC2 인스턴스 상세",
        thread_ts=main2_ts,
    )

    # Thread 1: 리전별 Markdown 테이블 발송
    now        = datetime.now(timezone.utc)
    dm_targets = []

    for region, instances in sorted(ec2_data['instances'].items()):
        region_blocks = [_section(f"📍 *{_region_label(region)}*  ·  {len(instances)}대")]
        region_blocks.extend(_format_region_instances_blocks(
            region, instances, creator_map, dm_targets, now,
            instance_cost, spot_prices,
        ))

        for batch in _split_by_aggregate(region_blocks):
            slack.post_blocks(
                batch,
                fallback_text=_region_label(region),
                thread_ts=main2_ts,
            )

    # Thread 2: 미사용 리소스
    stopped_instances = [
        {'region': region, **inst}
        for region, instances in ec2_data['instances'].items()
        for inst in instances
        if inst['state'] == 'stopped'
    ]
    slack.post_blocks(
        _build_thread2_unused(
            ec2_data['unused_ebs'],
            ec2_data['unused_snapshots'],
            stopped_instances,
            creator_map,
        ),
        fallback_text="미사용 리소스",
        thread_ts=main2_ts,
    )

    # Thread 3: IAM User별 EC2 비용
    slack.post_blocks(
        _build_thread3_ec2_by_user(
            cost_data.get('by_creator', {}),
            cost_data.get('by_creator_mtd', {}),
            d1_date=d1_date,
        ),
        fallback_text="사용자별 EC2 비용",
        thread_ts=main2_ts,
    )

    _send_dms(dm_targets)
