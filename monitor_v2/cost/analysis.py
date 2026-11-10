"""
monitor_v2/cost/analysis.py

Main 3(비용 분석)의 데이터 수집. Athena CUR 쿼리(Q9~Q17)를 돌려 raw 를 만들고,
insights.py 에 넘겨 사실 목록과 모델 해석을 받는다.

    Q9   fetch_service_diff                   서비스별 어제 vs 그제 변화 (스레드 표)
    Q10  fetch_usage_type_diff                사용 유형별 변화 (스레드 표 + 변동 원인)
    Q11  fetch_resource_diff                  리소스별 변화 (스레드 표 + 변동 항목의 주인)
    Q14  fetch_top_services_with_breakdown    어제 비용 Top N 서비스 + IAM × usage_type 분해
    Q15  fetch_month_new_costs                이번 달 들어 처음 발생한 큰 비용
    Q16  fetch_service_mtd_breakdown          서비스별 이번 달 누계
    Q17  fetch_mtd_top_users_with_breakdown   이번 달 누계 Top 사용자
    MTD  fetch_mtd_total_cur                  이번 달 누계

환경변수:
    NEW_COST_THRESHOLD       기본: 10        (이번 달 신규 판단 — 어제 ≥ $X)
    (모델 관련 BEDROCK_MODEL_ID / BEDROCK_REGION 은 insights.py 가 읽는다)
"""

import os
from collections import defaultdict
from datetime import date, timedelta

import boto3
import logging

from .data_cur import (
    _run_query, _partition,
    _ATHENA_DATABASE, _ATHENA_REGION,
    fetch_mtd_total_cur,
    fetch_daily_by_service_cur,
    _build_creator_case_sql,
)
from ..slack import alert

log = logging.getLogger(__name__)

_TOP_N               = 10
# Q11 은 표에는 10줄만 쓰지만, 변동 항목의 주인을 찾는 데도 쓰여서 넉넉히 가져온다.
_RESOURCE_ROWS_N     = 50
_NEW_COST_THRESHOLD  = float(os.environ.get('NEW_COST_THRESHOLD', '10'))
_NEW_COST_PRIOR_CUT  = 1.0   # 이번 달 1일~그제 누적 $1 미만이면 "사실상 안 쓴" 것으로 간주
_TOP_SERVICES_N      = 5     # ■ 현황 노출 서비스 수
_TOP_BREAKDOWN_N     = 5     # 한 서비스 내 IAM × usage_type drill-down 수

# 금액은 전부 세후(VAT 포함 추정)로 맞춘다 (utils/tax.py).
#   Q14~Q17 은 각 fetch 함수가 ×_TAX_MULTIPLIER 를 하고, 총액(d1/d2/mtd)과 변화 표
#   (Q9~Q11)는 collect_all 이 raw 를 받은 직후 한 번 곱한다. 그래서 비중% 의 분자와
#   분모가 같은 기준이고, Main 1 · Main 2 와도 같은 숫자가 나온다.
from ..utils.tax import TAX_MULTIPLIER as _TAX_MULTIPLIER, rows_with_tax, with_tax  # noqa: E402


# ---------------------------------------------------------------------------
# 공유 헬퍼
# ---------------------------------------------------------------------------

def _parse_iam_user(raw: str) -> str:
    # SQL creator CASE 가 이미 파싱해 넘기므로 대부분 그대로 반환.
    # 레거시 raw 포맷("IAMUser:AIDA...:user", "AssumedRole:...:role")만 추가 파싱.
    if not raw:
        return ''
    if raw.startswith('IAMUser:') or raw.startswith('AssumedRole:'):
        parts = raw.split(':')
        return parts[2] if len(parts) >= 3 else raw
    return raw


# ---------------------------------------------------------------------------
# Athena 쿼리 (Q9, Q10, Q11)
# ---------------------------------------------------------------------------

def fetch_service_diff(athena, d1_date: date, d2_date: date) -> list:
    """
    Q9: 서비스별 d1 vs d2 비용 차이.
    변동 절대값이 큰 순으로 TOP_N 반환.

    Returns:
        [{'service': str, 'cost_d1': float, 'cost_d2': float, 'diff': float}, ...]
    """
    year_d1, month_d1 = _partition(d1_date)
    year_d2, month_d2 = _partition(d2_date)
    months = f"'{month_d1}'" if month_d1 == month_d2 else f"'{month_d1}', '{month_d2}'"

    sql = f"""
        SELECT
            product_product_name AS service,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS cost_d1,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS cost_d2,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
          - SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS diff
        FROM {_ATHENA_DATABASE}.cur_logs
        WHERE year  = '{year_d1}'
          AND month IN ({months})
          AND DATE(line_item_usage_start_date) IN (DATE('{d1_date}'), DATE('{d2_date}'))
          AND line_item_line_item_type NOT IN ('Credit', 'Refund', 'Tax')
        GROUP BY product_product_name
        HAVING ABS(
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
          - SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
        ) > 0.01
        ORDER BY ABS(diff) DESC
        LIMIT {_TOP_N}
    """
    rows = _run_query(athena, sql)
    return [
        {
            'service': r['service'],
            'cost_d1': float(r.get('cost_d1') or 0),
            'cost_d2': float(r.get('cost_d2') or 0),
            'diff':    float(r.get('diff') or 0),
        }
        for r in rows if r.get('service')
    ]


def fetch_usage_type_diff(athena, d1_date: date, d2_date: date) -> list:
    """
    Q10: 리소스 타입별 d1 vs d2 비용 차이.
    예: BoxUsage:t3.medium, USW2-EBS:VolumeUsage.gp3

    Returns:
        [{'service': str, 'usage_type': str, 'cost_d1': float, 'cost_d2': float, 'diff': float}, ...]
    """
    year_d1, month_d1 = _partition(d1_date)
    year_d2, month_d2 = _partition(d2_date)
    months = f"'{month_d1}'" if month_d1 == month_d2 else f"'{month_d1}', '{month_d2}'"

    sql = f"""
        SELECT
            product_product_name AS service,
            line_item_usage_type AS usage_type,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS cost_d1,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS cost_d2,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
          - SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS diff
        FROM {_ATHENA_DATABASE}.cur_logs
        WHERE year  = '{year_d1}'
          AND month IN ({months})
          AND DATE(line_item_usage_start_date) IN (DATE('{d1_date}'), DATE('{d2_date}'))
          AND line_item_line_item_type NOT IN ('Credit', 'Refund', 'Tax')
        GROUP BY product_product_name, line_item_usage_type
        HAVING ABS(
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
          - SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
        ) > 0.01
        ORDER BY ABS(diff) DESC
        LIMIT {_TOP_N}
    """
    rows = _run_query(athena, sql)
    return [
        {
            'service':    r['service'],
            'usage_type': r.get('usage_type', ''),
            'cost_d1':    float(r.get('cost_d1') or 0),
            'cost_d2':    float(r.get('cost_d2') or 0),
            'diff':       float(r.get('diff') or 0),
        }
        for r in rows if r.get('service')
    ]


def fetch_resource_diff(athena, d1_date: date, d2_date: date) -> list:
    """
    Q11: 리소스 ID별 d1 vs d2 비용 차이 + aws:createdBy 태그(IAM User) 포함.
    예: i-005217980755bcf43 → mhsong이 만든 EC2 인스턴스

    Returns:
        [{'service': str, 'usage_type': str, 'resource_id': str,
          'iam_user': str, 'cost_d1': float, 'cost_d2': float, 'diff': float}, ...]
    """
    year_d1, month_d1 = _partition(d1_date)
    year_d2, month_d2 = _partition(d2_date)
    months = f"'{month_d1}'" if month_d1 == month_d2 else f"'{month_d1}', '{month_d2}'"
    creator_case_sql = _build_creator_case_sql(athena)

    sql = f"""
        SELECT
            product_product_name AS service,
            line_item_usage_type AS usage_type,
            line_item_resource_id AS resource_id,
            {creator_case_sql} AS iam_user,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS cost_d1,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS cost_d2,
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
          - SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END) AS diff
        FROM {_ATHENA_DATABASE}.cur_logs
        WHERE year  = '{year_d1}'
          AND month IN ({months})
          AND DATE(line_item_usage_start_date) IN (DATE('{d1_date}'), DATE('{d2_date}'))
          AND line_item_line_item_type NOT IN ('Credit', 'Refund', 'Tax')
          AND line_item_resource_id IS NOT NULL
          AND line_item_resource_id != ''
        GROUP BY 1, 2, 3, 4
        HAVING ABS(
            SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d1_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
          - SUM(CASE WHEN DATE(line_item_usage_start_date) = DATE('{d2_date}')
                     THEN line_item_unblended_cost ELSE 0 END)
        ) > 0.01
        ORDER BY ABS(diff) DESC
        LIMIT {_RESOURCE_ROWS_N}
    """

    rows = _run_query(athena, sql)
    return [
        {
            'service':     r['service'],
            'usage_type':  r.get('usage_type', ''),
            'resource_id': r.get('resource_id', ''),
            'iam_user':    _parse_iam_user(r.get('iam_user', '')),
            'cost_d1':     float(r.get('cost_d1') or 0),
            'cost_d2':     float(r.get('cost_d2') or 0),
            'diff':        float(r.get('diff') or 0),
        }
        for r in rows if r.get('service')
    ]


# ---------------------------------------------------------------------------
# Q14: 어제 절대 비용 Top N + 분해 / Q15: 이번 달 신규 발생
# ---------------------------------------------------------------------------

def fetch_top_services_with_breakdown(
    athena, d1_date: date, top_n: int = 5, breakdown_top: int = 5,
) -> list:
    """
    Q14: 어제(d1) 절대 비용 기준 Top N 서비스 + 각 서비스 내부 (IAM User × usage_type) 분해.

    "변화량은 적지만 지속적으로 비용이 큰 서비스"의 사용자/타입 분포를 LLM이 인지할 수 있도록
    Q9~Q11(변화량 축)과 별개로 절대값 축에서 데이터를 한 번 더 뽑는다.

    Returns:
        [
            {
                'service':    str,
                'cost_d1':    float,
                'rank':       int,
                'breakdowns': [
                    {
                        'iam_user':    str,
                        'usage_type':  str,
                        'usage_human': str,
                        'cost_d1':     float,
                        'count':       int,    # distinct resource_id 개수
                        'usage_hours': float,  # 사용 시간 (BoxUsage/SpotUsage 등 시간 단위 항목만 의미)
                    },
                    ...
                ]
            },
            ...
        ]
    """
    year_d1, month_d1 = _partition(d1_date)
    creator_case_sql = _build_creator_case_sql(athena)

    sql = f"""
        WITH base AS (
            SELECT
                product_product_name                        AS service,
                line_item_usage_type                        AS usage_type,
                {creator_case_sql}                          AS iam_user,
                line_item_resource_id                       AS resource_id,
                line_item_unblended_cost                    AS cost,
                line_item_usage_amount                      AS usage_amount
            FROM {_ATHENA_DATABASE}.cur_logs
            WHERE year  = '{year_d1}'
              AND month = '{month_d1}'
              AND DATE(line_item_usage_start_date) = DATE('{d1_date}')
              AND line_item_line_item_type NOT IN ('Credit', 'Refund', 'Tax')
        ),
        svc_total AS (
            SELECT service, SUM(cost) AS total
            FROM base
            GROUP BY service
            HAVING SUM(cost) > 0.01
            ORDER BY total DESC
            LIMIT {top_n}
        )
        SELECT
            b.service       AS service,
            b.usage_type    AS usage_type,
            b.iam_user      AS iam_user,
            COUNT(DISTINCT b.resource_id) AS resource_count,
            SUM(b.cost)     AS cost_d1,
            SUM(b.usage_amount) AS usage_amount_total,
            t.total         AS service_total
        FROM base b
        JOIN svc_total t ON b.service = t.service
        GROUP BY b.service, b.usage_type, b.iam_user, t.total
        HAVING SUM(b.cost) > 0.01
        ORDER BY t.total DESC, cost_d1 DESC
    """
    rows = _run_query(athena, sql)

    svc_total_map = {}
    raw_acc = defaultdict(list)
    for r in rows:
        svc = r.get('service')
        if not svc:
            continue
        # 금액(service_total / cost_d1)만 Tax 포함(×1.10). usage_amount(시간)은 과세 대상 아님.
        svc_total_map[svc] = float(r.get('service_total') or 0) * _TAX_MULTIPLIER
        raw_acc[svc].append({
            'usage_type':   r.get('usage_type', '') or '',
            'iam_user':     _parse_iam_user(r.get('iam_user', '')),
            'cost_d1':      float(r.get('cost_d1') or 0) * _TAX_MULTIPLIER,
            'count':        int(r.get('resource_count') or 0),
            'usage_amount': float(r.get('usage_amount_total') or 0),
        })

    result = []
    for svc, items in raw_acc.items():
        agg = defaultdict(lambda: {'cost_d1': 0.0, 'count': 0, 'usage_amount': 0.0})
        for item in items:
            usage_human = _humanize_usage_type(item['usage_type'])
            key = (item['iam_user'], usage_human, item['usage_type'])
            agg[key]['cost_d1']      += item['cost_d1']
            agg[key]['count']        += item['count']
            agg[key]['usage_amount'] += item['usage_amount']

        merged = []
        for (iu, uh, ut), v in agg.items():
            merged.append({
                'iam_user':    iu,
                'usage_human': uh,
                'usage_type':  ut,
                'cost_d1':     v['cost_d1'],
                'count':       v['count'],
                # 시간 단위가 의미 있는 항목(BoxUsage/SpotUsage/NatGateway-Hours 등)만 노출
                'usage_hours': v['usage_amount'] if _is_hourly(ut) else 0.0,
            })
        merged.sort(key=lambda x: x['cost_d1'], reverse=True)
        result.append({
            'service':    svc,
            'cost_d1':    svc_total_map[svc],
            'breakdowns': merged[:breakdown_top],
        })

    result.sort(key=lambda x: x['cost_d1'], reverse=True)
    for idx, item in enumerate(result, 1):
        item['rank'] = idx
    return result


def fetch_month_new_costs(athena, d1_date: date) -> list:
    """
    Q15: 이번 달 들어 처음 발생한 큰 비용 항목.

    판단 단위: (service, IAM User, usage_type)
    조건:
        - 이번 달 1일 ~ 그제 누적 < _NEW_COST_PRIOR_CUT (기본: $1)
        - 어제 비용 ≥ _NEW_COST_THRESHOLD (기본: $10, 환경변수)
    정렬: 어제 비용 내림차순

    Returns:
        [
            {
                'service':     str,
                'iam_user':    str,
                'usage_type':  str,
                'usage_human': str,
                'cost_d1':     float,
                'prior_cost':  float,   # 이번 달 1일~그제 누적
                'count':       int,     # distinct resource_id 개수
            },
            ...
        ]
    """
    mtd_start = d1_date.replace(day=1)
    d2_date   = d1_date - timedelta(days=1)
    year_d1, month_d1 = _partition(d1_date)

    # mtd_start 부터 d1까지의 파티션 month 집합 (이번 달이므로 단일 month)
    months = f"'{month_d1}'"

    # 그제(d2)가 전월에 속하면 (= 이번 달 1일이 d1) Q15 의미 없음
    if mtd_start > d2_date:
        return []

    creator_case_sql = _build_creator_case_sql(athena)

    sql = f"""
        WITH month_to_yesterday AS (
            SELECT
                product_product_name                        AS service,
                line_item_usage_type                        AS usage_type,
                {creator_case_sql}                          AS iam_user,
                line_item_resource_id                       AS resource_id,
                DATE(line_item_usage_start_date)            AS dt,
                line_item_unblended_cost                    AS cost
            FROM {_ATHENA_DATABASE}.cur_logs
            WHERE year  = '{year_d1}'
              AND month IN ({months})
              AND DATE(line_item_usage_start_date) BETWEEN DATE('{mtd_start}') AND DATE('{d1_date}')
              AND line_item_line_item_type NOT IN ('Credit', 'Refund', 'Tax')
        )
        SELECT
            service,
            usage_type,
            iam_user,
            COUNT(DISTINCT resource_id)                                    AS resource_count,
            SUM(CASE WHEN dt = DATE('{d1_date}') THEN cost ELSE 0 END)     AS cost_d1,
            SUM(CASE WHEN dt <  DATE('{d1_date}') THEN cost ELSE 0 END)    AS prior_cost
        FROM month_to_yesterday
        GROUP BY service, usage_type, iam_user
        HAVING SUM(CASE WHEN dt <  DATE('{d1_date}') THEN cost ELSE 0 END) < {_NEW_COST_PRIOR_CUT}
           AND SUM(CASE WHEN dt = DATE('{d1_date}') THEN cost ELSE 0 END) >= {_NEW_COST_THRESHOLD}
        ORDER BY cost_d1 DESC
        LIMIT {_TOP_N}
    """
    rows = _run_query(athena, sql)
    result = []
    for r in rows:
        if not r.get('service'):
            continue
        result.append({
            'service':     r['service'],
            'usage_type':  r.get('usage_type', '') or '',
            'iam_user':    _parse_iam_user(r.get('iam_user', '')),
            'usage_human': _humanize_usage_type(r.get('usage_type', '') or ''),
            # 표시 금액은 Tax 포함(×1.10). SQL HAVING 임계값($10/$1)은 세전 기준 그대로 유지.
            'cost_d1':     float(r.get('cost_d1') or 0) * _TAX_MULTIPLIER,
            'prior_cost':  float(r.get('prior_cost') or 0) * _TAX_MULTIPLIER,
            'count':       int(r.get('resource_count') or 0),
        })
    return result


def fetch_service_mtd_breakdown(athena, d1_date: date) -> dict:
    """
    Q16: 이번 달 1일 ~ d1 까지 서비스별 누계 비용.
    "지속적으로 큰 서비스" 판단을 위한 MTD 페이스 데이터.

    Returns:
        {service_name: mtd_total_float, ...}
    """
    mtd_start = d1_date.replace(day=1)
    if mtd_start > d1_date:
        return {}

    year_d1, month_d1 = _partition(d1_date)

    sql = f"""
        SELECT
            product_product_name           AS service,
            SUM(line_item_unblended_cost)  AS mtd_total
        FROM {_ATHENA_DATABASE}.cur_logs
        WHERE year  = '{year_d1}'
          AND month = '{month_d1}'
          AND DATE(line_item_usage_start_date) BETWEEN DATE('{mtd_start}') AND DATE('{d1_date}')
          AND line_item_line_item_type NOT IN ('Credit', 'Refund', 'Tax')
        GROUP BY product_product_name
        HAVING SUM(line_item_unblended_cost) > 0.01
    """
    rows = _run_query(athena, sql)
    # 서비스별 MTD 금액에 Tax 포함(×1.10) — 분모 mtd_total(세후)과 비중% 정합.
    return {
        r['service']: float(r.get('mtd_total') or 0) * _TAX_MULTIPLIER
        for r in rows if r.get('service')
    }


# ---------------------------------------------------------------------------
# Q17: 이번 달 누계 Top 사용자 + 서비스/타입 분해
# ---------------------------------------------------------------------------

def fetch_mtd_top_users_with_breakdown(
    athena, d1_date: date, top_n: int = 5, breakdown_top: int = 5,
) -> list:
    """
    Q17: 이번 달 1일 ~ d1 까지 누계 비용 Top N 사용자 + 각 사용자가 쓴 서비스/usage_type 분해.

    Q14 (어제 절대값 + IAM 분해) 의 누계 버전, 단 축이 user-first.
    "이번 달 누구한테 비용이 가장 많이 쌓였는가" 를 LLM 이 인식하도록 함.

    creator 분류는 _build_creator_case_sql fallback 체인 사용 (Q3/Q5/Q11/Q14/Q15 와 동일).

    Returns:
        [
            {
                'iam_user':   str,    # creator 라벨 (예: 'swjeong', '[Project] criu', '[EKS] ...')
                'mtd_total':  float,  # 이 사용자의 MTD 누계
                'rank':       int,
                'breakdowns': [
                    {
                        'service':     str,
                        'usage_type':  str,
                        'usage_human': str,   # humanized
                        'cost':        float,
                        'count':       int,   # distinct resource_id 개수
                    },
                    ...
                ]
            },
            ...
        ]
    """
    mtd_start = d1_date.replace(day=1)
    if mtd_start > d1_date:
        return []

    year_d1, month_d1 = _partition(d1_date)
    creator_case_sql = _build_creator_case_sql(athena)

    sql = f"""
        WITH base AS (
            SELECT
                product_product_name                        AS service,
                line_item_usage_type                        AS usage_type,
                {creator_case_sql}                          AS iam_user,
                line_item_resource_id                       AS resource_id,
                line_item_unblended_cost                    AS cost
            FROM {_ATHENA_DATABASE}.cur_logs
            WHERE year  = '{year_d1}'
              AND month = '{month_d1}'
              AND DATE(line_item_usage_start_date) BETWEEN DATE('{mtd_start}') AND DATE('{d1_date}')
              AND line_item_line_item_type NOT IN ('Credit', 'Refund', 'Tax')
        ),
        user_total AS (
            SELECT iam_user, SUM(cost) AS total
            FROM base
            WHERE iam_user IS NOT NULL AND iam_user != ''
            GROUP BY iam_user
            HAVING SUM(cost) > 0.1
            ORDER BY total DESC
            LIMIT {top_n}
        )
        SELECT
            b.iam_user                       AS iam_user,
            b.service                        AS service,
            b.usage_type                     AS usage_type,
            COUNT(DISTINCT b.resource_id)    AS resource_count,
            SUM(b.cost)                      AS cost,
            ut.total                         AS user_total
        FROM base b
        JOIN user_total ut ON b.iam_user = ut.iam_user
        GROUP BY 1, 2, 3, ut.total
        HAVING SUM(b.cost) > 0.1
        ORDER BY ut.total DESC, cost DESC
    """

    rows = _run_query(athena, sql)

    user_total_map = {}
    raw_acc = defaultdict(list)
    for r in rows:
        user = r.get('iam_user')
        if not user:
            continue
        # 사용자 누계(user_total)·서비스 분해(cost) 모두 Tax 포함(×1.10).
        # → Main 1 의 [ Top 5 IAM User (EC2 MTD) ] 표(data_cur.py ×1.10)와 값 일치.
        user_total_map[user] = float(r.get('user_total') or 0) * _TAX_MULTIPLIER
        raw_acc[user].append({
            'service':    r.get('service', '') or '',
            'usage_type': r.get('usage_type', '') or '',
            'count':      int(r.get('resource_count') or 0),
            'cost':       float(r.get('cost') or 0) * _TAX_MULTIPLIER,
        })

    result = []
    for user, items in raw_acc.items():
        # (service, usage_human) 단위로 묶음 — humanize 후 같은 라벨로 합산
        agg = defaultdict(lambda: {'cost': 0.0, 'count': 0, 'usage_type': ''})
        for item in items:
            usage_human = _humanize_usage_type(item['usage_type'])
            key = (item['service'], usage_human)
            agg[key]['cost']       += item['cost']
            agg[key]['count']      += item['count']
            agg[key]['usage_type']  = item['usage_type']  # 대표 1건

        merged = []
        for (svc, uh), v in agg.items():
            merged.append({
                'service':     svc,
                'usage_type':  v['usage_type'],
                'usage_human': uh,
                'cost':        v['cost'],
                'count':       v['count'],
            })
        merged.sort(key=lambda x: x['cost'], reverse=True)

        result.append({
            'iam_user':   user,
            'mtd_total':  user_total_map[user],
            'breakdowns': merged[:breakdown_top],
        })

    result.sort(key=lambda x: x['mtd_total'], reverse=True)
    for idx, item in enumerate(result, 1):
        item['rank'] = idx
    return result


# ---------------------------------------------------------------------------
# usage_type 해석 (insights.py · analysis_ce.py 가 같이 쓴다)
# ---------------------------------------------------------------------------

_REGION_CODES = {
    'APN1': 'ap-northeast-1',
    'APN2': 'ap-northeast-2',
    'APN3': 'ap-northeast-3',
    'APS1': 'ap-southeast-1',
    'APS2': 'ap-southeast-2',
    'USE1': 'us-east-1',
    'USE2': 'us-east-2',
    'USW1': 'us-west-1',
    'USW2': 'us-west-2',
    'EUW1': 'eu-west-1',
    'EUC1': 'eu-central-1',
    'SAE1': 'sa-east-1',
}


def _humanize_usage_type(raw: str) -> str:
    """
    AWS CUR line_item_usage_type 코드를 한국어 자연어로 변환.
    LLM이 raw 코드를 해석하지 않아도 되도록 Python에서 미리 처리.

    예)
      USW2-SpotUsage:c8gd.48xlarge  → us-west-2 c8gd.48xlarge Spot 인스턴스
      APN2-USW2-AWS-Out-Bytes        → us-west-2에서 ap-northeast-2로 나가는 데이터 전송
      USE1-Bedrock-ModelUnit         → us-east-1 Bedrock 모델 호출
    """
    if not raw:
        return ''

    parts = raw.split('-')
    regions, remaining = [], []
    for p in parts:
        if p in _REGION_CODES and len(regions) < 2:
            regions.append(p)
        else:
            remaining.append(p)
    rest = '-'.join(remaining)
    region_prefix = _REGION_CODES.get(regions[0], '') if regions else ''

    # 리전간 데이터 전송 (리전 2개 + Out/In/Bytes)
    if len(regions) == 2 and ('Bytes' in rest or 'Out' in rest or 'In' in rest):
        src = _REGION_CODES.get(regions[0], regions[0])
        dst = _REGION_CODES.get(regions[1], regions[1])
        return f"{src}에서 {dst}로 나가는 데이터 전송"

    if 'SpotUsage:' in rest:
        itype = rest.split('SpotUsage:')[-1]
        return f"{region_prefix + ' ' if region_prefix else ''}{itype} Spot 인스턴스"

    if 'BoxUsage:' in rest:
        itype = rest.split('BoxUsage:')[-1]
        return f"{region_prefix + ' ' if region_prefix else ''}{itype} 온디맨드 인스턴스"

    if 'VolumeUsage' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}EBS 볼륨"

    if 'LoadBalancerUsage' in rest or 'LCUUsage' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}로드 밸런서"

    if 'VpcEndpoint' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}VPC 엔드포인트 사용 시간"

    if 'PublicIPv4:InUseAddress' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}사용 중 Public IPv4 주소"

    if 'PublicIPv4:IdleAddress' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}유휴 Public IPv4 주소"

    if 'NatGateway-Hours' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}NAT Gateway 사용 시간"

    if 'NatGateway-Bytes' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}NAT Gateway 데이터 처리"

    if 'SnapshotUsage' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}EBS 스냅샷"

    if 'TimedStorage' in rest or 'StorageObjectCount' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}S3 스토리지"

    if 'Requests-Tier1' in rest or 'Requests-Tier2' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}S3 요청"

    if 'Bedrock' in rest and 'ModelUnit' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}Bedrock 모델 호출"

    if 'AmazonEKS-Hours' in rest or 'EKS-Hours' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}EKS 클러스터 운영 시간"

    if 'EKS-Pod' in rest or 'AmazonEKS-vCPU' in rest or 'AmazonEKS-Memory' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}EKS 컴퓨팅 사용"

    if 'ECS' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}ECS 사용"

    if 'Lambda' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}Lambda 함수 실행"

    if 'CloudWatch' in rest or 'Metrics' in rest or 'Logs' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}CloudWatch 모니터링"

    if 'CostExplorer' in rest or 'Cost-Explorer' in rest:
        return 'Cost Explorer API 조회'

    if 'Route53' in rest or 'DNS-Queries' in rest:
        return 'Route 53 DNS 쿼리'

    if 'Bytes' in rest or 'DataTransfer' in rest:
        return f"{region_prefix + ' ' if region_prefix else ''}데이터 전송"

    return raw  # 해석 불가 시 원본 반환


# usage_type 이 인스턴스/볼륨/스냅샷처럼 "개수" 단위로 셀 수 있는지 판별
_COUNTABLE_USAGE_PATTERNS = (
    'BoxUsage:', 'SpotUsage:', 'DedicatedUsage:', 'VolumeUsage',
    'SnapshotUsage', 'PublicIPv4', 'NatGateway-Hours',
)


def _is_countable(usage_type: str) -> bool:
    if not usage_type:
        return False
    return any(p in usage_type for p in _COUNTABLE_USAGE_PATTERNS)


# IAM User 매핑이 본질적으로 불가능한(공통 인프라/요청 기반) 항목
# → "(생성자 미상)" 라벨을 붙이지 않고 IAM 라인 자체를 생략
_IAM_AGNOSTIC_PATTERNS = (
    'DataTransfer', 'Bytes', 'Requests-Tier', 'CloudWatch', 'Metrics', 'Logs',
    'CostExplorer', 'Cost-Explorer', 'DNS-Queries', 'Route53',
)


def _is_iam_agnostic(usage_type: str) -> bool:
    if not usage_type:
        return False
    return any(p in usage_type for p in _IAM_AGNOSTIC_PATTERNS)


# usage_amount 가 "시간(hours)" 단위로 의미 있는 항목만 식별
# (인스턴스 운영 시간, NAT Gateway 운영 시간 등)
# VolumeUsage(GB-Month), DataTransfer(GB) 등은 시간 단위 아니므로 제외
_HOURLY_USAGE_PATTERNS = (
    'BoxUsage:', 'SpotUsage:', 'DedicatedUsage:', 'HostBoxUsage:',
    'NatGateway-Hours', 'LoadBalancerUsage', 'LCUUsage',
    'AmazonEKS-Hours',
)


def _is_hourly(usage_type: str) -> bool:
    if not usage_type:
        return False
    return any(p in usage_type for p in _HOURLY_USAGE_PATTERNS)


from ..utils.blocks import short_service as _short_service  # noqa: E402  (리포트 표와 같은 짧은 이름을 쓴다)


# ---------------------------------------------------------------------------
# 이번 달 사용자 Top N — 구조 데이터를 그대로 옮기는 목록이라 Python 이 직접 그린다
# ---------------------------------------------------------------------------

_TOP_USER_BREAKDOWNS = 3   # 사용자 한 명당 보여 줄 항목 수. 넘치면 "외 N건".


def format_top_users_section_for_slack(top_users_mtd: list, mtd_total: float) -> str:
    """
    Q17 결과 → Slack 출력 문자열 (결정론).

    출력 형식:
        *👤 이번 달 사용자 Top {N}*
        *1. <user>*  —  *$<금액>*  (누계의 X.X%)
              ◦ <서비스> <usage>  $<금액> (본인 비용의 X%)   ← 상위 3개, 나머지는 "외 N건"

    Args:
        top_users_mtd: fetch_mtd_top_users_with_breakdown 반환값
        mtd_total:     이번 달 누계 총비용

    Returns:
        섹션 문자열 (Slack mrkdwn). 데이터 없으면 빈 문자열.
    """
    if not top_users_mtd or mtd_total <= 0:
        return ''

    n = len(top_users_mtd)
    lines = [f"*👤 이번 달 사용자 Top {n}*"]
    for rank, u in enumerate(top_users_mtd, 1):
        user      = u['iam_user']
        user_cost = u['mtd_total']
        share     = (user_cost / mtd_total * 100) if mtd_total > 0 else 0

        lines.append(f"*{rank}. {user}*  —  *${user_cost:,.2f}*  (누계의 {share:.1f}%)")

        shown = [d for d in u.get('breakdowns', []) if d.get('cost', 0) >= 1.0]
        for d in shown[:_TOP_USER_BREAKDOWNS]:
            short_svc   = _short_service(d['service'])
            usage_human = d.get('usage_human') or d.get('usage_type', '')
            sub_share   = (d['cost'] / user_cost * 100) if user_cost > 0 else 0
            count_str   = (
                f" ×{d['count']}개"
                if d.get('count', 0) > 1 and _is_countable(d.get('usage_type', ''))
                else ''
            )
            # CE fallback 은 usage_type 축이 없어 usage_human 이 빈 문자열이다.
            label = f"{short_svc} {usage_human}".rstrip()
            lines.append(f"      ◦ {label}{count_str}  ${d['cost']:,.2f} ({sub_share:.0f}%)")
        if len(shown) > _TOP_USER_BREAKDOWNS:
            lines.append(f"      ◦ 외 {len(shown) - _TOP_USER_BREAKDOWNS}건")
    return '\n'.join(lines)


# ---------------------------------------------------------------------------
# 일괄 수집 진입점
# ---------------------------------------------------------------------------

def collect_all(d1_date: date) -> dict:
    """
    Athena 쿼리 → 사실 목록 → 모델 해석까지 한 번에 수집.

    사실 목록(insights.build_facts)의 재료:
        Q10  fetch_usage_type_diff                — 그제 대비 변동 원인
        Q11  fetch_resource_diff                  — 변동 항목의 주인
        Q14  fetch_top_services_with_breakdown    — 어제 비용 구성 + IAM 분해
        Q15  fetch_month_new_costs                — 이번 달 신규 발생
        Q16  fetch_service_mtd_breakdown          — 서비스별 MTD pace
        Q17  fetch_mtd_top_users_with_breakdown   — 이번 달 누계 Top 사용자
        MTD  fetch_mtd_total_cur                  — 이번 달 누계

    Q9 · Q10 · Q11 은 스레드의 변화 표로도 그대로 나간다.

    Returns:
        {
            'd1_date':           date,
            'd2_date':           date,
            'd1_total':          float,
            'd2_total':          float,
            'service_rows':      list,   # Q9
            'usage_type_rows':   list,   # Q10
            'resource_rows':     list,   # Q11
            'top_services':      list,   # Q14
            'new_costs':         list,   # Q15
            'service_mtd':       dict,   # Q16
            'top_users_mtd':     list,   # Q17
            'mtd_total':         float,
            'mtd_days_elapsed':  int,
            'facts':             dict,   # insights.build_facts — 화면과 모델이 같이 쓰는 사실
            'narrative':         dict,   # {'headline', 'points', 'by_model'}
            'llm_error':         Exception | None,  # Bedrock 호출 실패 시 잡힌 예외
            'data_source':       'CUR' | 'CE',
            'fallback_reason':   str | None,        # CE 로 대체한 이유 (CUR 이면 None)
        }
    """
    d2_date = d1_date - timedelta(days=1)
    athena  = boto3.client('athena', region_name=_ATHENA_REGION)
    ce      = boto3.client('ce', region_name='us-east-1')

    # CUR 에 d1 이 없거나 CUR 조회가 실패하면 Cost Explorer 로 대체한다 (Main 1 과 같은 규칙).
    # 월초에는 새 달의 CUR 파일이 하루 넘게 늦게 와서, 대체하지 않으면 "어제 $0.00" 이 나간다.
    cur_error, fallback_reason = None, None
    try:
        raw = _collect_raw_cur(athena, d1_date, d2_date)
        if raw is None:
            fallback_reason = f"CUR 에 {d1_date} 데이터가 아직 없음"
    except Exception as e:
        log.warning("CUR 조회 실패 → Cost Explorer fallback: %s", e)
        alert.notify('Athena CUR 조회', e,
                     handling='Cost Explorer 데이터로 대체하여 리포트를 작성했습니다.',
                     meta={'date': str(d1_date)})
        cur_error, fallback_reason = e, f"CUR 조회 실패 ({type(e).__name__})"

    if fallback_reason:
        from .analysis_ce import collect_raw_ce
        log.warning("Main 3 Cost Explorer fallback (d1=%s): %s", d1_date, fallback_reason)
        try:
            raw = collect_raw_ce(ce, d1_date, _TOP_SERVICES_N, _TOP_BREAKDOWN_N)
        except Exception as e:
            raise e from cur_error

    # 총액과 변화 표를 세후로 맞춘다 (나머지 키는 수집 단계에서 이미 세후).
    raw = {
        **raw,
        'd1_total':        with_tax(raw['d1_total']),
        'd2_total':        with_tax(raw['d2_total']),
        'mtd_total':       with_tax(raw['mtd_total']),
        'service_rows':    rows_with_tax(raw['service_rows']),
        'usage_type_rows': rows_with_tax(raw['usage_type_rows']),
        'resource_rows':   rows_with_tax(raw['resource_rows']),
    }

    service_rows    = raw['service_rows']
    usage_type_rows = raw['usage_type_rows']
    resource_rows   = raw['resource_rows']
    top_services    = raw['top_services']
    new_costs       = raw['new_costs']
    service_mtd     = raw['service_mtd']
    top_users_mtd   = raw['top_users_mtd']
    d1_total        = raw['d1_total']
    d2_total        = raw['d2_total']
    mtd_total       = raw['mtd_total']
    mtd_days_elapsed = d1_date.day

    # 사실은 Python 이 뽑고(insights.build_facts), 모델은 한 줄 결론과 해석만 쓴다.
    # 모델 호출이 실패해도 사실 목록과 Python 이 만든 결론으로 리포트는 나가고,
    # 잡은 예외는 llm_error 로 보관해 호출자(send_main3_report)가 발송 뒤 알림을 올린다.
    from . import insights
    facts = insights.build_facts(raw, d1_date)
    llm_error = None
    try:
        narrative = insights.narrate(facts)
    except Exception as e:
        log.error("Bedrock 호출 실패: %s", e)
        narrative = {'headline': insights.fallback_headline(facts), 'points': [], 'by_model': False}
        llm_error = e

    top_users_section = format_top_users_section_for_slack(top_users_mtd, mtd_total)

    return {
        'd1_date':           d1_date,
        'd2_date':           d2_date,
        'd1_total':          d1_total,
        'd2_total':          d2_total,
        'service_rows':      service_rows,
        'usage_type_rows':   usage_type_rows,
        'resource_rows':     resource_rows,
        'top_services':      top_services,
        'new_costs':         new_costs,
        'service_mtd':       service_mtd,
        'top_users_mtd':     top_users_mtd,
        'mtd_total':         mtd_total,
        'mtd_days_elapsed':  mtd_days_elapsed,
        'facts':             facts,
        'narrative':         narrative,
        'top_users_section': top_users_section,
        'llm_error':         llm_error,
        'data_source':       'CE' if fallback_reason else 'CUR',
        'fallback_reason':   fallback_reason,
    }


def _collect_raw_cur(athena, d1_date: date, d2_date: date) -> dict | None:
    """
    collect_all 의 CUR 수집 단계 (Q9~Q17 + 총액).
    d1 의 CUR 행이 하나도 없으면 나머지 쿼리를 돌리지 않고 None 을 반환한다.
    """
    # 어제/그제 총비용은 변화 Top N(Q9, service_rows)이 아니라 그날 비용이 발생한
    # 모든 서비스를 합산해야 한다. service_rows 는 HAVING ABS(diff)>0.01 + LIMIT 으로
    # "변화가 큰 서비스"만 추리므로, 변화가 거의 없는(매일 일정한) 서비스의 비용이
    # 누락돼 실제 총비용보다 작게 잡힌다. → Main 1 (fetch_daily_by_service_cur)과 동일하게
    # 전체 합산해 "어제 총비용" 값을 일치시킨다.
    d1_by_service = fetch_daily_by_service_cur(athena, d1_date)
    if not d1_by_service:
        return None

    return {
        'd1_total':        sum(d1_by_service.values()),
        'd2_total':        sum(fetch_daily_by_service_cur(athena, d2_date).values()),
        'service_rows':    fetch_service_diff(athena, d1_date, d2_date),
        'usage_type_rows': fetch_usage_type_diff(athena, d1_date, d2_date),
        'resource_rows':   fetch_resource_diff(athena, d1_date, d2_date),
        'top_services':    fetch_top_services_with_breakdown(
            athena, d1_date,
            top_n=_TOP_SERVICES_N, breakdown_top=_TOP_BREAKDOWN_N,
        ),
        'new_costs':       fetch_month_new_costs(athena, d1_date),
        'service_mtd':     fetch_service_mtd_breakdown(athena, d1_date),        # Q16
        'top_users_mtd':   fetch_mtd_top_users_with_breakdown(                  # Q17
            athena, d1_date,
            top_n=_TOP_SERVICES_N, breakdown_top=_TOP_BREAKDOWN_N,
        ),
        'mtd_total':       fetch_mtd_total_cur(athena, d1_date),
    }