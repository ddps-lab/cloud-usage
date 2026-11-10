"""
monitor_v2/cost/report.py

Main 1 메시지 + 스레드 3개를 Block Kit으로 순차 발송한다.

발송 순서:
    1. Main 1   — 핵심 수치 4칸(어제 / 전일 대비 / 이번 달 누계 / 일평균) + 서비스 Top 5 표
    2. Thread 1 — 서비스별 비용 (비중 · 전일 대비)
    3. Thread 2 — 사용자별 비용 (aws:createdBy, 어제 · 이번 달 한 표)
    4. Thread 3 — 서비스 · 리전별 비용 (어제 · 전일 대비 · 이번 달 한 표)

레이아웃 원칙:
    - 메인 메시지는 스크롤 없이 한 화면. 상세는 전부 스레드.
    - 서비스명은 짧은 이름(EC2, RDS …), 금액은 소수 2자리.
    - 어제와 이번 달 누계는 표 두 개로 나누지 않고 열로 나란히 둔다.

테이블 렌더링:
    - {"type": "markdown"} 블록으로 Markdown 테이블 렌더링
    - 모든 행을 페이지 구분 없이 표시 (3000자 초과 시 자동 분할)

환경변수:
    ACCOUNT_NAME: AWS 계정 별칭 (표시용)
"""

import os
from datetime import date
from ..slack import client as slack
from ..utils.blocks import (
    header as _header, divider as _divider,
    context as _context, table_section as _table_section,
    fields_section as _fields_section,
    calc_change, short_service, short_creator, title, money, share, trend, kpi,
)

ACCOUNT_NAME = os.environ.get('ACCOUNT_NAME', 'hyu-ddps')
TOP_N        = 5
_DASH        = "-"


def _top_n(costs: dict, n: int = TOP_N) -> list:
    return sorted(
        [(s, c) for s, c in costs.items() if c > 0],
        key=lambda x: x[1], reverse=True
    )[:n]


def _cell(v: float) -> str:
    """표 셀용 금액. 0 이면 '-' 로 비워 숫자가 있는 칸만 눈에 들어오게 한다."""
    return money(v) if v > 0 else _DASH


# ---------------------------------------------------------------------------
# Main 1
# ---------------------------------------------------------------------------

def _build_main1(
    d1_date: date, daily_d1: dict, daily_d2: dict,
    mtd_this: float,
) -> list:
    total_d1 = sum(daily_d1.values())
    total_d2 = sum(daily_d2.values())
    d_yday, p_yday = calc_change(total_d1, total_d2)
    days = d1_date.day

    kpis = [
        kpi(f"어제 ({d1_date:%m-%d})", money(total_d1)),
        kpi("전일 대비", trend(d_yday, p_yday), f"그제 {money(total_d2)}"),
        kpi("이번 달 누계", money(mtd_this), f"{days}일 경과"),
        kpi("이번 달 일평균", money(mtd_this / days)),
    ]

    top_rows = []
    for service, cost in _top_n(daily_d1):
        d, p = calc_change(cost, daily_d2.get(service, 0.0))
        top_rows.append([
            f"**{short_service(service)}**", money(cost),
            share(cost, total_d1), trend(d, p),
        ])
    if not top_rows:
        top_rows = [["(비용 없음)", "", "", ""]]

    return [
        _header(title("💰", "AWS 비용", d1_date, ACCOUNT_NAME)),
        _fields_section(kpis),
        _divider(),
        *_table_section(f"*서비스 Top {TOP_N}*", ["서비스", "어제", "비중", "전일 대비"], top_rows),
        _context("🧵 스레드에 서비스 전체 · 사용자별 · 리전별 내역이 있습니다."),
    ]


# ---------------------------------------------------------------------------
# Thread 1: 전체 서비스 비용 목록
# ---------------------------------------------------------------------------

def _build_thread1(d1_date: date, daily_d1: dict, daily_d2: dict) -> list:
    total_d1 = sum(daily_d1.values())
    total_d2 = sum(daily_d2.values())
    d, p     = calc_change(total_d1, total_d2)

    rows = [["**합계**", f"**{money(total_d1)}**", "100%", trend(d, p)]]
    for service, cost in sorted(daily_d1.items(), key=lambda x: x[1], reverse=True):
        if cost <= 0:
            continue
        sd, sp = calc_change(cost, daily_d2.get(service, 0.0))
        rows.append([short_service(service), money(cost), share(cost, total_d1), trend(sd, sp)])

    return [
        *_table_section(
            f"*① 서비스별 비용*  ·  {d1_date}",
            ["서비스", "어제", "비중", "전일 대비"], rows,
        ),
    ]


# ---------------------------------------------------------------------------
# Thread 2: IAM User별 비용 분석
# ---------------------------------------------------------------------------

def _creator_rollup(data: dict) -> tuple:
    totals, services = {}, {}
    for service, creators in data.items():
        for creator, cost in creators.items():
            totals[creator] = totals.get(creator, 0.0) + cost
            services.setdefault(creator, {})
            services[creator][service] = services[creator].get(service, 0.0) + cost
    return totals, services


def _build_thread2(by_creator: dict, by_creator_mtd: dict) -> list:
    """사용자 한 명 = 합계 행 + 서비스 행. 어제와 이번 달 누계를 한 표에 나란히 둔다."""
    d1_totals,  d1_svc  = _creator_rollup(by_creator)
    mtd_totals, mtd_svc = _creator_rollup(by_creator_mtd)

    creators = sorted(
        set(d1_totals) | set(mtd_totals),
        key=lambda c: (mtd_totals.get(c, 0.0), d1_totals.get(c, 0.0)), reverse=True,
    )
    rows = []
    for creator in creators:
        d1, mtd = d1_totals.get(creator, 0.0), mtd_totals.get(creator, 0.0)
        if d1 <= 0 and mtd <= 0:
            continue
        rows.append([f"**{short_creator(creator)}**", "_합계_", f"**{_cell(d1)}**", f"**{_cell(mtd)}**"])
        svc_d1, svc_mtd = d1_svc.get(creator, {}), mtd_svc.get(creator, {})
        for svc in sorted(set(svc_d1) | set(svc_mtd),
                          key=lambda s: (svc_mtd.get(s, 0.0), svc_d1.get(s, 0.0)), reverse=True):
            c1, cm = svc_d1.get(svc, 0.0), svc_mtd.get(svc, 0.0)
            if c1 > 0 or cm > 0:
                rows.append(["", short_service(svc), _cell(c1), _cell(cm)])

    return [
        *_table_section(
            "*② 사용자별 비용*  ·  이번 달 누계 순",
            ["사용자", "서비스", "어제", "이번 달"],
            rows or [["(데이터 없음)", "", "", ""]],
        ),
    ]


# ---------------------------------------------------------------------------
# Thread 3: 서비스별 리전 상세
# ---------------------------------------------------------------------------

def _build_thread3(
    by_region: dict, by_region_mtd: dict,
    daily_d2: dict, d1_date: date = None,
) -> list:
    """서비스 한 개 = 합계 행 + 리전 행. 어제 · 전일 대비 · 이번 달 누계를 한 표에 둔다."""
    d1_tot  = {s: sum(r.values()) for s, r in by_region.items()}
    mtd_tot = {s: sum(r.values()) for s, r in by_region_mtd.items()}

    services = sorted(
        set(d1_tot) | set(mtd_tot),
        key=lambda s: (d1_tot.get(s, 0.0), mtd_tot.get(s, 0.0)), reverse=True,
    )
    rows = []
    for service in services:
        d1, mtd = d1_tot.get(service, 0.0), mtd_tot.get(service, 0.0)
        if d1 <= 0 and mtd <= 0:
            continue
        d, p = calc_change(d1, daily_d2.get(service, 0.0))
        rows.append([
            f"**{short_service(service)}**", "_합계_",
            f"**{_cell(d1)}**", trend(d, p), f"**{_cell(mtd)}**",
        ])
        r_d1, r_mtd = by_region.get(service, {}), by_region_mtd.get(service, {})
        for region in sorted(set(r_d1) | set(r_mtd),
                             key=lambda r: (r_d1.get(r, 0.0), r_mtd.get(r, 0.0)), reverse=True):
            c1, cm = r_d1.get(region, 0.0), r_mtd.get(region, 0.0)
            if c1 > 0 or cm > 0:
                rows.append(["", region, _cell(c1), "", _cell(cm)])

    return [
        *_table_section(
            "*③ 서비스 · 리전별 비용*" + (f"  ·  {d1_date}" if d1_date else ""),
            ["서비스", "리전", "어제", "전일 대비", "이번 달"],
            rows or [["(데이터 없음)", "", "", "", ""]],
        ),
    ]


# ---------------------------------------------------------------------------
# 진입점
# ---------------------------------------------------------------------------

def send_main1_report(cost_data: dict) -> None:
    """
    Main 1 + 스레드 3개를 Block Kit으로 순차 발송한다.

    Args:
        cost_data: cost/data.py collect_all()의 반환값
    """
    d1_date        = cost_data['d1_date']
    daily_d1       = cost_data['daily_d1']
    daily_d2       = cost_data['daily_d2']
    by_creator     = cost_data['by_creator']
    by_region      = cost_data['by_region']
    mtd_this       = cost_data['mtd_this']
    by_creator_mtd = cost_data.get('by_creator_mtd', {})
    by_region_mtd  = cost_data.get('by_region_mtd', {})

    main_ts = slack.post_blocks(
        _build_main1(d1_date, daily_d1, daily_d2, mtd_this),
        fallback_text=f"AWS 비용 {d1_date} / {ACCOUNT_NAME} — 어제 {money(sum(daily_d1.values()))}, 이번 달 {money(mtd_this)}",
    )
    slack.post_blocks(
        _build_thread1(d1_date, daily_d1, daily_d2),
        fallback_text="서비스별 비용",
        thread_ts=main_ts,
    )
    slack.post_blocks(
        _build_thread2(by_creator, by_creator_mtd),
        fallback_text="사용자별 비용",
        thread_ts=main_ts,
    )
    slack.post_blocks(
        _build_thread3(by_region, by_region_mtd, daily_d2, d1_date),
        fallback_text="서비스 · 리전별 비용",
        thread_ts=main_ts,
    )
