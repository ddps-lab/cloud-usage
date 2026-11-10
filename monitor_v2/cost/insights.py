"""
monitor_v2/cost/insights.py

Main 3 의 "분석" 부분. 역할을 둘로 나눈다.

    build_facts()  — Python 이 수치에서 사실을 뽑는다 (결정론).
        · 평소 대비   : 어제 총비용이 이번 달 일평균의 몇 % 인가
        · 변동 원인   : 그제 대비 크게 늘거나 준 항목과 그 주인 (누가 · 무엇을 · 얼마)
        · 비용 구성   : 어제 비용이 큰 서비스와 그 안의 주요 항목
        · 확인할 것   : 신규 발생, 종일 가동, 평소보다 높은 서비스, 태그 없는 비용, 사용자 집중
    narrate()      — 모델은 그 사실을 읽고 "한 줄 결론 + 해석 최대 2개" 만 쓴다.

모델 출력은 Bedrock Converse 의 tool use 로 JSON 을 강제해서 받는다. 그래서 출력에서
머리글을 찾아 자르거나 금지 문구를 정규식으로 지우는 후처리가 없다. 받은 값은
형식(문자열 · 길이)과 금액(사실 목록에 있는 금액만 썼는가)만 검사하고, 통과 못 한
문장은 버린다. 모델 호출이 실패하면 Python 이 만든 한 줄 결론으로 대신한다.
"""

import logging
import os
import re
from collections import defaultdict

import boto3

from ..utils.blocks import money, short_service
from .analysis import (
    _humanize_usage_type, _is_countable, _is_iam_agnostic,
)

log = logging.getLogger(__name__)

_BEDROCK_MODEL_ID = os.environ.get('BEDROCK_MODEL_ID', 'amazon.nova-lite-v1:0')
_BEDROCK_REGION   = os.environ.get('BEDROCK_REGION', 'us-east-1')

# 사실을 고르는 기준. 숫자를 바꾸면 리포트에 올라오는 항목 수가 달라진다.
DRIVER_MIN_USD      = 1.0    # 변동 원인: 그제 대비 이 금액 이상 움직인 항목만
DRIVER_MAX          = 5
COMPOSITION_MAX     = 3      # 비용 구성: 서비스 몇 개까지 펼칠지 (나머지는 한 줄)
COMPOSITION_ITEMS   = 3      # 서비스 하나당 항목 수
ITEM_MIN_USD        = 1.0    # 구성 항목으로 보여 줄 최소 금액
NEW_COST_MIN_USD    = 10.0   # 신규 발생 (Q15 기준과 같다)
FULL_DAY_HOURS      = 22     # 1대 평균 가동 시간이 이 이상이면 "종일 가동"
FULL_DAY_MIN_USD    = 5.0
PACE_HIGH_PCT       = 150    # 서비스 어제 비용이 그 서비스 일평균의 이 % 이상이면 표시
PACE_MIN_USD        = 5.0
UNTAGGED_MIN_USD    = 1.0
CONCENTRATION_PCT   = 50     # 한 사용자가 이번 달 누계의 이 % 이상이면 표시
WATCH_MAX           = 5

_AMOUNT = re.compile(r'\$\d[\d,]*(?:\.\d+)?')


# ---------------------------------------------------------------------------
# 이름 정리
# ---------------------------------------------------------------------------

def owner_name(raw: str) -> str:
    """
    생성자 이름. 태그가 없어 CUR 쿼리가 '<서비스명> - <usage type>' 을 대신 넣은 경우는
    주인이 없는 것이므로 빈 문자열로 돌린다.
    """
    raw = raw or ''
    if ' - ' in raw and raw.split(' - ', 1)[0].startswith(('Amazon', 'AWS', 'Elastic')):
        return ''
    return raw


def _item_label(usage_type: str, usage_human: str = '') -> str:
    return usage_human or _humanize_usage_type(usage_type) or usage_type


def _is_instance(usage_type: str) -> bool:
    return 'BoxUsage:' in usage_type or 'SpotUsage:' in usage_type


def _count_suffix(count: int, usage_type: str) -> str:
    return f" ×{count}" if count > 1 and _is_countable(usage_type) else ''


def _hours_note(hours: float, count: int, usage_type: str) -> str:
    """인스턴스만. '10시간 가동' / '1대 평균 10시간' / '종일 가동'."""
    if hours <= 0 or not _is_instance(usage_type):
        return ''
    avg = hours / max(count, 1)
    if avg >= FULL_DAY_HOURS:
        return '종일 가동'
    if avg >= 1:
        return f"{avg:.0f}시간 가동" if count <= 1 else f"1대 평균 {avg:.0f}시간"
    return f"{avg * 60:.0f}분 가동"


# ---------------------------------------------------------------------------
# 사실 뽑기
# ---------------------------------------------------------------------------

def _pace(d1_total: float, mtd_total: float, days: int) -> dict:
    if days < 2 or mtd_total <= 0:
        return {'daily_avg': None, 'ratio_pct': None, 'label': ''}
    avg   = mtd_total / days
    ratio = d1_total / avg * 100 if avg > 0 else 0
    label = '평소보다 높음' if ratio > 120 else '평소보다 낮음' if ratio < 80 else '평소 수준'
    return {'daily_avg': avg, 'ratio_pct': ratio, 'label': label}


def _owners_by_item(top_services: list, resource_rows: list) -> dict:
    """(service, usage_type) → 그 항목에 비용을 낸 사용자들 (어제 비용 큰 순)."""
    owners = defaultdict(dict)
    for svc in top_services:
        for b in svc.get('breakdowns', []):
            name = owner_name(b.get('iam_user'))
            if name:
                key = (svc['service'], b.get('usage_type', ''))
                owners[key][name] = owners[key].get(name, 0.0) + b.get('cost_d1', 0.0)
    for r in resource_rows:
        name = owner_name(r.get('iam_user'))
        if name:
            key = (r['service'], r['usage_type'])
            owners[key].setdefault(name, abs(r.get('diff', 0.0)))
    return {k: sorted(v, key=v.get, reverse=True) for k, v in owners.items()}


def _usage_detail(top_services: list) -> dict:
    """(service, usage_type) → 어제 개수 · 가동 시간 합."""
    detail = defaultdict(lambda: {'count': 0, 'hours': 0.0})
    for svc in top_services:
        for b in svc.get('breakdowns', []):
            d = detail[(svc['service'], b.get('usage_type', ''))]
            d['count'] += int(b.get('count', 0) or 0)
            d['hours'] += float(b.get('usage_hours', 0) or 0)
    return detail


def _drivers(raw: dict) -> list:
    """그제 대비 크게 움직인 항목. 금액은 Q10(사용 유형별 변화), 주인은 Q14 · Q11 에서 찾는다."""
    owners = _owners_by_item(raw['top_services'], raw['resource_rows'])
    detail = _usage_detail(raw['top_services'])
    rows   = sorted(raw['usage_type_rows'], key=lambda r: abs(r['diff']), reverse=True)
    first  = {(n['service'], n.get('usage_type', '')) for n in raw['new_costs']}

    out = []
    for r in rows:
        if abs(r['diff']) < DRIVER_MIN_USD or len(out) >= DRIVER_MAX:
            break
        key = (r['service'], r['usage_type'])
        d   = detail.get(key, {'count': 0, 'hours': 0.0})
        if key in first:
            kind = '이번 달 처음'
        elif r['cost_d2'] <= 0.005:
            kind = '신규'
        elif r['cost_d1'] <= 0.005:
            kind = '종료'
        else:
            kind = '증가' if r['diff'] > 0 else '감소'
        out.append({
            'key':     key,
            'service': short_service(r['service']),
            'item':    _item_label(r['usage_type']) + _count_suffix(d['count'], r['usage_type']),
            'owners':  owners.get(key, [])[:3],
            'diff':    r['diff'],
            'cost_d1': r['cost_d1'],
            'cost_d2': r['cost_d2'],
            'kind':    kind,
            'note':    _hours_note(d['hours'], d['count'], r['usage_type']) if r['cost_d1'] > 0 else '',
        })
    return out


def _composition(raw: dict) -> dict:
    """어제 비용이 큰 서비스 COMPOSITION_MAX 개와 그 안의 주요 항목. 나머지는 이름과 금액만."""
    d1_total = raw['d1_total']
    services = sorted(raw['top_services'], key=lambda s: s['cost_d1'], reverse=True)

    main = []
    for svc in services[:COMPOSITION_MAX]:
        items = []
        for b in svc.get('breakdowns', []):
            if b.get('cost_d1', 0) < ITEM_MIN_USD or len(items) >= COMPOSITION_ITEMS:
                continue
            ut = b.get('usage_type', '')
            items.append({
                'owner': owner_name(b.get('iam_user')),
                'item':  _item_label(ut, b.get('usage_human', '')) + _count_suffix(int(b.get('count', 0) or 0), ut),
                'cost':  b['cost_d1'],
                'note':  _hours_note(float(b.get('usage_hours', 0) or 0), int(b.get('count', 0) or 0), ut),
                'untagged': not owner_name(b.get('iam_user')) and not _is_iam_agnostic(ut),
            })
        main.append({
            'service':   short_service(svc['service']),
            'cost':      svc['cost_d1'],
            'share_pct': svc['cost_d1'] / d1_total * 100 if d1_total > 0 else 0,
            'items':     items,
        })
    rest = [(short_service(s['service']), s['cost_d1']) for s in services[COMPOSITION_MAX:] if s['cost_d1'] > 0]
    return {'main': main, 'rest': rest}


def _watch(raw: dict, days: int, shown: set = frozenset()) -> list:
    """
    사람이 한 번 들여다볼 만한 것. 각 항목은 {'kind', 'text'}.
    shown: "어제 달라진 것" 에 이미 올라간 (service, usage_type) — 같은 내용을 두 번 쓰지 않는다.
    """
    items = []

    # 1) 이번 달 들어 처음 나온 비용
    for r in raw['new_costs']:
        if r.get('cost_d1', 0) < NEW_COST_MIN_USD or (r['service'], r.get('usage_type', '')) in shown:
            continue
        who = owner_name(r.get('iam_user'))
        items.append({'kind': '신규', 'text': (
            f"{who + '의 ' if who else ''}{short_service(r['service'])} "
            f"{_item_label(r.get('usage_type', ''), r.get('usage_human', ''))} — "
            f"이번 달 처음 발생, 어제 {money(r['cost_d1'])}"
        )})

    # 2) 종일 켜져 있던 인스턴스
    for svc in raw['top_services']:
        for b in svc.get('breakdowns', []):
            ut, count = b.get('usage_type', ''), int(b.get('count', 0) or 0)
            hours = float(b.get('usage_hours', 0) or 0)
            if not _is_instance(ut) or b.get('cost_d1', 0) < FULL_DAY_MIN_USD:
                continue
            if hours / max(count, 1) < FULL_DAY_HOURS:
                continue
            who = owner_name(b.get('iam_user')) or '태그 없는'
            items.append({'kind': '종일 가동', 'text': (
                f"{who} {_item_label(ut, b.get('usage_human', ''))}{_count_suffix(count, ut)} — "
                f"어제 하루 종일 켜져 있었음, {money(b['cost_d1'])}/일"
            )})

    # 3) 서비스 단위로 평소보다 많이 나온 것
    if days >= 2:
        for svc in raw['top_services']:
            mtd = raw['service_mtd'].get(svc['service'], 0.0)
            avg = mtd / days
            if avg <= 0 or svc['cost_d1'] < PACE_MIN_USD:
                continue
            ratio = svc['cost_d1'] / avg * 100
            if ratio >= PACE_HIGH_PCT:
                items.append({'kind': '평소보다 높음', 'text': (
                    f"{short_service(svc['service'])} 어제 {money(svc['cost_d1'])} — "
                    f"이번 달 일평균 {money(avg)}의 {ratio:.0f}%"
                )})

    # 4) 태그가 없어 주인을 알 수 없는 비용
    untagged, labels = 0.0, []
    for svc in raw['top_services']:
        for b in svc.get('breakdowns', []):
            ut = b.get('usage_type', '')
            if owner_name(b.get('iam_user')) or _is_iam_agnostic(ut) or b.get('cost_d1', 0) <= 0:
                continue
            untagged += b['cost_d1']
            labels.append(_item_label(ut, b.get('usage_human', '')) + _count_suffix(int(b.get('count', 0) or 0), ut))
    if untagged >= UNTAGGED_MIN_USD:
        items.append({'kind': '태그 없음', 'text': (
            f"주인을 알 수 없는 비용 어제 {money(untagged)} — {', '.join(labels[:2])}"
        )})

    # 5) 한 사람에게 몰린 누계
    users = raw['top_users_mtd']
    if users and raw['mtd_total'] > 0:
        top   = users[0]
        share = top['mtd_total'] / raw['mtd_total'] * 100
        if share >= CONCENTRATION_PCT:
            items.append({'kind': '집중', 'text': (
                f"{top['iam_user']}이(가) 이번 달 누계의 {share:.0f}% ({money(top['mtd_total'])})"
            )})

    return items[:WATCH_MAX]


def _month(raw: dict, days: int) -> dict:
    mtd = raw['mtd_total']
    services = sorted(raw['service_mtd'].items(), key=lambda x: x[1], reverse=True)[:4]
    return {
        'total':     mtd,
        'days':      days,
        'daily_avg': mtd / days if days else 0.0,
        'services':  [(short_service(s), c / mtd * 100) for s, c in services if mtd > 0 and c > 0],
        'users':     [(u['iam_user'], u['mtd_total'] / mtd * 100)
                      for u in raw['top_users_mtd'][:5] if mtd > 0],
    }


def build_facts(raw: dict, d1_date) -> dict:
    """
    수집한 raw(Q9~Q17) → 리포트에 쓸 사실 묶음. 여기 있는 것만 화면에 나가고,
    모델도 이것만 본다.
    """
    days  = d1_date.day
    d1, d2 = raw['d1_total'], raw['d2_total']
    drivers = _drivers(raw)
    return {
        'date':        d1_date,
        'd1_total':    d1,
        'd2_total':    d2,
        'diff':        d1 - d2,
        'diff_pct':    (d1 - d2) / d2 * 100 if d2 > 0 else None,
        'pace':        _pace(d1, raw['mtd_total'], days),
        'drivers':     drivers,
        'composition': _composition(raw),
        'watch':       _watch(raw, days, {d['key'] for d in drivers}),
        'month':       _month(raw, days),
    }


# ---------------------------------------------------------------------------
# 사실 → 글 (화면용 한 줄씩, 모델 입력용 문서)
# ---------------------------------------------------------------------------

def _signed(v: float) -> str:
    return f"+{money(v)}" if v >= 0 else f"-{money(abs(v))}"


def driver_line(d: dict) -> str:
    """'EC2 us-west-2 g6e.xlarge 온디맨드 인스턴스 — khlee (10시간 가동)'."""
    text = f"{d['service']} {d['item']}"
    if d['owners']:
        text += f" — {', '.join(d['owners'])}"
    if d['note']:
        text += f" ({d['note']})"
    return text


def item_line(i: dict) -> str:
    who = i['owner'] or ('태그 없음' if i['untagged'] else '')
    text = f"{who + ' ' if who else ''}{i['item']} {money(i['cost'])}"
    return f"{text} ({i['note']})" if i['note'] else text


def fallback_headline(facts: dict) -> str:
    """모델 없이 쓰는 한 줄 결론."""
    text = f"어제 비용은 {money(facts['d1_total'])}입니다"
    pace = facts['pace']
    if pace['ratio_pct'] is not None:
        text += f" (이번 달 일평균 {money(pace['daily_avg'])}의 {pace['ratio_pct']:.0f}%, {pace['label']})"
    if facts['drivers']:
        d = facts['drivers'][0]
        text += f". 가장 큰 변동은 {driver_line(d)} {_signed(d['diff'])}"
    return text + "."


def facts_document(facts: dict) -> str:
    """모델에 주는 사실 목록. 화면에 나가는 내용과 같은 사실, 같은 금액 표기."""
    pace  = facts['pace']
    lines = [
        f"기준일: {facts['date']}",
        f"어제 총비용: {money(facts['d1_total'])} (그제 {money(facts['d2_total'])}, {_signed(facts['diff'])})",
    ]
    if pace['ratio_pct'] is not None:
        lines.append(f"이번 달 일평균: {money(pace['daily_avg'])} → 어제는 일평균의 {pace['ratio_pct']:.0f}% ({pace['label']})")
    month = facts['month']
    lines.append(f"이번 달 누계: {money(month['total'])} ({month['days']}일 경과)")

    lines.append("\n[그제 대비 크게 변한 항목]")
    lines += [f"- {_signed(d['diff'])} [{d['kind']}] {driver_line(d)}" for d in facts['drivers']] or ["- 없음"]

    lines.append("\n[어제 비용 구성]")
    for s in facts['composition']['main']:
        lines.append(f"- {s['service']} {money(s['cost'])} (어제의 {s['share_pct']:.0f}%)")
        lines += [f"    · {item_line(i)}" for i in s['items']]
    if facts['composition']['rest']:
        lines.append("- 그 외: " + ", ".join(f"{n} {money(c)}" for n, c in facts['composition']['rest']))

    lines.append("\n[확인할 것]")
    lines += [f"- [{w['kind']}] {w['text']}" for w in facts['watch']] or ["- 없음"]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 모델 호출
# ---------------------------------------------------------------------------

_SYSTEM_PROMPT = """\
당신은 대학 연구실의 AWS 비용 리포트에 들어갈 짧은 해석을 쓰는 분석가입니다.
독자는 매일 아침 Slack 에서 이 메시지를 몇 초 안에 훑어봅니다.

아래 사실 목록은 표와 목록으로 독자에게 그대로 보입니다. 목록을 옮겨 적지 말고,
여러 사실을 이어서 볼 때 드러나는 것을 쓰세요.

- headline: 어제 하루를 한 문장으로 정리합니다. 평소 대비 어땠는지와 가장 큰 원인
  (누가 무엇을 켰거나 껐는가)을 담습니다. 60자 안팎. 총비용 금액은 쓰지 않습니다.
- points: 0~2개, 각각 한 문장. 사실 하나를 되풀이하는 문장은 쓰지 않습니다.
  서로 다른 사실 둘 이상을 이어야만 할 수 있는 말을 씁니다. 이를테면 변동의 방향과
  그 주인, 어제 비용 중 매일 고정으로 나가는 몫, 끝난 작업과 남은 비용의 관계입니다.
  그런 연결이 보이지 않으면 빈 배열로 둡니다. 억지로 채우지 않습니다.

규칙
- 평소 대비 판정은 사실 목록의 표기(평소 수준 / 평소보다 높음 / 평소보다 낮음)를 그대로 따릅니다.
- [확인할 것] 목록의 항목을 points 에 옮겨 적지 않습니다.
- 사실 목록에 있는 이름과 금액만 씁니다. 금액은 목록의 표기($12.34)를 그대로 씁니다.
- 원인을 추측하지 않습니다.
- 존댓말(~입니다)로 쓰고, 마크다운 기호와 이모지는 쓰지 않습니다."""

_TOOL = {
    'toolSpec': {
        'name': 'write_summary',
        'description': '비용 리포트에 넣을 한 줄 결론과 해석을 제출한다.',
        'inputSchema': {'json': {
            'type': 'object',
            'properties': {
                'headline': {'type': 'string', 'description': '어제 비용을 정리한 한 문장'},
                'points':   {'type': 'array', 'items': {'type': 'string'}, 'maxItems': 2,
                             'description': '독자가 알아 둘 해석. 없으면 빈 배열'},
            },
            'required': ['headline', 'points'],
        }},
    },
}

_HEADLINE_MAX = 160
_POINT_MAX    = 220


def _inference_config(model_id: str) -> dict:
    """Anthropic 모델은 Bedrock 에서 temperature 를 받지 않는다. 그 외에는 0 으로 고정한다."""
    config = {'maxTokens': 800}
    if 'anthropic' not in model_id:
        config['temperature'] = 0
    return config


def _amounts(text: str) -> set:
    return {a.replace(',', '').rstrip('.') for a in _AMOUNT.findall(text)}


def _acceptable(text, limit: int, known_amounts: set) -> bool:
    """문자열이고, 길이 안이고, 사실 목록에 없는 금액을 쓰지 않았는가."""
    if not isinstance(text, str) or not text.strip() or len(text) > limit:
        return False
    return _amounts(text) <= known_amounts


def narrate(facts: dict) -> dict:
    """
    사실 목록을 모델에 주고 {'headline', 'points'} 를 받는다.

    Bedrock 호출이 실패하면 예외를 그대로 올린다 (호출자가 llm_error 로 보관).
    호출은 됐지만 모델이 형식을 어기거나 목록에 없는 금액을 쓰면 그 문장만 버리고,
    headline 이 버려지면 fallback_headline() 으로 채운다.
    """
    document = facts_document(facts)
    bedrock  = boto3.client('bedrock-runtime', region_name=_BEDROCK_REGION)
    resp = bedrock.converse(
        modelId=_BEDROCK_MODEL_ID,
        system=[{'text': _SYSTEM_PROMPT}],
        messages=[{'role': 'user', 'content': [{'text': document}]}],
        inferenceConfig=_inference_config(_BEDROCK_MODEL_ID),
        toolConfig={'tools': [_TOOL], 'toolChoice': {'tool': {'name': 'write_summary'}}},
    )
    answer = next(
        (c['toolUse'].get('input') or {} for c in resp['output']['message']['content'] if 'toolUse' in c),
        {},
    )

    known    = _amounts(document)
    headline = answer.get('headline')
    points   = answer.get('points') if isinstance(answer.get('points'), list) else []
    kept     = [p.strip() for p in points if _acceptable(p, _POINT_MAX, known)]
    kept     = [p for p in dict.fromkeys(kept) if p != str(headline).strip()][:2]   # 결론을 되풀이한 문장은 뺀다

    if len(kept) < len(points) or not _acceptable(headline, _HEADLINE_MAX, known):
        log.warning("모델 요약 일부를 버렸습니다: headline=%r points=%r", headline, points)
    if not _acceptable(headline, _HEADLINE_MAX, known):
        return {'headline': fallback_headline(facts), 'points': kept, 'by_model': False}
    return {'headline': headline.strip(), 'points': kept, 'by_model': True}
