"""
monitor_v2/utils/tax.py

리포트의 모든 금액은 VAT 10% 를 더한 값(세후 추정)으로 통일한다.

CUR / Cost Explorer 가 주는 금액은 세전 사용액이다 (이 계정은 Tax 라인이 사실상 $0).
예전에는 사용자별 금액과 EC2 리포트만 ×1.10 이고 Main 1 의 서비스 합계 · 총액과
Main 3 의 총액은 세전이라, 같은 날 EC2 가 메시지마다 다른 금액으로 나왔다.
이제 수집 단계에서 한 번씩만 곱해 Main 1 · 2 · 3 이 같은 숫자를 쓴다.

세전으로 되돌리려면 TAX_MULTIPLIER 를 1.0 으로 바꾸면 된다.
"""

TAX_MULTIPLIER = 1.10

_COST_KEYS = ('cost_d1', 'cost_d2', 'diff')


def with_tax(value):
    """float · {키: float} · {키: {키: float}} 에 세금 배수를 곱한 새 값을 돌려준다."""
    if isinstance(value, dict):
        return {k: with_tax(v) for k, v in value.items()}
    return value * TAX_MULTIPLIER


def rows_with_tax(rows: list) -> list:
    """변화 표의 행(cost_d1 / cost_d2 / diff)에 세금 배수를 곱한 새 리스트."""
    return [{**r, **{k: r[k] * TAX_MULTIPLIER for k in _COST_KEYS if k in r}} for r in rows]
