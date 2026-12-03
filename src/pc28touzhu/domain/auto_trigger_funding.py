"""Optional finite-budget contract shared by automatic-route policy and dispatch."""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any


MAX_AMOUNT = Decimal("100000000")


def _money(value: Any, label: str) -> Decimal:
    if type(value) not in (int, float):
        raise ValueError(label + "必须为数字")
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(label + "无效") from exc
    if (not number.is_finite() or number <= 0 or number > MAX_AMOUNT or
            number * 100 != (number * 100).to_integral_value()):
        raise ValueError(label + "须为正数且最多两位小数")
    return number


def normalize_execution_limits(value: Any, *, field_prefix: str = "execution_limits") -> dict:
    """Validate an opt-in per-route budget; absent policy must remain absent."""
    allowed = {"version", "initial_capital", "max_stake", "day_transition"}
    if type(value) is not dict or set(value) != allowed:
        raise ValueError(field_prefix + "字段无效")
    if type(value["version"]) is not int or value["version"] != 1:
        raise ValueError(field_prefix + ".version 仅支持整数1")
    transition = value["day_transition"]
    if transition != "carry":
        raise ValueError(field_prefix + ".day_transition 当前仅支持 carry")
    capital = _money(value["initial_capital"], field_prefix + ".initial_capital")
    maximum = _money(value["max_stake"], field_prefix + ".max_stake")
    return {
        "version": 1,
        "initial_capital": float(capital),
        "max_stake": float(maximum),
        "day_transition": "carry",
    }


def evaluate_execution_limits(
    limits: dict,
    *,
    available_cents: int,
    planned_amount_cents: int,
    stake_units: int,
    base_amount_cents: int = 0,
    starting: bool = False,
    max_stake_cents: int | None = None,
) -> dict:
    """Return a stable denial reason for a frozen atomic dispatch plan.

    ``base_amount_cents`` is the full configured opening stake. For kill-group
    rollover this remains 10.00 even when integer three-way splitting sends 9.00.
    ``max_stake_cents`` is a per-unit ceiling, while plans are expressed as total.
    """
    if max_stake_cents is None:
        max_stake_cents = int(Decimal(str(limits.get("max_stake"))) * 100)
    integers = (available_cents, planned_amount_cents, max_stake_cents,
                stake_units, base_amount_cents)
    if (any(type(item) is not int for item in integers) or planned_amount_cents < 0 or
            max_stake_cents < 0 or stake_units < 1 or base_amount_cents < 0):
        raise ValueError("资金准入金额须为非负分值整数，投注份数须为正整数")
    if not isinstance(limits, dict) or limits.get("version") != 1:
        raise ValueError("自动资金约束尚未归一化")
    if planned_amount_cents > max_stake_cents * stake_units:
        return {"allowed": False, "reason": "stake_limit"}
    if starting and available_cents < base_amount_cents:
        return {"allowed": False, "reason": "insufficient_base"}
    if available_cents < planned_amount_cents:
        return {"allowed": False, "reason": "insufficient_next_stake"}
    return {"allowed": True, "reason": ""}
