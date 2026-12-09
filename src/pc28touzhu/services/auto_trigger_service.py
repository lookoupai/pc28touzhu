"""自动触发跟单新一轮服务。"""
from __future__ import annotations

import copy
import json
import math
import re
import secrets
import time
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from threading import Lock
from typing import Any, Dict, Optional
from urllib.parse import urlparse, urlunparse
from urllib.request import Request, urlopen
try:
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
except ImportError:  # pragma: no cover - Python 3.8 compatibility
    ZoneInfo = None
    ZoneInfoNotFoundError = LookupError

from pc28touzhu.domain.subscription_strategy import (
    hit_rate_gate_stop_reason,
    normalize_hit_rate_gate,
    upgrade_subscription_strategy,
)
from pc28touzhu.domain.pc28_profit_rules import drop_matching_catalog_odds, normalize_odds_overrides
from pc28touzhu.domain.pc28_issue_window import evaluate_pc28_issue_dispatch_window
from pc28touzhu.domain.pc28_execution_issue import guarded_source, trusted_issue_enabled, trusted_target_issue
from pc28touzhu.domain.auto_trigger_cycle import normalize_cycle_policy, is_roll_subscription, schedule_window_start_counts
from pc28touzhu.domain.draw_streak import DRAW_VALUES_BY_METRIC, MAX_DRAW_STREAK, build_draw_streak_snapshot
from pc28touzhu.domain.pc28_play_filter import PLAY_FILTER_KEYS_BY_METRIC
from pc28touzhu.domain.pc28_group_play import GROUP_PLAY_TYPES, normalize_group_selection
from pc28touzhu.domain.prediction_streak import (
    PREDICTION_STREAK_TYPES, build_prediction_direction_streaks, prediction_streak_count,
)
from pc28touzhu.domain.settlement_rules import get_settlement_rule, normalize_settlement_rule_id
from pc28touzhu.domain.win_streak_roll import CYCLE_DAY_STOP_REASONS, normalize_win_streak_roll_policy
from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.services.pc28_draw_service import fetch_pc28_recent_draws_deep, get_pc28_draw_clock


ALLOWED_METRICS = set(PLAY_FILTER_KEYS_BY_METRIC)
DRAW_CONDITION_TYPES = {"draw_streak", "draw_absence"}
ALLOWED_CONDITION_TYPES = {"always", "hit_rate"} | PREDICTION_STREAK_TYPES | DRAW_CONDITION_TYPES
ALLOWED_OPERATORS = {"lt", "lte", "gt", "gte"}
ALLOWED_SCOPE_MODES = {"all_subscriptions", "selected_subscriptions"}
ALLOWED_TRIGGER_MODES = {"condition", "schedule", "condition_schedule"}
ALLOWED_WEEKDAYS = {"Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"}
DEFAULT_SCHEDULE_WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
ALLOWED_PLAY_FILTER_ACTIONS = {"keep", "matched_metric", "fixed_metric"}
ALLOWED_ROUTE_RISK_MODES = {"inherit_rule", "override", "disabled"}
ALLOWED_ROUTE_SUBSCRIPTION_RISK_MODES = {"inherit_rule", "inherit_subscription", "override", "disabled"}
ALLOWED_ROUTE_SETTLEMENT_MODES = {"inherit", "override"}
ALLOWED_ROUTE_STAKING_MODES = {"inherit", "override"}
ALLOWED_ROUTE_PLAY_FILTER_MODES = {"inherit", "keep", "matched_metric", "fixed_metric"}
ALLOWED_ROUTE_TEMPLATE_MODES = {"target_default", "override"}
ALLOWED_HIT_RATE_WINDOW_SIZES = {20, 50, 100}
METRIC_LABELS = {
    "big_small": "大小",
    "odd_even": "单双",
    "combo": "组合",
    "double_group": "双组",
    "kill_group": "杀组",
}
EVENT_RETENTION_DAYS = {
    "skipped": 7,
    "triggered": 180,
    "failed": 180,
}
PERFORMANCE_CACHE_TTL_SECONDS = 60
PERFORMANCE_STALE_TTL_SECONDS = 90
PERFORMANCE_FAILURE_COOLDOWN_SECONDS = 30
PERFORMANCE_FETCH_ATTEMPTS = 2
PERFORMANCE_FETCH_RETRY_DELAY_SECONDS = 0.5
RUNTIME_RETENTION_DAYS = {
    "runs": 90,
    "stats": 365,
}
SHANGHAI_TZ = timezone(timedelta(hours=8))
_PERFORMANCE_CACHE_LOCK = Lock()
_PERFORMANCE_CACHE: Dict[str, Dict[str, Any]] = {}


class PerformanceFetchError(RuntimeError):
    def __init__(self, message: str, *, metadata: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.metadata = metadata or {}


def _format_utc_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _event_retention_cutoffs(*, now: Optional[datetime] = None) -> Dict[str, str]:
    reference = now or datetime.now(timezone.utc)
    return {
        status: _format_utc_iso(reference - timedelta(days=days))
        for status, days in EVENT_RETENTION_DAYS.items()
    }


def _to_positive_int(value: Any, field_name: str, *, allow_none: bool = False) -> Optional[int]:
    if allow_none and (value is None or str(value).strip() == ""):
        return None
    try:
        normalized = int(value)
    except (TypeError, ValueError):
        raise ValueError("%s 必须为正整数" % field_name)
    if normalized <= 0:
        raise ValueError("%s 必须为正整数" % field_name)
    return normalized


def _to_float(value: Any, field_name: str) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ValueError("%s 必须为数字" % field_name)


def _round_money(value: Any) -> float:
    try:
        return round(float(value or 0), 2)
    except (TypeError, ValueError):
        return 0.0


def _today_stat_date(*, now: Optional[datetime] = None, timezone_name: str = "Asia/Shanghai") -> str:
    tz = SHANGHAI_TZ if str(timezone_name or "").strip() == "Asia/Shanghai" else timezone.utc
    return (now or datetime.now(timezone.utc)).astimezone(tz).strftime("%Y-%m-%d")


def _stat_date_from_iso(value: Any, *, timezone_name: str = "Asia/Shanghai") -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return ""
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return _today_stat_date(now=parsed, timezone_name=timezone_name)


def _normalize_stat_date(value: Any, *, timezone_name: str = "Asia/Shanghai") -> str:
    text = str(value or "").strip()
    if not text:
        return _today_stat_date(timezone_name=timezone_name)
    try:
        parsed = datetime.strptime(text, "%Y-%m-%d")
    except ValueError:
        raise ValueError("stat_date 必须为 YYYY-MM-DD")
    return parsed.strftime("%Y-%m-%d")


def _runtime_retention_cutoffs(*, now: Optional[datetime] = None) -> Dict[str, str]:
    reference = now or datetime.now(timezone.utc)
    return {
        "runs": (reference.astimezone(SHANGHAI_TZ).date() - timedelta(days=RUNTIME_RETENTION_DAYS["runs"])).isoformat(),
        "stats": (reference.astimezone(SHANGHAI_TZ).date() - timedelta(days=RUNTIME_RETENTION_DAYS["stats"])).isoformat(),
    }


def _normalize_subscription_ids(value: Any) -> list[int]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError("subscription_ids 必须为数组")
    normalized: list[int] = []
    seen: set[int] = set()
    for item in value:
        item_id = _to_positive_int(item, "subscription_id")
        if item_id and item_id not in seen:
            seen.add(item_id)
            normalized.append(item_id)
    return normalized


def _normalize_conditions(value: Any) -> list[dict]:
    if not isinstance(value, list) or not value:
        raise ValueError("conditions 至少需要配置一条条件")
    normalized = []
    for index, item in enumerate(value, start=1):
        if not isinstance(item, dict):
            raise ValueError("conditions[%s] 必须为对象" % index)
        metric = str(item.get("metric") or "").strip()
        if metric not in ALLOWED_METRICS:
            raise ValueError("conditions[%s].metric 仅支持 big_small、odd_even、combo、double_group、kill_group" % index)
        condition_type = str(item.get("type") or "hit_rate").strip() or "hit_rate"
        if condition_type not in ALLOWED_CONDITION_TYPES:
            raise ValueError("conditions[%s].type 仅支持 always、hit_rate、hit_streak、miss_streak、draw_streak 或 draw_absence" % index)
        if condition_type == "always":
            if set(item) - {"type", "metric"}:
                raise ValueError("无条件规则只接受 type 和 metric，不需要阈值或样本参数")
            normalized.append({"type": "always", "metric": metric})
            continue
        operator = str(item.get("operator") or "").strip()
        if operator not in ALLOWED_OPERATORS:
            raise ValueError("conditions[%s].operator 仅支持 lt、lte、gt、gte" % index)
        threshold = _to_float(item.get("threshold"), "conditions[%s].threshold" % index)
        if not math.isfinite(threshold):
            raise ValueError("conditions[%s].threshold 必须为有限数字" % index)
        if condition_type == "hit_rate" and (threshold < 0 or threshold > 100):
            raise ValueError("conditions[%s].threshold 必须在 0 到 100 之间" % index)
        if condition_type in PREDICTION_STREAK_TYPES and (threshold < 0 or not threshold.is_integer()):
            raise ValueError("conditions[%s].threshold 必须为非负整数" % index)
        prediction_value = str(item.get("prediction_value") or "").strip()
        if condition_type in PREDICTION_STREAK_TYPES and prediction_value and metric in GROUP_PLAY_TYPES:
            prediction_value = normalize_group_selection(metric, prediction_value)["bet_value"]
        if condition_type in PREDICTION_STREAK_TYPES and prediction_value and prediction_value not in DRAW_VALUES_BY_METRIC[metric]:
            raise ValueError("conditions[%s].prediction_value 必须为空（不限）或所选玩法的预测方向" % index)
        draw_value = str(item.get("bet_value") or "").strip()
        if condition_type in DRAW_CONDITION_TYPES and draw_value and metric in GROUP_PLAY_TYPES:
            draw_value = normalize_group_selection(metric, draw_value)["bet_value"]
        if condition_type in DRAW_CONDITION_TYPES:
            if draw_value not in DRAW_VALUES_BY_METRIC[metric]:
                raise ValueError("conditions[%s].bet_value 必须是所选玩法的开奖结果" % index)
            if not 1 <= threshold <= MAX_DRAW_STREAK or not threshold.is_integer():
                raise ValueError("conditions[%s].threshold 必须为 1 到 %s 的整数" % (index, MAX_DRAW_STREAK))
        min_sample_count = int(item.get("min_sample_count") or 100)
        if min_sample_count < 1:
            raise ValueError("conditions[%s].min_sample_count 必须大于 0" % index)
        window_size = 100
        if condition_type == "hit_rate":
            raw_window_size = item.get("window_size")
            if raw_window_size in (None, ""):
                window_match = re.fullmatch(r"recent_(\d+)", str(item.get("window") or "").strip())
                raw_window_size = window_match.group(1) if window_match else 100
            try:
                window_size = int(raw_window_size)
            except (TypeError, ValueError):
                raise ValueError("conditions[%s].window_size 仅支持 20、50、100" % index)
            if window_size not in ALLOWED_HIT_RATE_WINDOW_SIZES:
                raise ValueError("conditions[%s].window_size 仅支持 20、50、100" % index)
        normalized.append(
            {
                "type": condition_type,
                "metric": metric,
                "window": "recent_%s" % window_size if condition_type == "hit_rate" else "current",
                "window_size": window_size if condition_type == "hit_rate" else 0,
                "operator": operator,
                "threshold": int(threshold) if condition_type != "hit_rate" else round(threshold, 2),
                "min_sample_count": min_sample_count,
                **({"bet_value": draw_value} if condition_type in DRAW_CONDITION_TYPES else {}),
                **({"prediction_value": prediction_value} if condition_type in PREDICTION_STREAK_TYPES and prediction_value else {}),
            }
        )
    return normalized


def _normalize_guard_groups(value: Any) -> list[dict]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError("guard_groups 必须为数组")
    normalized = []
    for index, item in enumerate(value, start=1):
        if not isinstance(item, dict):
            raise ValueError("guard_groups[%s] 必须为对象" % index)
        name = str(item.get("name") or "").strip()
        normalized.append(
            {
                "name": name,
                "conditions": _normalize_conditions(item.get("conditions")),
            }
        )
    return normalized


def _normalize_action(value: Any) -> dict:
    action = value if isinstance(value, dict) else {}
    play_filter_action = str(action.get("play_filter_action") or "keep").strip() or "keep"
    if play_filter_action not in ALLOWED_PLAY_FILTER_ACTIONS:
        raise ValueError("action.play_filter_action 仅支持 keep、matched_metric 或 fixed_metric")
    fixed_metric = str(action.get("fixed_metric") or "").strip()
    if play_filter_action == "fixed_metric" and fixed_metric not in ALLOWED_METRICS:
        raise ValueError("固定切换玩法时，action.fixed_metric 不能为空")
    return {
        "type": "restart_cycle",
        "dispatch_latest_signal": bool(action.get("dispatch_latest_signal", True)),
        "play_filter_action": play_filter_action,
        "fixed_metric": fixed_metric if fixed_metric in ALLOWED_METRICS else "",
        "skip_multiple_metrics_matched": bool(action.get("skip_multiple_metrics_matched", False)),
    }


def _normalize_daily_risk_control(value: Any) -> dict:
    payload = value if isinstance(value, dict) else {}
    from pc28touzhu.domain.execution_calendar import normalize_execution_contract
    execution_contract = normalize_execution_contract(payload)
    if execution_contract.get('execution_contract_version') == 2:
        from pc28touzhu.domain.execution_risk import daily_stop_reason
        # Validate raw v2 inputs before legacy coercion can clamp or round them.
        daily_stop_reason(payload, net_cents=0, hit_count=0, miss_count=0,
                          financial_hit_count=0, financial_miss_count=0)
    enabled = bool(payload.get("enabled", False))
    profit_target = max(0.0, _round_money(payload.get("profit_target")))
    loss_limit = max(0.0, _round_money(payload.get("loss_limit")))
    hit_rate_gate = normalize_hit_rate_gate(payload.get("hit_rate_gate"), "daily_risk_control.hit_rate_gate")
    if enabled and profit_target <= 0 and loss_limit <= 0 and not hit_rate_gate["enabled"]:
        raise ValueError("启用规则日止盈止损时，止盈、止损或命中率熔断至少需要配置一个")
    timezone_name = str(payload.get("timezone") or "Asia/Shanghai").strip() or "Asia/Shanghai"
    if timezone_name != "Asia/Shanghai":
        raise ValueError("daily_risk_control.timezone 当前仅支持 Asia/Shanghai")
    result = {
        "enabled": enabled,
        "profit_target": profit_target,
        "loss_limit": loss_limit,
        "hit_rate_gate": hit_rate_gate,
        "timezone": timezone_name,
        "cancel_pending_jobs": bool(payload.get("cancel_pending_jobs", True)),
    }
    result.update(execution_contract)
    return result


def _schedule_timezone(name: Any) -> timezone:
    timezone_name = str(name or "Asia/Shanghai").strip() or "Asia/Shanghai"
    if timezone_name == "Asia/Shanghai":
        return SHANGHAI_TZ
    if ZoneInfo is None:
        raise ValueError("schedule.timezone 当前运行环境不支持时区配置")
    try:
        return ZoneInfo(timezone_name)
    except ZoneInfoNotFoundError:
        raise ValueError("schedule.timezone 不是有效的 IANA 时区")


def _normalize_schedule(value: Any) -> dict:
    payload = value if isinstance(value, dict) else {}
    timezone_name = str(payload.get("timezone") or "Asia/Shanghai").strip() or "Asia/Shanghai"
    _schedule_timezone(timezone_name)
    raw_weekdays = payload.get("weekdays")
    if raw_weekdays is not None and not isinstance(raw_weekdays, list):
        raise ValueError("schedule.weekdays 必须为数组")
    weekdays = list(DEFAULT_SCHEDULE_WEEKDAYS if raw_weekdays is None else raw_weekdays)
    normalized_weekdays = []
    for item in weekdays:
        day = str(item or "").strip().title()
        if day not in ALLOWED_WEEKDAYS:
            raise ValueError("schedule.weekdays 仅支持 Mon、Tue、Wed、Thu、Fri、Sat、Sun")
        if day not in normalized_weekdays:
            normalized_weekdays.append(day)

    raw_windows = payload.get("windows")
    if raw_windows is None:
        raw_windows = [
            {"id": "primary", "start": "18:00", "end": "18:30"},
            {"id": "fallback", "start": "20:00", "end": "20:30"},
        ]
    if not isinstance(raw_windows, list) or not raw_windows:
        raise ValueError("schedule.windows 至少需要一个时间窗口")
    windows = []
    seen_ids = set()
    explicit_ids = {
        str(item.get("id") or "").strip()
        for item in raw_windows
        if isinstance(item, dict) and str(item.get("id") or "").strip()
    }
    for index, item in enumerate(raw_windows, start=1):
        if not isinstance(item, dict):
            raise ValueError("schedule.windows[%s] 必须为对象" % index)
        window_id = str(item.get("id") or "").strip()
        if not window_id:
            suffix = index
            window_id = "w%s" % suffix
            while window_id in seen_ids or window_id in explicit_ids:
                suffix += 1
                window_id = "w%s" % suffix
        if window_id in seen_ids:
            raise ValueError("schedule.windows 的 id 不能重复：%s" % window_id)
        start = str(item.get("start") or "").strip()
        end = str(item.get("end") or "").strip()
        for field, value_text in (("start", start), ("end", end)):
            if field == "end" and value_text == "24:00":
                continue
            if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", value_text):
                raise ValueError("schedule.windows[%s].%s 必须为 HH:MM" % (index, field))
        if start >= end:
            raise ValueError("schedule.windows[%s] 必须满足 start 早于 end" % index)
        seen_ids.add(window_id)
        windows.append({"id": window_id, "start": start, "end": end})
    windows.sort(key=lambda item: (item["start"], item["end"]))
    signal_max_age = _to_positive_int(
        payload.get("signal_max_age_seconds") if payload.get("signal_max_age_seconds") not in (None, "") else 300,
        "schedule.signal_max_age_seconds",
    )
    allow_pre_window = payload.get("allow_pre_window_signal", False)
    if not isinstance(allow_pre_window, bool):
        raise ValueError("schedule.allow_pre_window_signal 必须为布尔值")
    return {
        "allow_pre_window_signal": allow_pre_window,
        "timezone": timezone_name,
        "weekdays": normalized_weekdays,
        "windows": windows,
        "signal_max_age_seconds": signal_max_age,
    }


def _normalize_route_settlement_policy(value: Any) -> dict:
    payload = value if isinstance(value, dict) else {}
    settlement_rule_id = normalize_settlement_rule_id(
        payload.get("settlement_rule_id"),
        allow_empty=False,
    )
    try:
        odds_overrides = normalize_odds_overrides(payload.get("odds_overrides"))
    except ValueError as exc:
        raise ValueError("routes[].settlement_policy.odds_overrides 无效：%s" % exc) from exc
    rule = get_settlement_rule(settlement_rule_id) or {}
    return {
        "rule_source": "subscription_fixed",
        "settlement_rule_id": settlement_rule_id,
        "fallback_profit_ratio": max(0.0001, round(float(payload.get("fallback_profit_ratio") or 1.0), 4)),
        "odds_overrides": drop_matching_catalog_odds(odds_overrides, rule.get("implemented_odds")),
    }


def _normalize_route_staking_policy(value: Any) -> dict:
    payload = value if isinstance(value, dict) else {}
    mode = str(payload.get("mode") or "fixed").strip() or "fixed"
    chase = payload.get("chase")
    if "chase" in payload:
        if (not isinstance(chase, dict) or set(chase) != {"max_losses"} or
                type(chase["max_losses"]) is not int or not 1 <= chase["max_losses"] <= 20 or
                mode not in {"fixed", "martingale"} or "execution_limits" not in payload):
            raise ValueError("分段策略须使用有限资金的均注或整数倍投，段长为1至20层")
    if mode not in {"fixed", "follow_source", "martingale", "win_streak_roll"}:
        raise ValueError("routes[].staking_policy.mode 仅支持 fixed、follow_source、martingale 或 win_streak_roll")
    if mode == "win_streak_roll":
        roll_policy = normalize_win_streak_roll_policy(payload, field_prefix="routes[].staking_policy")
        result = {
            "mode": mode,
            "fixed_amount": None,
            "base_stake": None,
            "multiplier": 2.0,
            "max_steps": 1,
            "refund_action": "hold",
            "cap_action": "reset",
            **roll_policy,
        }
        if "execution_limits" in payload:
            from pc28touzhu.domain.auto_trigger_funding import normalize_execution_limits
            result["execution_limits"] = normalize_execution_limits(
                payload["execution_limits"], field_prefix="routes[].staking_policy.execution_limits")
        return result
    fixed_amount = _round_money(payload.get("fixed_amount"))
    base_stake = _round_money(payload.get("base_stake"))
    multiplier = float(payload.get("multiplier") or 2)
    max_steps = int(payload.get("max_steps") or 1)
    refund_action = str(payload.get("refund_action") or "hold").strip() or "hold"
    cap_action = str(payload.get("cap_action") or "reset").strip() or "reset"
    if refund_action not in {"hold", "reset"}:
        raise ValueError("routes[].staking_policy.refund_action 仅支持 hold 或 reset")
    if cap_action not in {"hold", "reset"}:
        raise ValueError("routes[].staking_policy.cap_action 仅支持 hold 或 reset")
    if mode == "fixed" and fixed_amount <= 0:
        raise ValueError("routes[].staking_policy.fixed_amount 必须大于 0")
    if mode == "martingale":
        if base_stake <= 0:
            raise ValueError("routes[].staking_policy.base_stake 必须大于 0")
        if multiplier <= 1:
            raise ValueError("routes[].staking_policy.multiplier 必须大于 1")
    result = {
        "mode": mode,
        "fixed_amount": fixed_amount if mode == "fixed" else None,
        "base_stake": base_stake if mode == "martingale" else None,
        "multiplier": round(float(multiplier), 4),
        "max_steps": max(1, max_steps),
        "refund_action": refund_action,
        "cap_action": cap_action,
    }
    if "execution_limits" in payload:
        from pc28touzhu.domain.auto_trigger_funding import normalize_execution_limits
        result["execution_limits"] = normalize_execution_limits(
            payload["execution_limits"], field_prefix="routes[].staking_policy.execution_limits")
    if chase:
        amount = result["fixed_amount"] if mode == "fixed" else result["base_stake"]
        if not float(amount).is_integer() or (mode == "martingale" and (
            not multiplier.is_integer() or not 2 <= multiplier <= 10 or
            max_steps != chase["max_losses"] or refund_action != "hold" or cap_action != "reset"
        )):
            raise ValueError("分段策略须使用整数注额，倍投层数须与段长一致")
        result["chase"] = {"max_losses": chase["max_losses"]}
    return result


def _normalize_route_play_filter(mode: str, value: Any) -> dict:
    payload = value if isinstance(value, dict) else {}
    fixed_metric = str(payload.get("fixed_metric") or payload.get("metric") or "").strip()
    if mode == "fixed_metric" and fixed_metric not in ALLOWED_METRICS:
        raise ValueError("routes[].play_filter.fixed_metric 不能为空")
    return {"fixed_metric": fixed_metric if fixed_metric in ALLOWED_METRICS else ""}


def _normalize_rule_routes(value: Any, *, source: Optional[Dict[str, Any]] = None) -> list[dict]:
    if value is None:
        return list((source or {}).get("routes") or [])
    if not isinstance(value, list):
        raise ValueError("routes 必须为数组")
    normalized: list[dict] = []
    seen_targets: set[int] = set()
    for index, item in enumerate(value, start=1):
        if not isinstance(item, dict):
            raise ValueError("routes[%s] 必须为对象" % index)
        delivery_target_id = _to_positive_int(item.get("delivery_target_id"), "routes[%s].delivery_target_id" % index)
        route_id = _to_positive_int(item.get("id"), "routes[%s].id" % index, allow_none=True)
        status = str(item.get("status") or "active").strip() or "active"
        if status not in {"active", "inactive", "archived"}:
            raise ValueError("routes[%s].status 仅支持 active、inactive、archived" % index)
        legacy_risk_mode = str(item.get("risk_mode") or "").strip()
        route_risk_mode = str(item.get("route_risk_mode") or "").strip()
        subscription_risk_mode = str(item.get("subscription_risk_mode") or "").strip()
        if not route_risk_mode:
            route_risk_mode = {
                "inherit": "inherit_rule",
                "override": "override",
                "disabled": "disabled",
            }.get(legacy_risk_mode, "inherit_rule")
        if not subscription_risk_mode:
            subscription_risk_mode = {
                "inherit": "inherit_subscription",
                "override": "inherit_subscription",
                "disabled": "disabled",
            }.get(legacy_risk_mode, "inherit_rule")
        if route_risk_mode not in ALLOWED_ROUTE_RISK_MODES:
            raise ValueError("routes[%s].route_risk_mode 不支持" % index)
        if subscription_risk_mode not in ALLOWED_ROUTE_SUBSCRIPTION_RISK_MODES:
            raise ValueError("routes[%s].subscription_risk_mode 不支持" % index)
        settlement_mode = str(item.get("settlement_mode") or "inherit").strip() or "inherit"
        if settlement_mode not in ALLOWED_ROUTE_SETTLEMENT_MODES:
            raise ValueError("routes[%s].settlement_mode 不支持" % index)
        staking_mode = str(item.get("staking_mode") or "inherit").strip() or "inherit"
        if staking_mode not in ALLOWED_ROUTE_STAKING_MODES:
            raise ValueError("routes[%s].staking_mode 不支持" % index)
        play_filter_mode = str(item.get("play_filter_mode") or "inherit").strip() or "inherit"
        if play_filter_mode not in ALLOWED_ROUTE_PLAY_FILTER_MODES:
            raise ValueError("routes[%s].play_filter_mode 不支持" % index)
        template_mode = str(item.get("template_mode") or "target_default").strip() or "target_default"
        if template_mode not in ALLOWED_ROUTE_TEMPLATE_MODES:
            raise ValueError("routes[%s].template_mode 不支持" % index)
        template_id = _to_positive_int(item.get("template_id"), "routes[%s].template_id" % index, allow_none=True)
        if template_mode == "override" and template_id is None:
            raise ValueError("routes[%s].template_id 不能为空" % index)
        route = {
            "delivery_target_id": delivery_target_id,
            "name": str(item.get("name") or "").strip(),
            "status": status,
            "sort_order": int(item.get("sort_order") if item.get("sort_order") not in {None, ""} else index - 1),
            "risk_mode": {"inherit_rule": "inherit", "override": "override", "disabled": "disabled"}[route_risk_mode],
            "risk_control": _normalize_daily_risk_control(
                item.get("route_risk_control") or item.get("risk_control") or {}
            )
            if route_risk_mode == "override"
            else {},
            "route_risk_mode": route_risk_mode,
            "route_risk_control": _normalize_daily_risk_control(
                item.get("route_risk_control") or item.get("risk_control") or {}
            )
            if route_risk_mode == "override"
            else {},
            "subscription_risk_mode": subscription_risk_mode,
            "subscription_risk_control": _normalize_daily_risk_control(item.get("subscription_risk_control") or {})
            if subscription_risk_mode == "override"
            else {},
            "settlement_mode": settlement_mode,
            "settlement_policy": _normalize_route_settlement_policy(item.get("settlement_policy") or {}) if settlement_mode == "override" else {},
            "staking_mode": staking_mode,
            "staking_policy": _normalize_route_staking_policy(item.get("staking_policy") or {}) if staking_mode == "override" else {},
            "play_filter_mode": play_filter_mode,
            "play_filter": _normalize_route_play_filter(play_filter_mode, item.get("play_filter") or {}),
            "template_mode": template_mode,
            "template_id": template_id if template_mode == "override" else None,
        }
        if (subscription_risk_mode == "override" and
                route["subscription_risk_control"].get("hit_rate_gate", {}).get("basis") == "financial"):
            raise ValueError("routes[%s].subscription_risk_control.hit_rate_gate.basis=financial must be set on rule day risk" % index)
        if route_id is not None:
            route["id"] = route_id
        if delivery_target_id in seen_targets and route_id is None:
            raise ValueError("routes 中不能重复配置相同投递群组")
        seen_targets.add(delivery_target_id)
        normalized.append(route)
    return normalized


def normalize_rule_payload(payload: Dict[str, Any], *, current: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    source = current or {}
    name = str(payload.get("name", source.get("name") or "") or "").strip()
    if not name:
        raise ValueError("name 不能为空")
    status = str(source.get('status') or 'inactive')
    if status not in {"active", "inactive", "archived"}:
        raise ValueError("status 仅支持 active、inactive、archived")
    scope_mode = str(payload.get("scope_mode", source.get("scope_mode") or "selected_subscriptions") or "").strip()
    if scope_mode not in ALLOWED_SCOPE_MODES:
        raise ValueError("scope_mode 仅支持 all_subscriptions 或 selected_subscriptions")
    subscription_ids = _normalize_subscription_ids(payload.get("subscription_ids", source.get("subscription_ids") or []))
    if scope_mode == "selected_subscriptions" and not subscription_ids:
        raise ValueError("选择指定跟单方案时，subscription_ids 不能为空")
    condition_mode = str(payload.get("condition_mode", source.get("condition_mode") or "any") or "any").strip()
    if condition_mode != "any":
        raise ValueError("condition_mode 当前仅支持 any")
    cooldown_value = payload["cooldown_issues"] if "cooldown_issues" in payload else source.get("cooldown_issues", 10)
    cooldown_issues = int(cooldown_value if cooldown_value not in (None, "") else 10)
    if cooldown_issues < 0:
        raise ValueError("cooldown_issues 不能小于 0")
    trigger_mode = str(payload.get("trigger_mode", source.get("trigger_mode") or "condition") or "condition").strip()
    if trigger_mode not in ALLOWED_TRIGGER_MODES:
        raise ValueError("trigger_mode 仅支持 condition、schedule 或 condition_schedule")
    schedule = _normalize_schedule(payload.get("schedule", source.get("schedule") or {})) if trigger_mode in {"schedule", "condition_schedule"} else {}
    conditions_payload = payload.get("conditions", source.get("conditions") or [])
    conditions = _normalize_conditions(conditions_payload) if trigger_mode != "schedule" else []
    guard_payload = payload.get("guard_groups", source.get("guard_groups") or [])
    result = {
        "name": name,
        "status": status,
        "cycle_policy": normalize_cycle_policy(payload.get("cycle_policy"), current=source.get("cycle_policy"), creating=current is None),
        "scope_mode": scope_mode,
        "subscription_ids": subscription_ids,
        "condition_mode": condition_mode,
        "trigger_mode": trigger_mode,
        "schedule": schedule,
        "conditions": conditions,
        "guard_groups": _normalize_guard_groups(guard_payload) if trigger_mode != "schedule" else [],
        "action": _normalize_action(payload.get("action", source.get("action") or {})),
        "daily_risk_control": _normalize_daily_risk_control(
            payload.get("daily_risk_control", source.get("daily_risk_control") or {})
        ),
        "cooldown_issues": cooldown_issues,
        "routes": _normalize_rule_routes(payload.get("routes", None), source=source),
    }
    from pc28touzhu.domain.execution_calendar import contract_version, normalize_execution_contract
    active_routes = [route for route in result["routes"] if route.get("status") == "active"]
    if any(route.get("staking_policy", {}).get("chase") for route in active_routes):
        if (contract_version(result["daily_risk_control"]) != 2 or trigger_mode != "condition" or
                not result["action"]["dispatch_latest_signal"]):
            raise ValueError("分段策略须使用当前执行口径和条件触发，并在开段时派单")
        if not all(route.get("staking_policy", {}).get("chase") for route in active_routes):
            raise ValueError("同一规则的启用路由须统一使用分段策略，以保持入场证据口径一致")
        from pc28touzhu.domain.rule_lab import METRICS
        members = conditions + [item for group in result["guard_groups"] for item in group["conditions"]]
        if any(item["metric"] not in METRICS or item.get("prediction_value") for item in members):
            raise ValueError("分段策略的入场条件须使用实验室支持的玩法和预测方向口径")
    control=result['daily_risk_control'];metadata=normalize_execution_contract(control)
    for route in result['routes']:
        route_control=route.get('route_risk_control') or {}
        if route.get('route_risk_mode')!='override':continue
        if contract_version(control)==2:
            if any(key in route_control and route_control[key]!=value for key,value in metadata.items()):
                raise ValueError('路由不能覆盖所属规则的执行版本或日期口径')
        elif contract_version(route_control)==2:
            raise ValueError('新版路由必须使用新版规则执行口径')
    return result


def create_auto_trigger_rule(repository: Any, *, user_id: Any, payload: Dict[str, Any]) -> Dict[str, Any]:
    normalized_user_id = _to_positive_int(user_id, "user_id")
    normalized = normalize_rule_payload(payload)
    _validate_rule_routes(repository, user_id=normalized_user_id, routes=normalized.get("routes") or [])
    item = repository.create_auto_trigger_rule_record(user_id=normalized_user_id, **normalized)
    return {"item": item}


def _daily_risk_stop_reason(daily_risk_control: Dict[str, Any], *, net_profit: Any) -> str:
    if not bool(daily_risk_control.get("enabled")):
        return ""
    current_net_profit = _round_money(net_profit)
    profit_target = _round_money(daily_risk_control.get("profit_target"))
    loss_limit = _round_money(daily_risk_control.get("loss_limit"))
    if profit_target > 0 and current_net_profit >= profit_target:
        return "profit_target_hit"
    if loss_limit > 0 and current_net_profit <= -loss_limit:
        return "loss_limit_hit"
    return ""


def _gate_financial_counts(repository, control, *, rule_id, user_id, stat_date, route_id=None):
    gate = control.get("hit_rate_gate") if isinstance(control, dict) else {}
    if not isinstance(gate, dict) or gate.get("basis") != "financial":
        return {}
    if control.get('execution_contract_version')==2:
        stat=repository.get_auto_trigger_risk_day(user_id=user_id,rule_id=rule_id,route_id=int(route_id or 0),stat_date=stat_date)
        return {key:stat[key] for key in ('financial_hit_count','financial_miss_count')}
    reader = getattr(repository, "get_auto_trigger_financial_hit_counts", None)
    if not callable(reader):
        raise RuntimeError("financial hit-rate circuit breaker requires financial ledger")
    counts = reader(user_id=user_id, rule_id=rule_id, stat_date=stat_date, route_id=route_id,
                    stat_date_basis=control.get('stat_date_basis', 'trigger'))
    return {key: counts[key] for key in ('financial_hit_count','financial_miss_count') if key in counts}


def _rule_day_stop_reason(daily_risk_control: Dict[str, Any], *, stat: Dict[str, Any],
                          repository=None, rule_id=None, user_id=None, stat_date=None,
                          route_id=None) -> str:
    """规则日是否仍触发风控：止盈止损 + 命中率熔断共用同一恢复闸。

    过关玩法的收工（cycle_target_hit / cycle_balance_depleted）也走同一个闸门：
    这类停止当天只能等下一天自然翻页，保存一次规则配置不该把它解掉。
    """
    sticky_reason = str((stat or {}).get("stopped_reason") or "")
    if daily_risk_control.get('execution_contract_version')==2:
        from pc28touzhu.domain.execution_risk import daily_stop_reason
        return daily_stop_reason(daily_risk_control,net_cents=int(stat.get('financial_net_cents',stat.get('net_cents',0))),
            hit_count=int(stat.get('hit_count') or 0),miss_count=int(stat.get('miss_count') or 0),
            financial_hit_count=int(stat.get('financial_hit_count') or 0),financial_miss_count=int(stat.get('financial_miss_count') or 0),
            settled_count=int(stat.get('financial_settled_count') or 0),
            stopped_reason=sticky_reason if sticky_reason in CYCLE_DAY_STOP_REASONS else '')
    if sticky_reason in CYCLE_DAY_STOP_REASONS:
        return sticky_reason
    reason = _daily_risk_stop_reason(daily_risk_control, net_profit=(stat or {}).get("net_profit"))
    if reason:
        return reason
    financial = (_gate_financial_counts(repository, daily_risk_control, rule_id=rule_id,
                  user_id=user_id, stat_date=stat_date, route_id=route_id)
                 if repository is not None and rule_id is not None and user_id is not None and stat_date else {})
    return hit_rate_gate_stop_reason(
        daily_risk_control,
        hit_count=(stat or {}).get("hit_count"),
        miss_count=(stat or {}).get("miss_count"),
        financial_hit_count=financial.get("financial_hit_count"),
        financial_miss_count=financial.get("financial_miss_count"),
    )


def _route_day_gate_stop_reason(repository: Any, *, rule: Dict[str, Any], stat_date: str) -> str:
    """任一路由的命中率熔断仍在触发时返回其原因，供恢复闸判定。"""
    rule_control = rule.get("daily_risk_control") if isinstance(rule.get("daily_risk_control"), dict) else {}
    for route in rule.get("routes") or []:
        route_id = int(route.get("id") or 0)
        if route_id <= 0:
            continue
        route_mode = str(route.get("route_risk_mode") or "inherit_rule")
        if route_mode == "disabled":
            continue
        route_control = (
            route.get("route_risk_control")
            if route_mode == "override" and isinstance(route.get("route_risk_control"), dict)
            else rule_control
        )
        route_control = dict(route_control)
        route_control.setdefault("stat_date_basis", rule_control.get("stat_date_basis", "trigger"))
        if rule_control.get('execution_contract_version')==2:
            route_control.update({key:rule_control[key] for key in
                ('execution_contract_version','stat_date_basis','admission_date_basis')})
        stat = repository.get_auto_trigger_route_daily_stat(
            route_id=route_id,
            user_id=int(rule["user_id"]),
            stat_date=stat_date,
            **({'contract_version':2} if rule.get('daily_risk_control',{}).get('execution_contract_version')==2 else {}),
        )
        if rule_control.get('execution_contract_version')==2:
            reason = _rule_day_stop_reason(route_control, stat=stat, repository=repository,
                rule_id=int(rule['id']), user_id=int(rule['user_id']),stat_date=stat_date,route_id=route_id)
        else:
            reason = hit_rate_gate_stop_reason(route_control,hit_count=stat.get('hit_count'),miss_count=stat.get('miss_count'),
                **_gate_financial_counts(repository,route_control,rule_id=int(rule['id']),
                    user_id=int(rule['user_id']),stat_date=stat_date,route_id=route_id))
        if reason:
            return reason
    return ""


def _has_stopped_route_days(repository: Any, *, rule: Dict[str, Any], stat_date: str) -> bool:
    for route in rule.get("routes") or []:
        route_id = int(route.get("id") or 0)
        if route_id <= 0:
            continue
        stat = repository.get_auto_trigger_route_daily_stat(
            route_id=route_id,
            user_id=int(rule["user_id"]),
            stat_date=stat_date,
            **({'contract_version':2} if rule.get('daily_risk_control',{}).get('execution_contract_version')==2 else {}),
        )
        if str(stat.get("status") or "") == "stopped":
            return True
    return False


def _validate_rule_routes(repository: Any, *, user_id: int, routes: list[dict]) -> None:
    for route in routes or []:
        target = repository.get_delivery_target(int(route["delivery_target_id"]))
        if not target or int(target.get("user_id") or 0) != int(user_id):
            raise ValueError("routes[].delivery_target_id 对应的投递群组不存在")
        if str(target.get("status") or "") == "archived":
            raise ValueError("routes[].delivery_target_id 对应的投递群组已归档")
        template_id = route.get("template_id")
        if template_id is not None:
            template = repository.get_message_template(int(template_id))
            if not template or int(template.get("user_id") or 0) != int(user_id):
                raise ValueError("routes[].template_id 对应的消息模板不存在")
            if str(template.get("status") or "active") == "archived":
                raise ValueError("routes[].template_id 对应的消息模板已归档")


def update_auto_trigger_rule(repository: Any, *, rule_id: Any, user_id: Any, payload: Dict[str, Any]) -> Dict[str, Any]:
    normalized_rule_id = _to_positive_int(rule_id, "rule_id")
    normalized_user_id = _to_positive_int(user_id, "user_id")
    with repository.transaction() as repository:
        current = repository.get_auto_trigger_rule(normalized_rule_id)
        if not current or int(current.get("user_id") or 0) != normalized_user_id:
            raise ValueError("rule_id 对应的自动触发规则不存在")
        if isinstance(payload.get('daily_risk_control'),dict) and hasattr(repository,'check_auto_trigger_execution_contract_change'):
            repository.check_auto_trigger_execution_contract_change(user_id=normalized_user_id,rule_id=normalized_rule_id,
                control=payload['daily_risk_control'],routes=current.get('routes'))
        normalized = normalize_rule_payload(payload, current=current)
        if "routes" in payload or "action" in payload:
            next_routes = {route.get("id"): route for route in normalized["routes"]}
            protected_fields = ("staking_mode","staking_policy","play_filter_mode","play_filter",
                                "settlement_mode","settlement_policy","subscription_risk_mode",
                                "subscription_risk_control","delivery_target_id")
            for route in current.get("routes", ()):
                if not route.get("staking_policy", {}).get("chase"):
                    continue
                following = next_routes.get(route["id"], {})
                if (normalized["action"] != current["action"] or
                        any(route.get(key) != following.get(key) for key in protected_fields)):
                    for subscription_id in current["subscription_ids"]:
                        last = repository.get_latest_chase_round(
                            route_id=route["id"],subscription_id=subscription_id,user_id=normalized_user_id)
                        if last.get("status") == "active":
                            raise ValueError("分段轮次仍在运行，请在停段后调整执行配置")
        _validate_rule_routes(repository, user_id=normalized_user_id, routes=normalized.get("routes") or [])
        item = repository.update_auto_trigger_rule_record(rule_id=normalized_rule_id, user_id=normalized_user_id, **normalized)
        if not item:
            raise ValueError("rule_id 对应的自动触发规则不存在")
        # 保存配置不会自动解除当日停止；恢复使用专用入口。
        return {"item": item, "daily_risk_resume": {"resumed": False, "stat": None}}


def resume_auto_trigger_rule_day(repository: Any, *, rule_id: Any, user_id: Any, stat_date: Any = None) -> Dict[str, Any]:
    normalized_rule_id = _to_positive_int(rule_id, "rule_id")
    normalized_user_id = _to_positive_int(user_id, "user_id")
    rule = repository.get_auto_trigger_rule(normalized_rule_id)
    if not rule or int(rule.get("user_id") or 0) != normalized_user_id:
        raise ValueError("rule_id 对应的自动触发规则不存在")
    daily_risk_control = rule.get("daily_risk_control") if isinstance(rule.get("daily_risk_control"), dict) else {}
    resolved_stat_date = _normalize_stat_date(
        stat_date,
        timezone_name=str(daily_risk_control.get("timezone") or "Asia/Shanghai"),
    )
    stat = repository.get_auto_trigger_rule_daily_stat(
        rule_id=normalized_rule_id,
        user_id=normalized_user_id,
        stat_date=resolved_stat_date,
        **({'contract_version':2} if daily_risk_control.get('execution_contract_version')==2 else {}),
    )
    stop_reason = _rule_day_stop_reason(daily_risk_control, stat=stat, repository=repository,
        rule_id=normalized_rule_id, user_id=normalized_user_id, stat_date=resolved_stat_date)
    if not stop_reason:
        stop_reason = _route_day_gate_stop_reason(repository, rule=rule, stat_date=resolved_stat_date)
    if stop_reason:
        if stop_reason in CYCLE_DAY_STOP_REASONS:
            raise ValueError(
                "当天已由过关玩法收工（%s），只能等下一交易日或调整过关收工设置" % stop_reason
            )
        raise ValueError("当前当日风控条件仍触发（%s），请先调整阈值或关闭对应风控开关" % stop_reason)
    # 路由级当日停止（含路由独立风控先触顶）同样需要恢复；仓库方法幂等，非 stopped 行不受影响。
    rule_day_stopped = str(stat.get("status") or "") == "stopped"
    route_day_stopped = _has_stopped_route_days(repository, rule=rule, stat_date=resolved_stat_date)
    if not rule_day_stopped and not route_day_stopped:
        return {"resumed": False, "stat": stat}
    resumed_stat = repository.resume_auto_trigger_rule_day(
        rule_id=normalized_rule_id,
        user_id=normalized_user_id,
        stat_date=resolved_stat_date,
    )
    return {"resumed": True, "stat": resumed_stat}


def stop_auto_trigger_rule_current_run(
    repository: Any, *, rule_id: Any, user_id: Any, payload: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """结束规则当前在跑的轮次，规则本身保持启用。

    轮次被标记为 manual_stop，后续时间窗口仍按“每个窗口每天最多新开一轮”判断。
    已下单待结算的单不撤，交给结算流程收口。
    """
    normalized_rule_id = _to_positive_int(rule_id, "rule_id")
    normalized_user_id = _to_positive_int(user_id, "user_id")
    body = payload if isinstance(payload, dict) else {}
    rule = repository.get_auto_trigger_rule(normalized_rule_id)
    if not rule or int(rule.get("user_id") or 0) != normalized_user_id:
        raise ValueError("rule_id 对应的自动触发规则不存在")
    subscription_id = _to_positive_int(body.get("subscription_id"), "subscription_id", allow_none=True)
    if subscription_id is not None:
        subscription = repository.get_subscription(subscription_id)
        if not subscription or int(subscription.get("user_id") or 0) != normalized_user_id:
            raise ValueError("subscription_id 对应的订阅不存在")
    result = repository.stop_auto_trigger_rule_current_run(
        rule_id=normalized_rule_id,
        user_id=normalized_user_id,
        subscription_id=subscription_id,
        note=str(body.get("note") or "").strip(),
    )
    return {"item": rule, **result}


def update_auto_trigger_rule_status(repository: Any, *, rule_id: Any, user_id: Any, status: Any) -> Dict[str, Any]:
    normalized_rule_id = _to_positive_int(rule_id, "rule_id")
    normalized_user_id = _to_positive_int(user_id, "user_id")
    normalized_status = str(status or "").strip()
    if normalized_status not in {"active", "inactive", "archived"}:
        raise ValueError("status 仅支持 active、inactive、archived")
    with repository.transaction() as unit:
        current = unit.get_auto_trigger_rule(normalized_rule_id)
        if not current or int(current['user_id']) != normalized_user_id:
            raise ValueError('rule_id 对应的自动触发规则不存在')
        if normalized_status == 'active':
            selected = current.get('subscription_ids') if current.get('scope_mode') == 'selected_subscriptions' else None
            subscriptions = unit.list_subscriptions(user_id=normalized_user_id)
            scoped = [sub for sub in subscriptions if (selected is None and sub['status'] != 'archived') or (selected is not None and sub['id'] in selected)]
            if not scoped or (selected is not None and set(selected) != {sub['id'] for sub in scoped}):
                raise ValueError('请先关联有效且属于自己的跟单方案')
            _validate_rule_routes(unit, user_id=normalized_user_id, routes=current.get('routes') or [])
            for sub in scoped:
                if sub['status'] == 'archived':
                    raise ValueError('关联方案已归档，请先取消归档：%s' % sub.get('name',sub['id']))
                if sub.get('launch_mode') == 'manual_once':
                    raise ValueError('方案正在手动运行或等待在途结算，请先结束手动轮次再启用自动规则')
                if sub.get('launch_mode') != 'automatic' and unit.subscription_has_manual_pending(subscription_id=sub['id'],user_id=normalized_user_id):
                    raise ValueError('方案 %s 有直接跟单的待发送或待结算投注，处理完成后再启用自动规则' % (sub.get('name') or sub['id']))
            for sub in scoped:
                unit.set_subscription_launch_mode(subscription_id=sub['id'],user_id=normalized_user_id,mode='automatic')
                if sub['status'] != 'standby':
                    unit.update_subscription_status(subscription_id=sub['id'],user_id=normalized_user_id,status='standby')
        item = unit.update_auto_trigger_rule_status(rule_id=normalized_rule_id,user_id=normalized_user_id,status=normalized_status)
    if not item:
        raise ValueError("rule_id 对应的自动触发规则不存在")
    return {"item": item}


def delete_auto_trigger_rule(repository: Any, *, rule_id: Any, user_id: Any) -> Dict[str, Any]:
    normalized_rule_id = _to_positive_int(rule_id, "rule_id")
    normalized_user_id = _to_positive_int(user_id, "user_id")
    current = repository.get_auto_trigger_rule(normalized_rule_id)
    if not current or int(current.get("user_id") or 0) != normalized_user_id:
        raise ValueError("rule_id 对应的自动触发规则不存在")
    if str(current.get("status") or "") != "archived":
        raise ValueError("请先归档自动触发规则，再执行删除")
    deleted = repository.delete_auto_trigger_rule_record(rule_id=normalized_rule_id, user_id=normalized_user_id)
    return {"deleted": bool(deleted), "id": normalized_rule_id}


def list_auto_trigger_rules(repository: Any, *, user_id: Any, stat_date: Any = None) -> Dict[str, Any]:
    normalized_user_id = _to_positive_int(user_id, "user_id")
    items = []
    for rule in repository.list_auto_trigger_rules(user_id=normalized_user_id):
        daily_risk_control = rule.get("daily_risk_control") if isinstance(rule.get("daily_risk_control"), dict) else {}
        resolved_stat_date = _normalize_stat_date(
            stat_date,
            timezone_name=str(daily_risk_control.get("timezone") or "Asia/Shanghai"),
        )
        daily_stat = repository.get_auto_trigger_rule_daily_stat(
            rule_id=int(rule["id"]),
            user_id=int(rule["user_id"]),
            stat_date=resolved_stat_date,
            **({'contract_version':2} if daily_risk_control.get('execution_contract_version')==2 else {}),
        )
        if hasattr(repository,'get_auto_trigger_daily_stat_for_date'):
            daily_stat=repository.get_auto_trigger_daily_stat_for_date(rule_id=int(rule['id']),
                user_id=int(rule['user_id']),stat_date=resolved_stat_date)
        active_runs = (
            repository.list_active_auto_trigger_rule_runs(
                rule_id=int(rule["id"]), user_id=int(rule["user_id"]),
            )
            if hasattr(repository, "list_active_auto_trigger_rule_runs")
            else []
        )
        routes = []
        for route in rule.get("routes") or []:
            route_daily_stat=repository.get_auto_trigger_route_daily_stat(route_id=int(route['id']),
                user_id=int(rule['user_id']),stat_date=resolved_stat_date,
                **({'contract_version':2} if daily_risk_control.get('execution_contract_version')==2 else {}))
            if hasattr(repository,'get_auto_trigger_daily_stat_for_date'):
                route_daily_stat=repository.get_auto_trigger_daily_stat_for_date(rule_id=int(rule['id']),
                    user_id=int(rule['user_id']),route_id=int(route['id']),stat_date=resolved_stat_date)
            routes.append(
                {
                    **route,
                    "daily_stat": route_daily_stat,
                }
            )
        schedule_status = ""
        if str(rule.get("trigger_mode") or "condition") == "schedule":
            schedule = _normalize_schedule(rule.get("schedule") or {})
            local_now = _schedule_now(None, schedule["timezone"])
            scope_selected = rule.get("scope_mode") == "selected_subscriptions"
            candidate_subscriptions: list[dict] = []
            if hasattr(repository, "list_auto_trigger_candidate_subscriptions"):
                candidate_subscriptions = repository.list_auto_trigger_candidate_subscriptions(
                    user_id=normalized_user_id,
                    subscription_ids=rule.get("subscription_ids") if scope_selected else None,
                )
            if scope_selected:
                schedule_sub_ids = rule.get("subscription_ids")
            else:
                schedule_sub_ids = [item.get("id") for item in candidate_subscriptions]
            subscription_states: Dict[int, dict] = {}
            for item in candidate_subscriptions:
                try:
                    subscription_states[int(item["id"])] = item
                except (TypeError, ValueError):
                    continue
            started = False
            started_window_ids: set[str] = set()
            no_fresh_signal = False
            schedule_blocker_reason = ""
            for sub_id in schedule_sub_ids or []:
                day_runs: list[dict] = []
                if hasattr(repository, "list_auto_trigger_rule_runs_for_subscription_date"):
                    day_runs = repository.list_auto_trigger_rule_runs_for_subscription_date(
                        rule_id=int(rule["id"]), subscription_id=int(sub_id), stat_date=resolved_stat_date,
                    )
                elif hasattr(repository, "get_auto_trigger_rule_run_for_subscription_date"):
                    day_run = repository.get_auto_trigger_rule_run_for_subscription_date(
                        rule_id=int(rule["id"]), subscription_id=int(sub_id), stat_date=resolved_stat_date,
                    )
                    day_runs = [day_run] if day_run else []
                for day_run in day_runs:
                    if day_run and str(day_run.get("status") or "") != "blocked":
                        started = True
                started_window_ids.update(schedule_window_start_counts(day_runs))
                # 方案/来源未就绪时定时开不了轮：按当前状态直接判定，比翻事件记录更可靠。
                if not schedule_blocker_reason:
                    state = subscription_states.get(int(sub_id)) if sub_id is not None else None
                    if state is not None:
                        subscription_state = str(state.get("status") or "")
                        source_state = str((state.get("source") or {}).get("status") or "")
                        if subscription_state not in {"active", "standby"}:
                            schedule_blocker_reason = "subscription_not_active"
                        elif source_state != "active":
                            schedule_blocker_reason = "source_not_active"
                if hasattr(repository, "get_latest_auto_trigger_event"):
                    skipped_event = repository.get_latest_auto_trigger_event(
                        rule_id=int(rule["id"]), subscription_id=int(sub_id), status="skipped",
                    )
                    snapshot = skipped_event.get("snapshot") if isinstance(skipped_event, dict) else {}
                    if (
                        isinstance(skipped_event, dict)
                        and str(snapshot.get("stat_date") or "") == str(resolved_stat_date)
                        and str(skipped_event.get("reason") or "") in {"schedule_signal_not_found", "schedule_signal_stale"}
                    ):
                        no_fresh_signal = True
            if str(daily_stat.get("status") or "") == "stopped":
                schedule_status = "今日被风控停止"
            elif started:
                started_labels = [
                    str(item.get("start") or "")
                    for item in schedule["windows"]
                    if item.get("id") in started_window_ids
                ]
                if started_labels:
                    schedule_status = "今日已启动（" + "、".join(started_labels) + "）"
                else:
                    schedule_status = "今日已启动"
            elif any(str(run.get("stat_date") or "") < resolved_stat_date for run in active_runs):
                schedule_status = "上一轮仍在运行，等待结束"
            elif schedule_blocker_reason == "subscription_not_active":
                schedule_status = "跟单方案未启用，定时无法启动"
            elif schedule_blocker_reason == "source_not_active":
                schedule_status = "信号来源未启用，定时无法启动"
            elif no_fresh_signal:
                schedule_status = "今日无新鲜信号"
            else:
                current_local_date = local_now.strftime("%Y-%m-%d")
                current_hm = local_now.strftime("%H:%M")
                windows = schedule["windows"]
                if resolved_stat_date != current_local_date or not windows:
                    schedule_status = "未启动"
                elif all(current_hm >= str(item.get("end") or "") for item in windows):
                    schedule_status = "今日窗口已结束"
                else:
                    schedule_status = "未启动，等待定时窗口"
        if rule.get("trigger_mode") == "condition_schedule":
            gate = _rule_time_gate(rule)
            if str(daily_stat.get("status") or "") == "stopped":
                schedule_status = "今日被风控停止"
            elif active_runs:
                schedule_status = "已有轮次运行中"
            elif gate["reason"] == "schedule_weekday_blocked":
                schedule_status = "今天未启用触发"
            elif not gate["allowed"]:
                schedule_status = "当前不在允许时段内"
            else:
                schedule_status = "已到允许时段，等待条件满足"
        items.append(
            {
                **rule,
                "stat_date": resolved_stat_date,
                "daily_stat": daily_stat,
                "execution_contract_switch":repository.execution_contract_switch(user_id=normalized_user_id,
                    rule_id=int(rule['id'])) if hasattr(repository,'execution_contract_switch') else None,
                "active_runs": active_runs,
                "routes": routes,
                "schedule_status": schedule_status,
                "cycle_runtime": repository.list_auto_trigger_cycle_runtime(rule_id=int(rule["id"]), user_id=normalized_user_id, stat_date=resolved_stat_date) if hasattr(repository, "list_auto_trigger_cycle_runtime") else [],
            }
        )
    from pc28touzhu.services.rule_lab_auto_trigger import attach_origins
    return {"items": attach_origins(repository, normalized_user_id, items), "cycle_window_limits": True, "schedule_signal_carry": True}


def list_auto_trigger_events(repository: Any, *, user_id: Any, rule_id: Any = None, status: Any = None, limit: Any = 50) -> Dict[str, Any]:
    normalized_user_id = _to_positive_int(user_id, "user_id")
    normalized_rule_id = _to_positive_int(rule_id, "rule_id", allow_none=True)
    normalized_status = str(status or "").strip()
    if normalized_status and normalized_status not in {"triggered", "skipped", "failed"}:
        raise ValueError("status 仅支持 triggered、skipped 或 failed")
    return {
        "items": repository.list_auto_trigger_events(
            user_id=normalized_user_id,
            rule_id=normalized_rule_id,
            status=normalized_status or None,
            limit=max(1, min(int(limit or 50), 200)),
        )
    }


def _http_json_fetch(url: str, *, timeout: int = 10) -> dict:
    request = Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (compatible; pc28touzhu-auto-trigger/1.0)",
        },
    )
    with urlopen(request, timeout=timeout) as response:
        raw = response.read()
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("表现接口返回值必须为 JSON 对象")
    return payload


def clear_auto_trigger_performance_cache() -> None:
    with _PERFORMANCE_CACHE_LOCK:
        _PERFORMANCE_CACHE.clear()


def _cache_age_seconds(entry: Dict[str, Any], now: float) -> Optional[float]:
    fetched_at = entry.get("last_success_at")
    if fetched_at is None:
        return None
    try:
        return max(0.0, now - float(fetched_at))
    except (TypeError, ValueError):
        return None


def _performance_metadata(
    *,
    url: str,
    source: str,
    attempts: int = 0,
    cache_age_seconds: Optional[float] = None,
    stale: bool = False,
    error: str = "",
) -> Dict[str, Any]:
    return {
        "url": str(url or ""),
        "source": source,
        "attempts": int(attempts or 0),
        "cache_age_seconds": round(cache_age_seconds, 3) if cache_age_seconds is not None else None,
        "stale": bool(stale),
        "error": str(error or ""),
    }


def _fetch_payload_with_retries(url: str, fetcher, *, attempts: int = PERFORMANCE_FETCH_ATTEMPTS) -> tuple[dict, int]:
    max_attempts = max(1, int(attempts or 1))
    last_error: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        try:
            payload = fetcher(url)
            if not isinstance(payload, dict):
                raise ValueError("表现接口返回值必须为 JSON 对象")
            return payload, attempt
        except Exception as exc:
            last_error = exc
            if attempt >= max_attempts:
                break
            time.sleep(PERFORMANCE_FETCH_RETRY_DELAY_SECONDS)
    if last_error is None:
        raise ValueError("表现接口拉取失败")
    raise last_error


def _cached_http_json_fetch(url: str) -> tuple[dict, Dict[str, Any]]:
    normalized_url = str(url or "").strip()
    now = time.monotonic()
    with _PERFORMANCE_CACHE_LOCK:
        cached = _PERFORMANCE_CACHE.get(normalized_url)
        if cached:
            payload = cached.get("payload")
            expires_at = float(cached.get("expires_at") or 0)
            age = _cache_age_seconds(cached, now)
            if isinstance(payload, dict) and expires_at > now:
                return copy.deepcopy(payload), _performance_metadata(
                    url=normalized_url,
                    source="cache",
                    attempts=0,
                    cache_age_seconds=age,
                )
            if float(cached.get("failure_cooldown_until") or 0) > now:
                error = str(cached.get("last_error") or "performance_fetch_failed")
                if isinstance(payload, dict) and age is not None and age <= PERFORMANCE_STALE_TTL_SECONDS:
                    return copy.deepcopy(payload), _performance_metadata(
                        url=normalized_url,
                        source="stale_cache",
                        attempts=0,
                        cache_age_seconds=age,
                        stale=True,
                        error=error,
                    )
                raise PerformanceFetchError(
                    error,
                    metadata=_performance_metadata(
                        url=normalized_url,
                        source="failure_cooldown",
                        attempts=0,
                        cache_age_seconds=age,
                        error=error,
                    ),
                )

    try:
        payload, attempts = _fetch_payload_with_retries(normalized_url, _http_json_fetch)
    except Exception as exc:
        error = str(exc) or exc.__class__.__name__
        with _PERFORMANCE_CACHE_LOCK:
            cached = _PERFORMANCE_CACHE.get(normalized_url) or {}
            age = _cache_age_seconds(cached, time.monotonic())
            cached["last_error"] = error
            cached["failure_cooldown_until"] = time.monotonic() + PERFORMANCE_FAILURE_COOLDOWN_SECONDS
            _PERFORMANCE_CACHE[normalized_url] = cached
            payload = cached.get("payload")
            if isinstance(payload, dict) and age is not None and age <= PERFORMANCE_STALE_TTL_SECONDS:
                return copy.deepcopy(payload), _performance_metadata(
                    url=normalized_url,
                    source="stale_cache",
                    attempts=PERFORMANCE_FETCH_ATTEMPTS,
                    cache_age_seconds=age,
                    stale=True,
                    error=error,
                )
        raise PerformanceFetchError(
            error,
            metadata=_performance_metadata(
                url=normalized_url,
                source="network",
                attempts=PERFORMANCE_FETCH_ATTEMPTS,
                error=error,
            ),
        ) from exc

    with _PERFORMANCE_CACHE_LOCK:
        success_at = time.monotonic()
        _PERFORMANCE_CACHE[normalized_url] = {
            "expires_at": success_at + PERFORMANCE_CACHE_TTL_SECONDS,
            "last_success_at": success_at,
            "payload": copy.deepcopy(payload),
            "last_error": "",
            "failure_cooldown_until": 0,
        }
    return payload, _performance_metadata(url=normalized_url, source="network", attempts=attempts)


def _fetch_performance(url: str, fetcher=None) -> tuple[dict, Dict[str, Any]]:
    if fetcher is not None:
        normalized_url = str(url or "").strip()
        try:
            payload, attempts = _fetch_payload_with_retries(normalized_url, fetcher)
            return payload, _performance_metadata(url=normalized_url, source="injected", attempts=attempts)
        except Exception as exc:
            error = str(exc) or exc.__class__.__name__
            raise PerformanceFetchError(
                error,
                metadata=_performance_metadata(
                    url=normalized_url,
                    source="injected",
                    attempts=PERFORMANCE_FETCH_ATTEMPTS,
                    error=error,
                ),
            ) from exc
    return _cached_http_json_fetch(url)


def _predictor_id_from_url(url: str) -> Optional[int]:
    match = re.search(r"/predictors/(\d+)(?:/|$)", str(url or ""))
    return int(match.group(1)) if match else None


def _performance_url_from_source(source: Dict[str, Any]) -> str:
    config = source.get("config") if isinstance(source.get("config"), dict) else {}
    fetch = config.get("fetch") if isinstance(config.get("fetch"), dict) else {}
    raw_url = str(fetch.get("performance_url") or "").strip()
    if raw_url:
        return raw_url
    raw_url = str(fetch.get("url") or "").strip()
    if not raw_url:
        raise ValueError("来源未配置 fetch.url")
    predictor_id = _predictor_id_from_url(raw_url)
    parsed = urlparse(raw_url)
    if not predictor_id or not parsed.scheme or not parsed.netloc:
        raise ValueError("无法从来源 URL 解析 AITradingSimulator 方案 ID")
    path = re.sub(r"/api/export/predictors/\d+/signals/?$", f"/api/export/predictors/{predictor_id}/performance", parsed.path)
    if path == parsed.path:
        path = re.sub(r"/public/predictors/\d+/?$", f"/api/export/predictors/{predictor_id}/performance", parsed.path)
    if path == parsed.path:
        path = f"/api/export/predictors/{predictor_id}/performance"
    return urlunparse((parsed.scheme, parsed.netloc, path, "", "", ""))


def _compare(value: float, operator: str, threshold: float) -> bool:
    if operator == "lt":
        return value < threshold
    if operator == "lte":
        return value <= threshold
    if operator == "gt":
        return value > threshold
    if operator == "gte":
        return value >= threshold
    return False


def _match_condition(condition: Dict[str, Any], performance: Dict[str, Any]) -> Optional[dict]:
    metrics = performance.get("metrics") if isinstance(performance.get("metrics"), dict) else {}
    metric_key = str(condition.get("metric") or "")
    metric_payload = metrics.get(metric_key) if isinstance(metrics.get(metric_key), dict) else {}
    condition_type = str(condition.get("type") or "hit_rate").strip() or "hit_rate"
    if condition_type == "always":
        return {**condition, "metric_label": METRIC_LABELS.get(metric_key, metric_key)}
    chase_features = performance.get("chase_features")
    if chase_features is not None:
        from pc28touzhu.domain.rule_lab import match_condition
        features = chase_features.get(metric_key)
        if features is None:
            return None
        value = match_condition(condition, features)["value"]
        if value is not None and _compare(value, condition["operator"], condition["threshold"]):
            result = {**condition, "actual_"+condition_type: value, "metric_label": METRIC_LABELS.get(metric_key, metric_key)}
            if condition_type == "hit_rate":
                window = features["rates"][str(condition["window_size"])]
                result.update(sample_count=window["sample_count"], hit_count=window["hit_count"])
            return result
        return None
    if condition_type in DRAW_CONDITION_TYPES:
        draw_snapshot = performance.get("draw_streak") or {}
        snapshot_key = "absent_metrics" if condition_type == "draw_absence" else "metrics"
        streak = draw_snapshot.get(snapshot_key, {}).get(metric_key, {}).get(condition.get("bet_value"))
        if not streak:
            return None
        operator = str(condition.get("operator") or "")
        if not streak["complete"] and operator in {"lt", "lte"}:
            return None
        if _compare(streak["count"], operator, float(condition.get("threshold") or 0)):
            return {
                **condition,
                "actual_" + condition_type: streak["count"],
                "streak_complete": streak["complete"],
                "draw_issues": list(streak["issues"]),
                "metric_label": METRIC_LABELS.get(metric_key, metric_key),
            }
        return None
    if condition_type in PREDICTION_STREAK_TYPES:
        evidence = {}
        prediction_value = str(condition.get("prediction_value") or "")
        if prediction_value:
            streak = metric_payload.get("direction_streaks", {}).get(prediction_value, {}).get(condition_type)
            if not streak:
                return None
            if not streak["complete"] and condition.get("operator") in {"lt", "lte"}:
                return None
            streak_count = streak["count"]
            evidence = {"streak_complete": streak["complete"], "prediction_issues": list(streak["issues"])}
        else:
            streaks = metric_payload.get("streaks") if isinstance(metric_payload.get("streaks"), dict) else {}
            streak_count = prediction_streak_count(streaks.get("current_" + condition_type))
        if streak_count is None:
            return None
        if _compare(float(streak_count), str(condition.get("operator") or ""), float(condition.get("threshold") or 0)):
            return {
                **condition,
                "actual_" + condition_type: streak_count,
                **evidence,
                "metric_label": METRIC_LABELS.get(metric_key, metric_key),
            }
        return None

    window_key = str(condition.get("window") or "recent_100").strip() or "recent_100"
    recent_stats = metric_payload.get(window_key) if isinstance(metric_payload.get(window_key), dict) else {}
    hit_rate = recent_stats.get("hit_rate")
    sample_count = int(recent_stats.get("sample_count") or 0)
    if hit_rate is None or sample_count < int(condition.get("min_sample_count") or 1):
        return None
    rate = float(hit_rate)
    if _compare(rate, str(condition.get("operator") or ""), float(condition.get("threshold") or 0)):
        return {
            **condition,
            "actual_hit_rate": rate,
            "sample_count": sample_count,
            "hit_count": int(recent_stats.get("hit_count") or 0),
            "metric_label": METRIC_LABELS.get(metric_key, metric_key),
        }
    return None


def _matched_conditions(conditions: list[dict], performance: Dict[str, Any]) -> list[dict]:
    matched = []
    for condition in conditions or []:
        item = _match_condition(condition, performance)
        if item is not None:
            matched.append(item)
    return matched


def _match_guard_group(group: Dict[str, Any], performance: Dict[str, Any], primary_metric: str) -> Optional[dict]:
    conditions = group.get("conditions") if isinstance(group.get("conditions"), list) else []
    same_metric_conditions = [
        condition for condition in conditions
        if str(condition.get("metric") or "").strip() == primary_metric
    ]
    active_conditions = same_metric_conditions or conditions
    matched_conditions = _matched_conditions(active_conditions, performance)
    if not matched_conditions:
        return None
    return {
        "name": str(group.get("name") or ""),
        "matched_conditions": matched_conditions,
        "uses_same_metric": bool(same_metric_conditions),
        "active_metric": primary_metric if same_metric_conditions else "",
    }


def _resolve_trigger_match(rule: Dict[str, Any], performance: Dict[str, Any]) -> Optional[dict]:
    primary_matches = _matched_conditions(rule.get("conditions") or [], performance)
    if not primary_matches:
        return None
    guard_groups = rule.get("guard_groups") if isinstance(rule.get("guard_groups"), list) else []
    successful_paths = []
    for primary_condition in primary_matches:
        guard_matches = []
        primary_metric = str(primary_condition.get("metric") or "").strip()
        matched_conditions = [
            condition for condition in primary_matches
            if str(condition.get("metric") or "").strip() == primary_metric
        ]
        is_success = True
        for group in guard_groups:
            guard_match = _match_guard_group(group, performance, primary_metric)
            if guard_match is None:
                is_success = False
                break
            guard_matches.append(guard_match)
            matched_conditions.extend(guard_match.get("matched_conditions") or [])
        if is_success:
            successful_paths.append(
                {
                    "primary_condition": primary_condition,
                    "guard_matches": guard_matches,
                    "matched_conditions": matched_conditions,
                }
            )
    if not successful_paths:
        return None
    selected_path = successful_paths[0]
    distinct_metrics = {
        str((path.get("primary_condition") or {}).get("metric") or "").strip()
        for path in successful_paths
        if str((path.get("primary_condition") or {}).get("metric") or "").strip() in ALLOWED_METRICS
    }
    return {
        "primary_matches": primary_matches,
        "successful_paths": successful_paths,
        "successful_primary_conditions": [
            dict(path.get("primary_condition") or {})
            for path in successful_paths
        ],
        "selected_path": selected_path,
        "matched_conditions": list(selected_path.get("matched_conditions") or []),
        "primary_condition": dict(selected_path.get("primary_condition") or {}),
        "guard_matches": list(selected_path.get("guard_matches") or []),
        "distinct_metrics": distinct_metrics,
    }


def _has_multiple_matched_metrics(matched_conditions: list[dict]) -> bool:
    metrics = {
        str(condition.get("metric") or "").strip()
        for condition in matched_conditions
        if str(condition.get("metric") or "").strip() in ALLOWED_METRICS
    }
    return len(metrics) >= 2


def _has_multiple_trigger_metrics(trigger_match: Dict[str, Any]) -> bool:
    metrics = trigger_match.get("distinct_metrics")
    if isinstance(metrics, set):
        return len(metrics) >= 2
    return _has_multiple_matched_metrics(trigger_match.get("matched_conditions") or [])


def _resolve_target_metric(rule: Dict[str, Any], matched_conditions: list[dict]) -> Optional[str]:
    action = rule.get("action") if isinstance(rule.get("action"), dict) else {}
    play_filter_action = str(action.get("play_filter_action") or "keep").strip() or "keep"
    if play_filter_action == "keep":
        return None
    if play_filter_action == "fixed_metric":
        fixed_metric = str(action.get("fixed_metric") or "").strip()
        return fixed_metric if fixed_metric in ALLOWED_METRICS else None
    if not matched_conditions:
        return None
    metric = str(matched_conditions[0].get("metric") or "").strip()
    return metric if metric in ALLOWED_METRICS else None


def _apply_subscription_play_filter(
    repository: Any,
    *,
    rule: Dict[str, Any],
    subscription: Dict[str, Any],
    matched_conditions: list[dict],
) -> Optional[dict]:
    target_metric = _resolve_target_metric(rule, matched_conditions)
    if target_metric is None:
        return None
    current = repository.get_subscription(int(subscription["id"]))
    if not current:
        raise ValueError("subscription_id 对应的订阅不存在")
    strategy = upgrade_subscription_strategy(current.get("strategy_v2") or current.get("strategy"))
    previous_play_filter = dict(strategy.get("play_filter") or {})
    next_play_filter = {
        "mode": "selected",
        "selected_keys": list(PLAY_FILTER_KEYS_BY_METRIC[target_metric]),
    }
    strategy["play_filter"] = next_play_filter
    updated = repository.update_subscription_record(
        subscription_id=int(subscription["id"]),
        user_id=int(rule["user_id"]),
        source_id=int(current["source_id"]),
        strategy=strategy,
        status=str(current.get("status") or "active"),
    )
    if not updated:
        raise ValueError("subscription_id 对应的订阅不存在")
    return {
        "target_metric": target_metric,
        "target_metric_label": METRIC_LABELS.get(target_metric, target_metric),
        "previous_play_filter": previous_play_filter,
        "next_play_filter": next_play_filter,
    }


def _issue_distance(current_issue: str, previous_issue: str) -> Optional[int]:
    try:
        return int(str(current_issue)) - int(str(previous_issue))
    except (TypeError, ValueError):
        return None


def _is_in_cooldown(repository: Any, rule: Dict[str, Any], subscription_id: int, latest_issue_no: str) -> bool:
    cooldown_issues = int(rule.get("cooldown_issues") or 0)
    if cooldown_issues <= 0:
        return False
    last_event = repository.get_latest_auto_trigger_event(rule_id=int(rule["id"]), subscription_id=subscription_id)
    if not last_event:
        return False
    distance = _issue_distance(latest_issue_no, str(last_event.get("latest_issue_no") or ""))
    if distance is None:
        return str(latest_issue_no or "") == str(last_event.get("latest_issue_no") or "")
    return distance < cooldown_issues


def _chase_route_can_open(repository, rule, subscription, route, dispatch_gate, feature_issue):
    subscription_id = int(subscription["id"])
    if not route.get("staking_policy", {}).get("chase"):
        return not _is_in_cooldown(repository, rule, subscription_id, feature_issue)
    financial = repository.get_auto_trigger_route_subscription_financial_state(
        route_id=int(route["id"]), subscription_id=subscription_id, user_id=int(rule["user_id"]))
    if financial.get("threshold_status") == "chase_exhausted":
        return False
    last = repository.get_latest_chase_round(
        route_id=int(route["id"]), subscription_id=subscription_id, user_id=int(rule["user_id"]))
    if not last:
        return True
    if last["status"] == "active" or last["end_reason"] in {"insufficient_base", "insufficient_next_stake"}:
        return False
    evidence_distance = _issue_distance(feature_issue, last["last_issue_no"])
    start_distance = _issue_distance(dispatch_gate["signal_issue_no"], last["started_issue_no"])
    return (evidence_distance is not None and evidence_distance > 0 and start_distance is not None
            and start_distance >= int(rule.get("cooldown_issues") or 0))


def _record_event(
    repository: Any,
    *,
    rule: Dict[str, Any],
    subscription: Dict[str, Any],
    performance: Optional[Dict[str, Any]],
    status: str,
    reason: str,
    matched_conditions: Optional[list[dict]] = None,
    trigger_match: Optional[dict] = None,
    dispatch_result: Optional[dict] = None,
    dispatch_gate: Optional[dict] = None,
    play_filter_result: Optional[dict] = None,
    restart_state: Optional[dict] = None,
    performance_fetch: Optional[dict] = None,
    stat_date: Optional[str] = None,
    latest_issue_no: Optional[str] = None,
    schedule_snapshot: Optional[dict] = None,
) -> Dict[str, Any]:
    if status in {'skipped','failed'} and hasattr(repository,'_connect') and rule.get('_observation_now'):
        from pc28touzhu.services.execution_observation import record_rule_candidate,observe_repository
        observe_repository(repository,record_rule_candidate,rule=rule,subscription=subscription,performance=performance,
            reason=reason,now=rule['_observation_now'],draw_clock=rule.get('_observation_clock'))
    source = subscription.get("source") if isinstance(subscription.get("source"), dict) else {}
    latest_issue_no = str(
        latest_issue_no if latest_issue_no is not None else (performance or {}).get("latest_settled_issue") or ""
    )
    predictor_id = None
    try:
        predictor_id = _predictor_id_from_url(_performance_url_from_source(source)) if source else None
    except Exception:
        predictor_id = None
    snapshot = {
        "rule_name": rule.get("name"),
        "source_name": source.get("name"),
        "performance": performance or {},
    }
    if trigger_match is not None:
        snapshot["matched_primary_condition"] = trigger_match.get("primary_condition") or {}
        snapshot["matched_guard_groups"] = trigger_match.get("guard_matches") or []
        snapshot["successful_path_count"] = len(trigger_match.get("successful_paths") or [])
    if dispatch_result is not None:
        snapshot["dispatch_result"] = dispatch_result
    if dispatch_gate is not None:
        snapshot["dispatch_gate"] = dispatch_gate
    if play_filter_result is not None:
        snapshot["play_filter_result"] = play_filter_result
    if restart_state is not None:
        snapshot["restart_state"] = restart_state
    if performance_fetch is not None:
        snapshot["performance_fetch"] = performance_fetch
    if stat_date is not None:
        snapshot["stat_date"] = str(stat_date)
    if isinstance(schedule_snapshot, dict):
        snapshot.update(schedule_snapshot)
    if status in {"skipped", "failed"}:
        latest_event = repository.get_latest_auto_trigger_event(
            rule_id=int(rule["id"]),
            subscription_id=int(subscription["id"]),
            status=status,
        )
        same_schedule_identity = False
        if isinstance(schedule_snapshot, dict):
            previous_snapshot = latest_event.get("snapshot") if isinstance(latest_event, dict) and isinstance(latest_event.get("snapshot"), dict) else {}
            same_schedule_identity = (
                str(previous_snapshot.get("stat_date") or "") == str(schedule_snapshot.get("stat_date") or "")
                and str(previous_snapshot.get("window_id") or "") == str(schedule_snapshot.get("window_id") or "")
            )
        if (
            latest_event
            and str(latest_event.get("reason") or "") == str(reason or "")
            and (same_schedule_identity or str(latest_event.get("latest_issue_no") or "") == latest_issue_no)
            and str(latest_event.get("created_at") or "") >= _event_retention_cutoffs()[status]
        ):
            previous_snapshot = latest_event.get("snapshot") if isinstance(latest_event.get("snapshot"), dict) else {}
            dedupe_keys = {"stat_date", "window_id"}
            if not isinstance(schedule_snapshot, dict) or all(
                previous_snapshot.get(key) == schedule_snapshot.get(key)
                for key in dedupe_keys
                if key in schedule_snapshot
            ):
                return latest_event
    return repository.record_auto_trigger_event(
        rule_id=int(rule["id"]),
        user_id=int(rule["user_id"]),
        subscription_id=int(subscription["id"]),
        source_id=int(subscription["source_id"]),
        predictor_id=predictor_id,
        latest_issue_no=latest_issue_no,
        status=status,
        reason=reason,
        matched_conditions=matched_conditions or [],
        snapshot=snapshot,
    )


def _condition_dispatch_gate(
    repository: Any,
    *,
    rule: Dict[str, Any],
    subscription: Dict[str, Any],
    latest_settled_issue_no: str,
    matched_conditions: Optional[list[dict]] = None,
    action: Optional[dict] = None,
    draw_clock: Optional[Dict[str, Any]] = None,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """条件规则在提交开轮前，先判定“最新 ready 信号”当前是否仍可投注。

    信号源逐期发布预测，发布时刻与开奖结算存在竞速（实测可晚 2~5 秒）：条件命中瞬间，
    最新 ready 信号往往还是刚结算的那一期，封盘闸判定目标期已开奖（issue_already_drawn）。
    此时若照常建轮、记 triggered 并进入冷却，本轮触发就被白白烧掉，轮次也成了永远不派
    单的空壳（会在“在跑轮次”里一直挂着）。这里与 dispatch_signal 用同一把闸预先判定；
    判定不可投就记 skipped 跳过本轮，由下个周期（30s）拿到新信号后重试。无时钟时沿用
    与派单一致的 fail-open 行为，不额外收紧。
    """
    if not bool((action or {}).get("dispatch_latest_signal", True)):
        return {"allowed": True, "reason": "dispatch_disabled"}
    signal_bet_type = _signal_bet_type_for_auto_trigger_context(
        {
            "rule_action": action or {},
            "matched_conditions": matched_conditions or [],
        }
    )
    bet_types = [signal_bet_type] if signal_bet_type else _signal_bet_types_for_subscription_on_rule(
        repository, subscription, rule,
    )
    signal = _pick_signal_for_subscription_on_rule(
        repository, subscription=subscription, rule=rule, bet_types=bet_types, draw_clock=draw_clock, now=now,
    )
    if not signal:
        return {
            "allowed": False,
            "reason": "signal_not_found",
            "bet_type": (bet_types[0] if bet_types else "") or signal_bet_type or "",
            "bet_types": bet_types,
            "latest_settled_issue_no": str(latest_settled_issue_no or ""),
        }
    if rule.get("trigger_mode") == "condition_schedule":
        time_gate = _scheduled_signal_gate(rule, signal, now=now, draw_clock=draw_clock)
        if not time_gate["allowed"]:
            return time_gate
    if rule.get('daily_risk_control',{}).get('execution_contract_version')==2:
        routes=[route for route in rule.get('routes',[]) if route.get('status')=='active'] or [None]
        checks=[repository.execution_admission(user_id=int(rule['user_id']),rule_id=int(rule['id']),
            subscription_id=int(subscription['id']),route_id=int(route['id']) if route else 0,
            issue_no=str(signal['issue_no']),decision_at=now or datetime.now(timezone.utc)) for route in routes]
        if not any(check['allowed'] for check in checks):return checks[0]
    verdict = evaluate_pc28_issue_dispatch_window(
        issue_no=str(signal.get("issue_no") or ""),
        draw_clock=draw_clock,
        now=now,
    )
    return {
        "allowed": bool(verdict.get("allowed", True)),
        "reason": str(verdict.get("reason") or "ok"),
        "signal_id": int(signal["id"]) if signal.get("id") is not None else None,
        "signal_issue_no": str(signal.get("issue_no") or ""),
        "latest_settled_issue_no": str(latest_settled_issue_no or ""),
        "bet_type": signal_bet_type or "",
        "issue_window": verdict,
    }


def _dispatch_latest_signal_if_available(
    repository: Any,
    *,
    subscription: Dict[str, Any],
    latest_settled_issue_no: str,
    auto_trigger_context: Optional[Dict[str, Any]] = None,
    draw_clock: Optional[Dict[str, Any]] = None,
    rule: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    context = auto_trigger_context if isinstance(auto_trigger_context, dict) else {}
    signal_bet_type = _signal_bet_type_for_auto_trigger_context(context)
    bet_types = [signal_bet_type] if signal_bet_type else _signal_bet_types_for_subscription_on_rule(
        repository, subscription, rule if isinstance(rule, dict) else {"routes": context.get("routes") or [], "action": context.get("rule_action") or {}},
    )
    signal = _pick_signal_for_subscription_on_rule(
        repository, subscription=subscription, rule=rule if isinstance(rule, dict) else {}, bet_types=bet_types, draw_clock=draw_clock,
    )
    if not signal:
        return {
            "skipped": True,
            "reason": "latest_signal_not_found",
            "bet_type": (bet_types[0] if bet_types else "") or signal_bet_type or "",
            "bet_types": bet_types,
            "created_count": 0,
        }
    signal_issue_no = str(signal.get("issue_no") or "")
    distance = _issue_distance(signal_issue_no, latest_settled_issue_no)
    if distance is None:
        should_skip = signal_issue_no != str(latest_settled_issue_no or "")
    else:
        should_skip = distance < 0
    if should_skip:
        return {
            "skipped": True,
            "reason": "latest_signal_not_newer_than_performance",
            "signal_issue_no": signal_issue_no,
            "latest_settled_issue_no": str(latest_settled_issue_no or ""),
            "created_count": 0,
        }
    return dispatch_signal(
        repository,
        int(signal["id"]),
        subscription_id=int(subscription["id"]),
        auto_trigger_context=auto_trigger_context,
        draw_clock=draw_clock,
    )


def _signal_bet_type_for_auto_trigger_context(auto_trigger_context: Optional[Dict[str, Any]]) -> Optional[str]:
    context = auto_trigger_context if isinstance(auto_trigger_context, dict) else {}
    rule_action = context.get("rule_action") if isinstance(context.get("rule_action"), dict) else {}
    play_filter_action = str(rule_action.get("play_filter_action") or "keep").strip() or "keep"
    if play_filter_action == "fixed_metric":
        fixed_metric = str(rule_action.get("fixed_metric") or "").strip()
        return fixed_metric if fixed_metric in ALLOWED_METRICS else None
    if play_filter_action != "matched_metric":
        return None
    matched_conditions = context.get("matched_conditions") if isinstance(context.get("matched_conditions"), list) else []
    if not matched_conditions:
        return None
    metric = str((matched_conditions[0] or {}).get("metric") or "").strip()
    return metric if metric in ALLOWED_METRICS else None


def _signal_bet_type_for_subscription_strategy(subscription: Dict[str, Any]) -> Optional[str]:
    """订阅玩法筛选恰好收敛到单一玩法时，按该玩法选信号。

    信号源普遍一期同时发布大小/单双/组合三种信号；“保持原玩法”若不看玩法筛选直接取
    最新一条，会把组合信号喂给只收单双的路由，派单侧永远对不上。这里仅在筛选唯一时
    收窄选型，混合玩法（如大小+单双并存）仍取最新信号、交由派单侧按玩法兜底换选。
    """
    strategy = (
        subscription.get("strategy_v2")
        if isinstance(subscription.get("strategy_v2"), dict)
        else (subscription.get("strategy") if isinstance(subscription.get("strategy"), dict) else {})
    )
    play_filter = strategy.get("play_filter") if isinstance(strategy.get("play_filter"), dict) else {}
    if str(play_filter.get("mode") or "all").strip() != "selected":
        return None
    selected_keys = play_filter.get("selected_keys") if isinstance(play_filter.get("selected_keys"), list) else []
    metrics = {
        str(key or "").split(":", 1)[0].strip()
        for key in selected_keys
        if isinstance(key, str) and str(key).strip() in PLAY_FILTER_KEYS_BY_METRIC
    }
    if len(metrics) != 1:
        return None
    metric = next(iter(metrics))
    return metric if metric in ALLOWED_METRICS else None


def _signal_bet_type_for_route_play_filter(route: Dict[str, Any]) -> Optional[str]:
    """路由固定玩法时返回该玩法；继承/命中/保持与空配置不收窄选型。"""
    play_filter = route.get("play_filter") if isinstance(route.get("play_filter"), dict) else {}
    if str(route.get("play_filter_mode") or "inherit").strip() != "fixed_metric":
        return None
    fixed_metric = str(play_filter.get("fixed_metric") or "").strip()
    return fixed_metric if fixed_metric in ALLOWED_METRICS else None


def _signal_bet_types_for_subscription_on_rule(
    repository: Any,
    subscription: Dict[str, Any],
    rule: Dict[str, Any],
) -> list[str]:
    """触发选信号的玩法候选：固定玩法优先，其次订阅玩法筛选，最后放行全部玩法。

    顺序即优先级：路由/规则的显式玩法切换最贴近用户意图；订阅自身筛选次之。
    全空时返回 ["" ]（等价于不限玩法取最新），保持旧行为。
    """
    action = rule.get("action") if isinstance(rule.get("action"), dict) else {}
    explicit = _signal_bet_type_for_auto_trigger_context({"rule_action": action})
    if explicit:
        return [explicit]
    route_candidates: list[str] = []
    for route in rule.get("routes") or []:
        if not isinstance(route, dict) or str(route.get("status") or "active") != "active":
            continue
        route_bet_type = _signal_bet_type_for_route_play_filter(route)
        if route_bet_type and route_bet_type not in route_candidates:
            route_candidates.append(route_bet_type)
    if len(route_candidates) == 1:
        return route_candidates
    if route_candidates:
        # 多个路由要求不同玩法时无法单选：取最新信号，交给派单侧逐路由换选。
        return [""]
    subscription_bet_type = _signal_bet_type_for_subscription_strategy(subscription)
    if subscription_bet_type:
        return [subscription_bet_type]
    return [""]


def _pick_signal_for_subscription_on_rule(
    repository: Any,
    *,
    subscription: Dict[str, Any],
    rule: Dict[str, Any],
    bet_types: Optional[list[str]] = None,
    draw_clock: Optional[dict] = None,
    now: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """按玩法候选依次取最新 ready 信号，取玩法最优且期号最新的那条。

    候选玩法在同一期各发一条的信号源上等价于“按玩法过滤后取最新”；
    无候选时退化为旧行为（不限玩法取最新）。
    """
    candidates = [str(item or "").strip() for item in (bet_types if bet_types is not None else [""])]
    if not candidates:
        return None
    source = subscription.get("source")
    if trusted_issue_enabled() and not source:
        source = repository.get_source(int(subscription["source_id"]))
    issue_no = trusted_target_issue(draw_clock, now=now) if guarded_source(source) else None
    if issue_no == "":
        return None
    best: Optional[Dict[str, Any]] = None
    best_key: Optional[tuple[int, int]] = None
    for bet_type in candidates:
        signal = repository.get_latest_ready_signal_for_source(
            source_id=int(subscription["source_id"]),
            bet_type=bet_type or None,
            **({"issue_no": issue_no} if issue_no is not None else {}),
        )
        if not signal:
            continue
        try:
            key = (int(str(signal.get("issue_no") or "0") or 0), int(signal.get("id") or 0))
        except (TypeError, ValueError):
            key = (0, int(signal.get("id") or 0))
        if best_key is None or key > best_key:
            best, best_key = signal, key
    return best


def _is_rule_day_stopped(repository: Any, rule: Dict[str, Any], *, stat_date: str) -> Dict[str, Any]:
    daily_risk_control = rule.get("daily_risk_control") if isinstance(rule.get("daily_risk_control"), dict) else {}
    if daily_risk_control.get('execution_contract_version')==2:
        from pc28touzhu.domain.execution_risk import daily_stop_reason
        stat=repository.get_auto_trigger_risk_day(rule_id=int(rule['id']),user_id=int(rule['user_id']),stat_date=stat_date)
        reason=daily_stop_reason(daily_risk_control,net_cents=stat['financial_net_cents'],hit_count=stat['hit_count'],miss_count=stat['miss_count'],
            financial_hit_count=stat['financial_hit_count'],financial_miss_count=stat['financial_miss_count'],
            settled_count=stat['financial_settled_count'],stopped_reason=stat['stopped_reason'])
        return {'stopped':bool(reason),'stat':stat,'reason':reason}
    # 当日 stopped 标记优先于风控开关：过关玩法收工、日风控止盈止损都落这个标记，
    # 关掉风控开关的规则同样要被挡住，否则定时窗口 / 条件命中还会新开一轮。
    stat = repository.get_auto_trigger_rule_daily_stat(
        rule_id=int(rule["id"]),
        user_id=int(rule["user_id"]),
        stat_date=stat_date,
    )
    if str(stat.get("status") or "") == "stopped":
        return {"stopped": True, "stat": stat}
    if not bool(daily_risk_control.get("enabled")):
        return {"stopped": False, "stat": stat}
    # 只读兜底：结算钩子尚未落下 stopped 标记（如当天中途才开启熔断/调低阈值）时，
    # 触发评估这一刻也按当日账本实时判定，不达标即视为当日已停止。
    if hit_rate_gate_stop_reason(
        daily_risk_control,
        hit_count=stat.get("hit_count"),
        miss_count=stat.get("miss_count"),
        **_gate_financial_counts(repository, daily_risk_control, rule_id=int(rule["id"]),
            user_id=int(rule["user_id"]), stat_date=stat_date),
    ):
        return {"stopped": True, "stat": stat, "reason": "daily_hit_rate_low"}
    return {"stopped": False, "stat": stat}


def _schedule_now(now: Optional[datetime], timezone_name: str) -> datetime:
    tz = _schedule_timezone(timezone_name)
    reference = now or datetime.now(timezone.utc)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=timezone.utc)
    return reference.astimezone(tz)


def _schedule_window(schedule: Dict[str, Any], local_now: datetime) -> tuple[Optional[dict], str]:
    weekdays = set(schedule.get("weekdays") or [])
    day_name = local_now.strftime("%a")
    if day_name not in weekdays:
        return None, "schedule_weekday_blocked"
    current_hm = local_now.strftime("%H:%M")
    windows = schedule.get("windows") or []
    for window in windows:
        if str(window.get("start") or "") <= current_hm < str(window.get("end") or ""):
            return window, ""
    return None, "outside_schedule_window"


def _rule_time_gate(rule: Dict[str, Any], *, now: Optional[datetime] = None) -> dict:
    """时间只限制开新轮；开始时间包含，结束时间不包含。"""
    if rule.get("trigger_mode") not in {"schedule", "condition_schedule"}:
        return {"allowed": True, "reason": ""}
    schedule = _normalize_schedule(rule.get("schedule") or {})
    local_now = _schedule_now(now, schedule["timezone"])
    window, reason = _schedule_window(schedule, local_now)
    start_at = _schedule_window_start_at(window, local_now)
    return {
        "allowed": not reason, "reason": reason,
        "stat_date": local_now.strftime("%Y-%m-%d"),
        "window_id": str((window or {}).get("id") or ""),
        "window_start_at": start_at.isoformat() if start_at else "",
    }


def _scheduled_signal_gate(rule: Dict[str, Any], signal: dict, *, now: Optional[datetime] = None, draw_clock: Optional[dict] = None) -> dict:
    gate = _rule_time_gate(rule, now=now)
    if not gate["allowed"]:
        return gate
    schedule = _normalize_schedule(rule.get("schedule") or {})
    local_now = _schedule_now(now, schedule["timezone"])
    published = _parse_signal_published_at(signal)
    if published is None or (not schedule['allow_pre_window_signal'] and published < datetime.fromisoformat(gate["window_start_at"])):
        return {**gate, "allowed": False, "reason": "schedule_signal_before_window"}
    age = _schedule_signal_age_seconds(signal, local_now)
    if age is None or age > schedule["signal_max_age_seconds"]:
        return {**gate, "allowed": False, "reason": "schedule_signal_stale"}
    if schedule['allow_pre_window_signal']:
        # 放宽发布时间不能放宽封盘边界；缺少可靠开奖时钟时等待下一次检查。
        if not draw_clock or draw_clock.get('stale'):
            return {**gate, 'allowed':False, 'reason':'draw_clock_unavailable'}
        verdict = evaluate_pc28_issue_dispatch_window(issue_no=signal.get('issue_no'), draw_clock=draw_clock, now=now)
        if verdict.get('reason') != 'ok':
            return {**gate, 'allowed':False, 'reason':verdict.get('reason') if not verdict['allowed'] else 'draw_clock_unavailable'}
    return {**gate, 'allow_pre_window_signal':schedule['allow_pre_window_signal'],
            'signal_age_seconds':age, 'signal_published_at':published.isoformat()}



def _parse_signal_published_at(signal: Dict[str, Any]) -> Optional[datetime]:
    value = str((signal or {}).get("published_at") or "").strip()
    if not value:
        return None
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    try:
        published = datetime.fromisoformat(value)
    except ValueError:
        return None
    if published.tzinfo is None:
        published = published.replace(tzinfo=timezone.utc)
    return published.astimezone(timezone.utc)


def _schedule_window_start_at(window: Optional[Dict[str, Any]], local_now: datetime) -> Optional[datetime]:
    start_text = str((window or {}).get("start") or "").strip()
    if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", start_text):
        return None
    hour, minute = (int(part) for part in start_text.split(":"))
    return local_now.replace(hour=hour, minute=minute, second=0, microsecond=0)


def _schedule_signal_age_seconds(signal: Dict[str, Any], now: datetime) -> Optional[int]:
    published = _parse_signal_published_at(signal)
    if published is None:
        return None
    age = int((now.astimezone(timezone.utc) - published).total_seconds())
    return max(0, age)


def _schedule_previous_active_run(
    repository: Any,
    *,
    rule: Dict[str, Any],
    subscription: Dict[str, Any],
    stat_date: str,
    window_id: str = "",
) -> Optional[dict]:
    if hasattr(repository, "reconcile_auto_trigger_rule_subscription_runs"):
        repository.reconcile_auto_trigger_rule_subscription_runs(
            rule_id=int(rule["id"]),
            user_id=int(rule["user_id"]),
            subscription_id=int(subscription["id"]),
        )
    if hasattr(repository, "get_latest_auto_trigger_rule_run_for_rule_subscription"):
        latest = repository.get_latest_auto_trigger_rule_run_for_rule_subscription(
            rule_id=int(rule["id"]), subscription_id=int(subscription["id"]), user_id=int(rule["user_id"]),
        )
    elif hasattr(repository, "get_latest_auto_trigger_rule_run_for_subscription"):
        latest = repository.get_latest_auto_trigger_rule_run_for_subscription(
            subscription_id=int(subscription["id"]), user_id=int(rule["user_id"]),
        )
    else:
        return None
    # 开轮次数归属于启动日。跨日旧轮只在仍运行时阻止重叠，不消耗今天的新开轮额度。
    # 同日其它窗口开的轮次仍在运行时同样阻止：上一轮没跑到停止条件，后面的窗口
    # 再开一轮与继续跑旧轮没有区别，等旧轮结束后的窗口才会开新一轮。
    if latest and str(latest.get("status") or "") == "active":
        if str(latest.get("stat_date") or "") != str(stat_date):
            return latest
        if window_id and str(latest.get("window_id") or "") != str(window_id):
            return latest
    return None


def _active_route_cycle_context(
    repository: Any,
    *,
    route_id: int,
    subscription: Dict[str, Any],
    user_id: int,
    fallback_stat_date: str,
    timezone_name: str,
) -> Dict[str, Any]:
    active_run = None
    if hasattr(repository, "get_active_auto_trigger_route_subscription_runtime_run"):
        active_run = repository.get_active_auto_trigger_route_subscription_runtime_run(
            route_id=route_id,
            subscription_id=int(subscription["id"]),
            user_id=int(user_id),
        )
    started_stat_date = _stat_date_from_iso(
        (active_run or {}).get("started_at"),
        timezone_name=timezone_name,
    )
    return {
        "stat_date": started_stat_date or str(fallback_stat_date or "").strip(),
        "active_run": active_run,
    }


def _active_routes_for_subscription(
    repository: Any,
    *,
    rule: Dict[str, Any],
    subscription: Dict[str, Any],
    stat_date: str,
) -> tuple[list[dict], list[dict]]:
    active_routes = []
    skipped_routes = []
    daily_risk_control = rule.get("daily_risk_control") if isinstance(rule.get("daily_risk_control"), dict) else {}
    timezone_name = str(daily_risk_control.get("timezone") or "Asia/Shanghai")
    for route in rule.get("routes") or []:
        route_id = int(route.get("id") or 0)
        if route_id <= 0:
            continue
        if str(route.get("status") or "active") != "active":
            skipped_routes.append({"route_id": route_id, "reason": "route_not_active"})
            continue
        if str(route.get("target_status") or "active") != "active":
            skipped_routes.append({"route_id": route_id, "reason": "target_not_active"})
            continue
        cycle_context = _active_route_cycle_context(
            repository,
            route_id=route_id,
            subscription=subscription,
            user_id=int(rule["user_id"]),
            fallback_stat_date=stat_date,
            timezone_name=timezone_name,
        )
        route_stat_date = str(cycle_context.get("stat_date") or stat_date)
        v2=daily_risk_control.get('execution_contract_version')==2
        stat = repository.get_auto_trigger_route_daily_stat(
            route_id=route_id,
            user_id=int(rule["user_id"]),
            stat_date=stat_date if v2 else route_stat_date,
            **({'contract_version':2} if v2 else {}),
        )
        if str(stat.get("status") or "") == "stopped":
            skipped_routes.append(
                {"route_id": route_id, "reason": "route_daily_risk_stopped", "stat_date": route_stat_date, "stat": stat}
            )
            continue
        # 触发前兜底：路由当日账本已跌破熔断但尚未落标记（当天中途才开启/调阈值）时当场收口。
        if not v2 and hasattr(repository, "mark_auto_trigger_route_day_stopped_if_hit_rate_low"):
            repository.mark_auto_trigger_route_day_stopped_if_hit_rate_low(
                route_id=route_id, user_id=int(rule["user_id"]), stat_date=route_stat_date,
            )
            stat = repository.get_auto_trigger_route_daily_stat(
                route_id=route_id,
                user_id=int(rule["user_id"]),
                stat_date=route_stat_date,
            )
            if str(stat.get("status") or "") == "stopped":
                skipped_routes.append(
                    {"route_id": route_id, "reason": "route_daily_risk_stopped", "stat_date": route_stat_date, "stat": stat}
                )
                continue
        open_state = repository.auto_trigger_route_has_open_run(
            route_id=route_id,
            subscription_id=int(subscription["id"]),
            user_id=int(rule["user_id"]),
        )
        if open_state.get("has_open_run") or (v2 and cycle_context.get("active_run")):
            skipped_routes.append(
                {
                    "route_id": route_id,
                    "reason": "route_has_open_run",
                    "stat_date": route_stat_date,
                    "open_state": open_state,
                }
            )
            continue
        active_run = cycle_context.get("active_run")
        active_routes.append(
            {
                **route,
                "_auto_trigger_stat_date": route_stat_date,
                "_active_runtime_run_id": (
                    int(active_run["id"])
                    if isinstance(active_run, dict) and active_run.get("id")
                    else None
                ),
            }
        )
    return active_routes, skipped_routes


def _route_skip_reason(skipped_routes: list[dict]) -> str:
    reasons = {
        str(route.get("reason") or "").strip()
        for route in skipped_routes
        if isinstance(route, dict) and str(route.get("reason") or "").strip()
    }
    if len(reasons) == 1:
        reason = next(iter(reasons))
        if reason in {
            "route_has_open_run",
            "route_daily_risk_stopped",
            "route_subscription_risk_stopped",
            "route_not_active",
            "target_not_active",
        }:
            return reason
    return "no_active_route"


def _subscription_threshold_status(subscription: Dict[str, Any]) -> str:
    financial = subscription.get("financial") if isinstance(subscription.get("financial"), dict) else {}
    return str(financial.get("threshold_status") or "").strip()


def _subscription_restart_state(subscription: Dict[str, Any]) -> Dict[str, Any]:
    subscription_status = str(subscription.get("status") or "").strip()
    threshold_status = _subscription_threshold_status(subscription)
    threshold_reached = threshold_status in {"profit_target_hit", "loss_limit_hit"}
    # 自动触发"开新一轮"的语义：判定订阅是否处于"可被规则接管"的总状态。
    # 真正"是否当前轮次还在跑"由 subscription_has_open_run 负责拦截（含 active 的 runtime_run 检查），
    # 这里只过滤明显不能重启的：archived / paused 等非 active/standby，且未达阈值的情形。
    can_restart = subscription_status in {"active", "standby"} or threshold_reached
    return {
        "subscription_status": subscription_status,
        "threshold_status": threshold_status,
        "threshold_reached": threshold_reached,
        "can_restart": can_restart,
    }


def _can_restart_subscription_cycle(subscription: Dict[str, Any]) -> bool:
    return bool(_subscription_restart_state(subscription).get("can_restart"))


def evaluate_scheduled_auto_trigger_rule(
    repository: Any,
    rule: Dict[str, Any],
    *,
    now: Optional[datetime] = None,
    draw_clock: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    if hasattr(repository,'execution_trial_verdict'):
        trial=repository.execution_trial_verdict(user_id=int(rule['user_id']),rule_id=int(rule['id']),now=now)
        if not trial['allowed']:return dict(rule_id=int(rule['id']),reason=trial['reason'],
            summary=dict(checked_count=1,triggered_count=0,skipped_count=1,failed_count=0),events=[])
    transaction = repository.transaction() if hasattr(repository, "transaction") else nullcontext(repository)
    with transaction as unit:
        return _evaluate_scheduled_auto_trigger_rule(unit, rule, now=now, draw_clock=draw_clock)


def _evaluate_scheduled_auto_trigger_rule(
    repository: Any, rule: Dict[str, Any], *,
    now: Optional[datetime] = None, draw_clock: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    schedule = _normalize_schedule(rule.get("schedule") or {})
    local_now = _schedule_now(now, schedule["timezone"])
    stat_date = local_now.strftime("%Y-%m-%d")
    window, schedule_reason = _schedule_window(schedule, local_now)
    window_id = str((window or {}).get("id") or "")
    schedule_snapshot = {
        "stat_date": stat_date,
        "window_id": window_id,
        "local_time": local_now.strftime("%H:%M:%S"),
    }
    subscription_ids = rule.get("subscription_ids") if rule.get("scope_mode") == "selected_subscriptions" else None
    subscriptions = repository.list_auto_trigger_candidate_subscriptions(
        user_id=int(rule["user_id"]),
        subscription_ids=subscription_ids,
    )
    summary = {"checked_count": 0, "triggered_count": 0, "skipped_count": 0, "failed_count": 0}
    events = []

    for subscription in subscriptions:
        summary["checked_count"] += 1
        claimed = False
        try:
            if schedule_reason:
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="skipped", reason=schedule_reason, stat_date=stat_date,
                    schedule_snapshot=schedule_snapshot,
                ))
                summary["skipped_count"] += 1
                continue
            # 定时开轮前同样先按当日账本兜底判定命中率熔断，不达标当日不再开新轮。
            if hasattr(repository, "mark_auto_trigger_rule_day_stopped_if_hit_rate_low"):
                repository.mark_auto_trigger_rule_day_stopped_if_hit_rate_low(
                    rule_id=int(rule["id"]), user_id=int(rule["user_id"]), stat_date=stat_date,
                )
            daily_risk = _is_rule_day_stopped(repository, rule, stat_date=stat_date)
            if daily_risk.get("stopped"):
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="skipped", reason="schedule_daily_risk_stopped", stat_date=stat_date,
                    schedule_snapshot={**schedule_snapshot, "daily_risk": daily_risk.get("stat")},
                ))
                summary["skipped_count"] += 1
                continue
            subscription_status = str(subscription.get("status") or "")
            if subscription_status not in {"active", "standby"} or subscription.get("launch_mode", "legacy") not in {"legacy", "automatic"}:
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="skipped", reason="subscription_not_active", stat_date=stat_date,
                    schedule_snapshot=schedule_snapshot,
                ))
                summary["skipped_count"] += 1
                continue
            source = subscription.get("source") if isinstance(subscription.get("source"), dict) else {}
            if str(source.get("status") or "") != "active":
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="skipped", reason="source_not_active", stat_date=stat_date,
                    schedule_snapshot=schedule_snapshot,
                ))
                summary["skipped_count"] += 1
                continue
            has_routes = bool(rule.get("routes"))
            active_routes = []
            skipped_routes = []
            previous_run = _schedule_previous_active_run(
                repository, rule=rule, subscription=subscription,
                stat_date=stat_date, window_id=window_id,
            )
            if previous_run:
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="skipped", reason="schedule_previous_run_active", stat_date=stat_date,
                    schedule_snapshot={**schedule_snapshot, "previous_run": previous_run},
                ))
                summary["skipped_count"] += 1
                continue
            if hasattr(repository, "get_auto_trigger_rule_run_for_subscription_date"):
                existing_day_run = repository.get_auto_trigger_rule_run_for_subscription_date(
                    rule_id=int(rule["id"]), subscription_id=int(subscription["id"]), stat_date=stat_date,
                    window_id=window_id,
                )
                if existing_day_run and str(existing_day_run.get("status") or "") != "blocked":
                    events.append(_record_event(
                        repository, rule=rule, subscription=subscription, performance=None,
                        status="skipped", reason="schedule_day_already_started", stat_date=stat_date,
                        schedule_snapshot={**schedule_snapshot, "existing_day_run": existing_day_run},
                    ))
                    summary["skipped_count"] += 1
                    continue
            # route 规则只检查自己的 route runtime；订阅直派的在途单不应阻止规则开轮。
            # 无 route 的兼容模式仍使用订阅 runtime，因为它本身没有独立的 route 账本。
            if not has_routes:
                global_open_state = repository.subscription_has_open_run(
                    subscription_id=int(subscription["id"]), user_id=int(rule["user_id"]),
                )
                if global_open_state.get("has_open_run"):
                    events.append(_record_event(
                        repository, rule=rule, subscription=subscription, performance=None,
                        status="skipped", reason="schedule_subscription_open", stat_date=stat_date,
                        schedule_snapshot={**schedule_snapshot, "open_state": global_open_state},
                    ))
                    summary["skipped_count"] += 1
                    continue
            if has_routes:
                active_routes, skipped_routes = _active_routes_for_subscription(
                    repository, rule=rule, subscription=subscription, stat_date=stat_date,
                )
                if not active_routes:
                    route_reason = "schedule_subscription_open" if any(
                        item.get("reason") == "route_has_open_run" for item in skipped_routes
                    ) else "no_active_route"
                    events.append(_record_event(
                        repository, rule=rule, subscription=subscription, performance=None,
                        status="skipped", reason=route_reason, stat_date=stat_date,
                        schedule_snapshot={**schedule_snapshot, "skipped_routes": skipped_routes},
                    ))
                    summary["skipped_count"] += 1
                    continue

            action = rule.get("action") if isinstance(rule.get("action"), dict) else {}
            signal_bet_type = _signal_bet_type_for_auto_trigger_context({"rule_action": action})
            bet_types = [signal_bet_type] if signal_bet_type else _signal_bet_types_for_subscription_on_rule(
                repository, subscription, rule,
            )
            signal = _pick_signal_for_subscription_on_rule(
                repository, subscription=subscription, rule=rule, bet_types=bet_types, draw_clock=draw_clock, now=now,
            )
            if not signal:
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="skipped", reason="schedule_signal_not_found", stat_date=stat_date,
                    schedule_snapshot={**schedule_snapshot, "signal_bet_types": bet_types},
                ))
                summary["skipped_count"] += 1
                continue
            signal_issue_no = str(signal.get("issue_no") or "")
            signal_age = _schedule_signal_age_seconds(signal, local_now)
            signal_published_at = _parse_signal_published_at(signal)
            window_start_at = _schedule_window_start_at(window, local_now)
            signal_snapshot = {
                **schedule_snapshot,
                "signal_issue_no": signal_issue_no,
                "signal_age_seconds": signal_age,
                "window_start_local": window_start_at.strftime("%H:%M:%S") if window_start_at else "",
                "signal_published_local": (
                    signal_published_at.astimezone(local_now.tzinfo).strftime("%H:%M:%S")
                    if signal_published_at else ""
                ),
            }
            signal_gate = _scheduled_signal_gate(rule, signal, now=now, draw_clock=draw_clock)
            if not signal_gate['allowed']:
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status='skipped', reason=signal_gate['reason'], stat_date=stat_date,
                    latest_issue_no=signal_issue_no, schedule_snapshot={**signal_snapshot, **signal_gate},
                ))
                summary['skipped_count'] += 1
                continue
            if _is_in_cooldown(repository, rule, int(subscription["id"]), signal_issue_no):
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="skipped", reason="cooldown", stat_date=stat_date,
                    latest_issue_no=signal_issue_no, schedule_snapshot=signal_snapshot,
                ))
                summary["skipped_count"] += 1
                continue

            transaction = repository.transaction() if hasattr(repository, "transaction") else nullcontext(repository)
            with transaction:
                # Existing thresholded rounds may be restarted, but reset them before
                # claiming today's slot so a failed dispatch can still release it.
                financial = subscription.get("financial") if isinstance(subscription.get("financial"), dict) else {}
                if str(financial.get("threshold_status") or "").strip() in {"profit_target_hit", "loss_limit_hit"} and not has_routes:
                    repository.reset_subscription_runtime(
                        subscription_id=int(subscription["id"]), user_id=int(rule["user_id"]),
                        note="定时触发规则：%s" % str(rule.get("name") or ""), enforce_threshold=True,
                    )

                if subscription_status == "standby" and not has_routes:
                    activated = repository.update_subscription_status(
                        subscription_id=int(subscription["id"]), user_id=int(rule["user_id"]), status="active",
                    )
                    if not activated:
                        raise ValueError("subscription_id 对应的订阅不存在")
                    subscription = activated
                    subscription["source"] = source

                claim = repository.claim_auto_trigger_daily_start(
                    rule_id=int(rule["id"]), user_id=int(rule["user_id"]),
                    subscription_id=int(subscription["id"]), stat_date=stat_date,
                    started_issue_no=signal_issue_no, window_id=window_id,
                )
                if not claim.get("claimed"):
                    events.append(_record_event(
                        repository, rule=rule, subscription=subscription, performance=None,
                        status="skipped", reason="schedule_day_already_started", stat_date=stat_date,
                        latest_issue_no=signal_issue_no, schedule_snapshot=signal_snapshot,
                    ))
                    summary["skipped_count"] += 1
                    continue
                claimed = True
                rule_run = claim.get("run") or {}

                if has_routes:
                    prepared_routes = []
                    for route in active_routes:
                        route_stat_date = str(route.get("_auto_trigger_stat_date") or stat_date)
                        route_rule_run = repository.ensure_auto_trigger_rule_run(
                            rule_id=int(rule["id"]), user_id=int(rule["user_id"]),
                            subscription_id=int(subscription["id"]),
                            stat_date=route_stat_date,
                            started_issue_no=signal_issue_no,
                            window_id=window_id if route_stat_date == stat_date else "",
                        )
                        prepared_route = {
                            **route,
                            "_auto_trigger_rule_run_id": int(route_rule_run["id"]) if route_rule_run.get("id") else None,
                            "_auto_trigger_stat_date": str(route.get("_auto_trigger_stat_date") or stat_date),
                        }
                        if hasattr(repository, "reset_auto_trigger_route_subscription_runtime"):
                            repository.reset_auto_trigger_route_subscription_runtime(
                                route_id=int(route["id"]), rule_id=int(rule["id"]),
                                subscription_id=int(subscription["id"]), user_id=int(rule["user_id"]),
                                note="定时触发规则：%s / 路由：%s" % (
                                    str(rule.get("name") or ""), str(route.get("name") or route.get("id") or ""),
                                ),
                            )
                        prepared_routes.append(prepared_route)
                    active_routes = prepared_routes
                # Scheduled mode has already verified that no open runtime exists;
                # avoid resetting it here so a failed dispatch can release the daily claim.

                dispatch_result = None
                if bool(action.get("dispatch_latest_signal", True)):
                    dispatch_context = {
                        "rule_id": int(rule["id"]), "rule_run_id": int(rule_run.get("id") or 0),
                        "stat_date": stat_date,
                    }
                    if has_routes:
                        dispatch_context.update({"routes": active_routes, "matched_conditions": [], "rule_action": action})
                    dispatch_result = dispatch_signal(
                        repository, int(signal["id"]), subscription_id=int(subscription["id"]),
                        auto_trigger_context=dispatch_context, draw_clock=draw_clock,
                    )
                    dispatched_count = int(dispatch_result.get("created_count") or 0) + int(dispatch_result.get("existing_count") or 0)
                    if dispatched_count <= 0:
                        if hasattr(repository, "release_auto_trigger_daily_start"):
                            repository.release_auto_trigger_daily_start(
                                rule_id=int(rule["id"]), user_id=int(rule["user_id"]),
                                subscription_id=int(subscription["id"]), stat_date=stat_date,
                                window_id=window_id,
                            )
                        claimed = False
                        events.append(_record_event(
                            repository, rule=rule, subscription=subscription, performance=None,
                            status="skipped", reason="schedule_signal_not_dispatched", stat_date=stat_date,
                            latest_issue_no=signal_issue_no,
                            dispatch_result=dispatch_result, schedule_snapshot=signal_snapshot,
                        ))
                        summary["skipped_count"] += 1
                        continue

                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="triggered", reason="schedule_started", stat_date=stat_date,
                    latest_issue_no=signal_issue_no, dispatch_result=dispatch_result,
                    schedule_snapshot={**signal_snapshot, "claim_status": "started"},
                ))
                repository.mark_auto_trigger_rule_triggered(
                    rule_id=int(rule["id"]), user_id=int(rule["user_id"]), issue_no=signal_issue_no,
                )
                summary["triggered_count"] += 1
        except Exception as exc:
            if claimed and hasattr(repository, "release_auto_trigger_daily_start"):
                try:
                    repository.release_auto_trigger_daily_start(
                        rule_id=int(rule["id"]), user_id=int(rule["user_id"]),
                        subscription_id=int(subscription["id"]), stat_date=stat_date,
                        window_id=window_id,
                    )
                except Exception:
                    pass
            events.append(_record_event(
                repository, rule=rule, subscription=subscription, performance=None,
                status="failed", reason=str(exc) or exc.__class__.__name__, stat_date=stat_date,
                schedule_snapshot=schedule_snapshot,
            ))
            summary["failed_count"] += 1
    return {"rule_id": int(rule["id"]), "summary": summary, "events": events}


def _load_trigger_draw_data(cache: dict, *, draw_clock: Optional[dict], draw_fetcher=None) -> dict:
    """同一轮检查中的规则/方案共用一份开奖证据；失败不回退到旧开奖缓存。"""
    if "error" in cache:
        raise cache["error"]
    if "snapshot" not in cache:
        try:
            clock = draw_clock if draw_clock is not None else get_pc28_draw_clock(fetcher=draw_fetcher)
            if not clock or clock.get("stale") or not str(clock.get("latest_issue_no") or "").isdigit():
                raise ValueError("draw_clock_unavailable")
            # 多取一期，阈值达到上限时也能判断严格大于与连续记录的边界。
            result = fetch_pc28_recent_draws_deep(limit=MAX_DRAW_STREAK + 1, fetcher=draw_fetcher)
            cache["snapshot"] = build_draw_streak_snapshot(
                result.get("items") or [], latest_issue_no=str(clock["latest_issue_no"]),
                source=str(result.get("source") or ""),
            )
            cache["clock"] = clock
        except Exception as exc:
            cache["error"] = exc
            raise
    return cache


def _always_trigger_clock(draw_clock: Optional[dict], *, draw_fetcher=None) -> dict:
    """Unconditional entry still needs a current, explicit draw boundary."""
    clock = draw_clock if draw_clock is not None else get_pc28_draw_clock(fetcher=draw_fetcher)
    if not clock or clock.get('stale') or not str(clock.get('latest_issue_no') or '').isdigit():
        raise ValueError('draw_clock_unavailable')
    return clock


def _apply_always_evidence(performance: dict, clock: dict) -> None:
    latest=str(clock['latest_issue_no'])
    if str(performance.get('latest_settled_issue') or '') != latest:
        performance['metrics'] = {}
    snapshot=performance.get('draw_streak') or {}
    if snapshot and str(snapshot.get('latest_issue_no') or '') != latest:
        performance.pop('draw_streak',None)
    performance['latest_settled_issue'] = latest


def _read_chase_performance(source, conditions, draw_clock, now, cache):
    from pc28touzhu.domain.rule_lab import build_features
    from pc28touzhu.services.rule_lab_auto_trigger import _source_identity, _trusted_origin
    from pc28touzhu.services.rule_lab_source import RuleLabSource
    identity = _source_identity(source)
    if not identity or identity[0] != _trusted_origin([source]):
        raise ValueError("分段策略需要可与实验室逐期数据核对的预测来源")
    predictor_id = identity[1]
    issue = draw_clock['latest_issue_no']
    key = ('chase_history', predictor_id, issue)
    if key not in cache:
        cache[key] = RuleLabSource().decision_history(
            predictor_id, before_issue=str(int(issue)+1), observed_at=now.isoformat())
    features = {metric:build_features(metric, cache[key], decision_at=now.isoformat(), include_timing=True)
                for metric in {item["metric"] for item in conditions}}
    # The simulator breaks streaks when the target's immediate predecessor is missing.
    if not features or any(item["latest_issue_no"] != issue for item in features.values()):
        return {"latest_settled_issue": "", "chase_features": {}}
    return {"latest_settled_issue": issue, "chase_features": features}


def _add_prediction_direction_streaks(repository: Any, *, source_id: int, conditions: list[dict], performance: dict) -> None:
    selected = [c for c in conditions if c.get("type") in PREDICTION_STREAK_TYPES and c.get("prediction_value")]
    latest = str(performance.get("latest_settled_issue") or "")
    if not selected or not latest.isdigit():
        return
    metrics = performance.get("metrics") if isinstance(performance.get("metrics"), dict) else {}
    # 指定方向的连续段不会超过整体连中/连挂，只读取这个已结算区间。
    periods = 0
    for condition in selected:
        metric = metrics.get(condition["metric"])
        streaks = metric.get("streaks") if isinstance(metric, dict) else None
        if isinstance(streaks, dict):
            periods = max(periods, prediction_streak_count(streaks.get("current_" + condition["type"])) or 0)
    items = repository.list_source_prediction_streak_signals(
        source_id=source_id, latest_issue_no=latest, periods=periods,
    ) if periods else []
    directions = build_prediction_direction_streaks(items, latest_issue_no=latest, metrics=metrics)
    for metric, values in directions.items():
        if isinstance(metrics.get(metric), dict):
            metrics[metric]["direction_streaks"] = values


def evaluate_auto_trigger_rule(
    repository: Any, rule: Dict[str, Any], *, fetcher=None, now: Optional[datetime] = None,
    draw_clock: Optional[Dict[str, Any]] = None,
    draw_fetcher=None, _draw_data_cache: Optional[dict] = None, _skip_roll: bool = False,
) -> Dict[str, Any]:
    rule={**rule,'_observation_now':(now or datetime.now(timezone.utc)).isoformat(),'_observation_clock':draw_clock}
    if hasattr(repository,'execution_trial_verdict'):
        trial=repository.execution_trial_verdict(user_id=int(rule['user_id']),rule_id=int(rule['id']),now=now)
        if not trial['allowed']:return dict(rule_id=int(rule['id']),reason=trial['reason'],
            summary=dict(checked_count=1,triggered_count=0,skipped_count=1,failed_count=0),events=[])
    # One evaluation may create several independent subscription runtimes.
    # Its private repository copy carries a fresh batch proof through nested
    # transactions; persisted events retain it for executor revalidation.
    if rule.get('daily_risk_control',{}).get('execution_contract_version')==2 and not getattr(repository,'_execution_dispatch_batch',None):
        repository=copy.copy(repository)
        repository._execution_dispatch_batch=secrets.token_hex(16)
    # 新自动模式的均注/倍投也使用独立路由，避免旧无路由流程将待命改为直接启用。
    if not rule.get('routes') and not rule.get('_implicit_launch_dispatch'):
        candidates = repository.list_auto_trigger_candidate_subscriptions(user_id=int(rule['user_id']),
            subscription_ids=rule.get('subscription_ids') if rule.get('scope_mode') == 'selected_subscriptions' else None)
        if any(item.get('launch_mode') == 'automatic' and not is_roll_subscription(item) for item in candidates):
            from pc28touzhu.services.auto_trigger_cycle_service import _routes
            combined = {'summary': {'checked_count':0,'triggered_count':0,'skipped_count':0,'failed_count':0}, 'events':[]}
            for sub in candidates:
                scoped = {**rule, 'scope_mode':'selected_subscriptions', 'subscription_ids':[int(sub['id'])], '_implicit_launch_dispatch': True}
                if sub.get('launch_mode') == 'automatic' and not is_roll_subscription(sub):
                    scoped['routes'] = _routes(repository,rule,sub)
                    if not scoped['routes']:
                        combined['summary']['checked_count'] += 1
                        combined['summary']['skipped_count'] += 1
                        continue
                outcome = evaluate_auto_trigger_rule(repository,scoped,fetcher=fetcher,now=now,draw_clock=draw_clock,
                    draw_fetcher=draw_fetcher,_draw_data_cache=_draw_data_cache,_skip_roll=_skip_roll)
                for key in combined['summary']:
                    combined['summary'][key] += outcome['summary'].get(key,0)
                combined['events'].extend(outcome['events'])
            return combined
    if not _skip_roll and hasattr(repository, "get_auto_trigger_cycle_session"):
        candidates = repository.list_auto_trigger_candidate_subscriptions(
            user_id=int(rule["user_id"]),
            subscription_ids=rule.get("subscription_ids") if rule.get("scope_mode") == "selected_subscriptions" else None,
        )
        def owns_roll_cycle(item):
            if is_roll_subscription(item):
                return True
            session = repository.get_auto_trigger_cycle_session(rule_id=int(rule["id"]), subscription_id=int(item["id"]), user_id=int(rule["user_id"])) or {}
            return bool(session.get("active_run_id"))
        roll = [item for item in candidates if owns_roll_cycle(item)]
        if roll:
            from pc28touzhu.services.auto_trigger_cycle_service import evaluate_roll_rule
            result = evaluate_roll_rule(repository, rule, roll, fetcher=fetcher, now=now, draw_clock=draw_clock,
                                        draw_fetcher=draw_fetcher, draw_cache=_draw_data_cache)
            roll_ids = {int(item["id"]) for item in roll}
            other_ids = [int(item["id"]) for item in candidates if int(item["id"]) not in roll_ids]
            if other_ids:
                other = evaluate_auto_trigger_rule(repository, {**rule, "scope_mode": "selected_subscriptions", "subscription_ids": other_ids},
                    fetcher=fetcher, now=now, draw_clock=draw_clock, draw_fetcher=draw_fetcher,
                    _draw_data_cache=_draw_data_cache, _skip_roll=True)
                for key in result["summary"]:
                    result["summary"][key] += other["summary"].get(key, 0)
                result["events"].extend(other["events"])
            return result
    if str(rule.get("trigger_mode") or "condition") == "schedule":
        return evaluate_scheduled_auto_trigger_rule(repository, rule, now=now, draw_clock=draw_clock)
    daily_risk_control = rule.get("daily_risk_control") if isinstance(rule.get("daily_risk_control"), dict) else {}
    stat_date = _today_stat_date(
        now=now,
        timezone_name=str(daily_risk_control.get("timezone") or "Asia/Shanghai"),
    )
    # 触发前先按当日账本兜底判定命中率熔断：不达标当场落 stopped，不再开出这一轮。
    if hasattr(repository, "mark_auto_trigger_rule_day_stopped_if_hit_rate_low"):
        repository.mark_auto_trigger_rule_day_stopped_if_hit_rate_low(
            rule_id=int(rule["id"]), user_id=int(rule["user_id"]), stat_date=stat_date,
        )
    day_state = _is_rule_day_stopped(repository, rule, stat_date=stat_date)
    has_routes = bool(rule.get("routes"))
    subscription_ids = rule.get("subscription_ids") if rule.get("scope_mode") == "selected_subscriptions" else None
    subscriptions = repository.list_auto_trigger_candidate_subscriptions(
        user_id=int(rule["user_id"]),
        subscription_ids=subscription_ids,
    )
    summary = {"checked_count": 0, "triggered_count": 0, "skipped_count": 0, "failed_count": 0}
    events = []
    performance_results_by_url: Dict[str, tuple[dict, Dict[str, Any]]] = {}
    draw_data_cache = _draw_data_cache if _draw_data_cache is not None else {}
    all_conditions = list(rule.get("conditions") or [])
    for group in rule.get("guard_groups") or []:
        all_conditions.extend(group.get("conditions") or [])
    has_draw_conditions = any(item.get("type") in DRAW_CONDITION_TYPES for item in all_conditions)
    has_prediction_conditions = any(item.get("type") not in DRAW_CONDITION_TYPES | {"always"} for item in all_conditions)
    has_always_condition = any(item.get("type") == "always" for item in all_conditions)

    for subscription in subscriptions:
        source = subscription.get("source") if isinstance(subscription.get("source"), dict) else {}
        summary["checked_count"] += 1
        try:
            time_gate = _rule_time_gate(rule, now=now)
            if not time_gate["allowed"]:
                events.append(_record_event(
                    repository, rule=rule, subscription=subscription, performance=None,
                    status="skipped", reason=time_gate["reason"], schedule_snapshot=time_gate,
                ))
                summary["skipped_count"] += 1
                continue
            if day_state.get("stopped"):
                events.append(
                    _record_event(
                        repository,
                        rule=rule,
                        subscription=subscription,
                        performance=None,
                        status="skipped",
                        reason="daily_risk_stopped",
                        play_filter_result={"stat_date": stat_date, "stat": day_state.get("stat")},
                    )
                )
                summary["skipped_count"] += 1
                continue
            subscription_status = str(subscription.get("status") or "")
            if subscription_status not in {"active", "standby"} or subscription.get("launch_mode", "legacy") not in {"legacy", "automatic"}:
                events.append(_record_event(repository, rule=rule, subscription=subscription, performance=None, status="skipped", reason="subscription_not_active"))
                summary["skipped_count"] += 1
                continue
            if str(source.get("status") or "") != "active":
                events.append(_record_event(repository, rule=rule, subscription=subscription, performance=None, status="skipped", reason="source_not_active"))
                summary["skipped_count"] += 1
                continue
            restart_state = None
            if not has_routes:
                open_state = repository.subscription_has_open_run(subscription_id=int(subscription["id"]), user_id=int(rule["user_id"]))
                if open_state.get("has_open_run"):
                    events.append(_record_event(repository, rule=rule, subscription=subscription, performance=None, status="skipped", reason="subscription_has_open_run"))
                    summary["skipped_count"] += 1
                    continue
                restart_state = _subscription_restart_state(subscription)
                if not restart_state.get("can_restart"):
                    events.append(
                        _record_event(
                            repository,
                            rule=rule,
                            subscription=subscription,
                            performance=None,
                            status="skipped",
                            reason="subscription_not_ready_for_restart",
                            restart_state=restart_state,
                            stat_date=stat_date,
                        )
                    )
                    summary["skipped_count"] += 1
                    continue
            else:
                active_routes, skipped_routes = _active_routes_for_subscription(
                    repository,
                    rule=rule,
                    subscription=subscription,
                    stat_date=stat_date,
                )
                if not active_routes:
                    events.append(
                        _record_event(
                            repository,
                            rule=rule,
                            subscription=subscription,
                            performance=None,
                            status="skipped",
                            reason=_route_skip_reason(skipped_routes),
                            play_filter_result={"stat_date": stat_date, "skipped_routes": skipped_routes},
                        )
                    )
                    summary["skipped_count"] += 1
                    continue

            performance = {"metrics": {}}
            performance_fetch = {"source": "draw_history", "attempts": 0}
            condition_draw_clock = draw_clock
            segmented = has_routes and any(route.get("staking_policy", {}).get("chase") for route in active_routes)
            if segmented:
                condition_draw_clock = _always_trigger_clock(condition_draw_clock, draw_fetcher=draw_fetcher)
                performance = _read_chase_performance(source, all_conditions, condition_draw_clock,
                    now or datetime.now(timezone.utc), draw_data_cache)
                performance_fetch = {"source": "rule_lab_decision_history", "attempts": 1}
            elif has_prediction_conditions:
                try:
                    performance_url = _performance_url_from_source(source)
                    if performance_url in performance_results_by_url:
                        performance, performance_fetch = performance_results_by_url[performance_url]
                        performance = copy.deepcopy(performance)
                        performance_fetch = {**performance_fetch, "source": "cycle_cache", "attempts": 0}
                    else:
                        performance, performance_fetch = _fetch_performance(performance_url, fetcher=fetcher)
                        performance_results_by_url[performance_url] = (
                            copy.deepcopy(performance), dict(performance_fetch),
                        )
                except Exception as exc:
                    if not has_draw_conditions and not has_always_condition:
                        raise
                    # OR 中独立的开奖条件仍可判断；依赖预测的条件没有数据就不匹配。
                    performance["prediction_error"] = str(exc)
                _add_prediction_direction_streaks(
                    repository, source_id=int(subscription["source_id"]), conditions=all_conditions, performance=performance,
                )
            if has_draw_conditions and not segmented:
                performance = copy.deepcopy(performance)
                performance.pop("draw_streak", None)
                try:
                    draw_data = _load_trigger_draw_data(
                        draw_data_cache, draw_clock=draw_clock, draw_fetcher=draw_fetcher,
                    )
                except Exception as exc:
                    if not performance.get("latest_settled_issue") and not has_always_condition:
                        raise
                    performance["draw_streak_error"] = str(exc)
                else:
                    snapshot = draw_data["snapshot"]
                    prediction_issue = str(performance.get("latest_settled_issue") or "")
                    if has_prediction_conditions and prediction_issue != snapshot["latest_issue_no"]:
                        # 混合条件只能使用同一期证据，不能把旧预测统计和新开奖拼接触发。
                        performance["prediction_latest_settled_issue"] = prediction_issue
                        performance["metrics"] = {}
                    performance["latest_settled_issue"] = snapshot["latest_issue_no"]
                    performance["draw_streak"] = snapshot
                    condition_draw_clock = draw_data["clock"]
            if has_always_condition and not segmented:
                condition_draw_clock = _always_trigger_clock(condition_draw_clock, draw_fetcher=draw_fetcher)
                _apply_always_evidence(performance,condition_draw_clock)
            latest_issue_no = str(performance.get("latest_settled_issue") or "")
            if not latest_issue_no:
                events.append(
                    _record_event(
                        repository,
                        rule=rule,
                        subscription=subscription,
                        performance=performance,
                        status="skipped",
                        reason="performance_issue_empty",
                        performance_fetch=performance_fetch,
                    )
                )
                summary["skipped_count"] += 1
                continue
            if not segmented and _is_in_cooldown(repository, rule, int(subscription["id"]), latest_issue_no):
                events.append(
                    _record_event(
                        repository,
                        rule=rule,
                        subscription=subscription,
                        performance=performance,
                        status="skipped",
                        reason="cooldown",
                        performance_fetch=performance_fetch,
                    )
                )
                summary["skipped_count"] += 1
                continue

            trigger_match = _resolve_trigger_match(rule, performance)
            if hasattr(repository,'_connect'):
                from pc28touzhu.services.execution_observation import record_rule_candidate,observe_repository
                observe_repository(repository,record_rule_candidate,rule=rule,subscription=subscription,performance=performance,
                    reason='conditions_matched' if trigger_match else 'condition_unmatched',matched=bool(trigger_match),
                    now=rule['_observation_now'],draw_clock=condition_draw_clock)
            if not trigger_match:
                continue
            matched = trigger_match.get("matched_conditions") or []
            action = rule.get("action") if isinstance(rule.get("action"), dict) else {}
            if bool(action.get("skip_multiple_metrics_matched", False)) and _has_multiple_trigger_metrics(trigger_match):
                skipped_matches = trigger_match.get("successful_primary_conditions") or matched
                events.append(
                    _record_event(
                        repository,
                        rule=rule,
                        subscription=subscription,
                        performance=performance,
                        status="skipped",
                        reason="multiple_metrics_matched",
                        matched_conditions=skipped_matches,
                        trigger_match=trigger_match,
                        performance_fetch=performance_fetch,
                    )
                )
                summary["skipped_count"] += 1
                continue

            transaction = repository.transaction() if hasattr(repository, "transaction") else nullcontext(repository)
            with transaction as unit:
                # 条件查询可能耗时；写入前重新检查停用、停轮与日风控，避免重置用户刚结束的轮次。
                current_rule = unit.get_auto_trigger_rule(int(rule["id"]))
                current_subscription = unit.get_subscription(int(subscription['id'])) or {}
                current_run = unit.get_auto_trigger_rule_run_for_subscription_date(
                    rule_id=int(rule["id"]), subscription_id=int(subscription["id"]), stat_date=stat_date,
                )
                current_day = _is_rule_day_stopped(unit, rule, stat_date=stat_date)
                time_gate = _rule_time_gate(current_rule or {}, now=now)
                stop_reason = ""
                if not current_rule or current_rule.get("status") != "active":
                    stop_reason = "rule_not_active"
                elif current_subscription.get('status') not in {'active','standby'} or current_subscription.get('launch_mode','legacy') not in {'legacy','automatic'}:
                    stop_reason = 'subscription_not_automatic'
                elif any(current_rule.get(key) != rule.get(key) for key in ("trigger_mode", "schedule", "conditions", "guard_groups")):
                    stop_reason = "rule_configuration_changed"
                elif segmented and any(current_rule.get(key) != rule.get(key)
                                       for key in ("action", "routes", "cooldown_issues")):
                    stop_reason = "rule_configuration_changed"
                elif not time_gate["allowed"]:
                    stop_reason = time_gate["reason"]
                elif current_day.get("stopped"):
                    stop_reason = "daily_risk_stopped"
                elif current_run and current_run.get("status") == "stopped":
                    stop_reason = str(current_run.get("stop_reason") or "rule_run_stopped")
                if not stop_reason and any(item.get("type") in DRAW_CONDITION_TYPES for item in matched):
                    last_trigger = unit.get_latest_auto_trigger_event(
                        rule_id=int(rule["id"]), subscription_id=int(subscription["id"]), status="triggered",
                    )
                    if last_trigger and str(last_trigger.get("latest_issue_no") or "") == latest_issue_no:
                        stop_reason = "draw_issue_already_triggered"
                if stop_reason:
                    events.append(_record_event(
                        unit, rule=rule, subscription=subscription, performance=performance,
                        status="skipped", reason=stop_reason, stat_date=stat_date,
                    ))
                    summary["skipped_count"] += 1
                    continue
                # 条件命中但“最新 ready 信号”当前已不可投（目标期已开奖/余量不足）时，
                # 不激活待命方案、不建轮、不记 triggered、不进冷却，记 skipped 交给下个周期用新信号重试；
                # 否则可投信号源的发布迟滞会把每一轮条件命中都烧成“永远在跑的空壳轮次”。
                if bool(action.get("dispatch_latest_signal", True)):
                    dispatch_gate = _condition_dispatch_gate(
                        unit,
                        rule=rule,
                        subscription=subscription,
                        latest_settled_issue_no=latest_issue_no,
                        matched_conditions=matched,
                        action=action,
                        draw_clock=condition_draw_clock,
                        now=now,
                    )
                    if not dispatch_gate.get("allowed"):
                        events.append(_record_event(
                            unit,
                            rule=rule,
                            subscription=subscription,
                            performance=performance,
                            status="skipped",
                            reason=str(dispatch_gate.get("reason") or "signal_not_dispatchable"),
                            matched_conditions=matched,
                            trigger_match=trigger_match,
                            dispatch_gate=dispatch_gate,
                            performance_fetch=performance_fetch,
                            stat_date=stat_date,
                        ))
                        summary["skipped_count"] += 1
                        continue
                    if segmented:
                        active_routes = [
                            route for route in active_routes if
                            _chase_route_can_open(unit, rule, subscription, route, dispatch_gate, latest_issue_no)
                        ]
                        if not active_routes:
                            events.append(_record_event(unit, rule=rule, subscription=subscription,
                                performance=performance, status="skipped", reason="chase_waiting_to_reopen"))
                            summary["skipped_count"] += 1
                            continue
                if subscription_status == "standby" and not has_routes:
                    activated = unit.update_subscription_status(
                        subscription_id=int(subscription["id"]),
                        user_id=int(rule["user_id"]),
                        status="active",
                    )
                    if not activated:
                        raise ValueError("subscription_id 对应的订阅不存在")
                    subscription = activated
                    subscription["source"] = source

                play_filter_result = None
                if has_routes:
                    play_filter_result = {
                        "mode": "route_scoped",
                        "matched_conditions": matched,
                        "active_route_count": len(active_routes),
                        "skipped_routes": skipped_routes,
                    }
                else:
                    play_filter_result = _apply_subscription_play_filter(
                        unit,
                        rule=rule,
                        subscription=subscription,
                        matched_conditions=matched,
                    )
                if not has_routes:
                    rule_run = unit.ensure_auto_trigger_rule_run(
                        rule_id=int(rule["id"]),
                        user_id=int(rule["user_id"]),
                        subscription_id=int(subscription["id"]),
                        stat_date=stat_date,
                        started_issue_no=latest_issue_no,
                    )
                    unit.reset_subscription_runtime(
                        subscription_id=int(subscription["id"]),
                        user_id=int(rule["user_id"]),
                        note="自动触发规则：%s" % str(rule.get("name") or ""),
                        enforce_threshold=True,
                    )
                else:
                    prepared_routes = []
                    for route in active_routes:
                        route_stat_date = str(route.get("_auto_trigger_stat_date") or stat_date)
                        route_rule_run = unit.ensure_auto_trigger_rule_run(
                            rule_id=int(rule["id"]),
                            user_id=int(rule["user_id"]),
                            subscription_id=int(subscription["id"]),
                            stat_date=route_stat_date,
                            started_issue_no=latest_issue_no,
                        )
                        prepared_route = {
                            **route,
                            "_auto_trigger_rule_run_id": int(route_rule_run["id"]) if route_rule_run.get("id") else None,
                            "_auto_trigger_stat_date": route_stat_date,
                        }
                        if hasattr(unit, "reset_auto_trigger_route_subscription_runtime"):
                            unit.reset_auto_trigger_route_subscription_runtime(
                                route_id=int(route["id"]),
                                rule_id=int(rule["id"]),
                                subscription_id=int(subscription["id"]),
                                user_id=int(rule["user_id"]),
                                note="自动触发规则：%s / 路由：%s" % (
                                    str(rule.get("name") or ""),
                                    str(route.get("name") or route.get("target_name") or route.get("id") or ""),
                                ),
                            )
                        prepared_routes.append(prepared_route)
                    active_routes = prepared_routes
                    rule_run = None
                dispatch_result = None
                if bool((rule.get("action") or {}).get("dispatch_latest_signal", True)):
                    dispatch_context = {
                        "rule_id": int(rule["id"]),
                        "stat_date": stat_date,
                    }
                    if rule_run:
                        dispatch_context["rule_run_id"] = int(rule_run["id"])
                    if has_routes:
                        dispatch_context.update(
                            {
                                "routes": active_routes,
                                "matched_conditions": matched,
                                "rule_action": rule.get("action") if isinstance(rule.get("action"), dict) else {},
                            }
                        )
                    dispatch_result = _dispatch_latest_signal_if_available(
                        unit,
                        subscription=subscription,
                        latest_settled_issue_no=latest_issue_no,
                        auto_trigger_context=dispatch_context,
                        draw_clock=condition_draw_clock,
                        rule=rule,
                    )
                if segmented and not (dispatch_result or {}).get("created_count"):
                    events.append(_record_event(unit, rule=rule, subscription=subscription,
                        performance=performance, status="skipped", reason="chase_open_not_dispatched",
                        dispatch_result=dispatch_result))
                    summary["skipped_count"] += 1
                    continue
                event = _record_event(
                    unit,
                    rule=rule,
                    subscription=subscription,
                    performance=performance,
                    status="triggered",
                    reason="conditions_matched",
                    matched_conditions=matched,
                    trigger_match=trigger_match,
                    dispatch_result=dispatch_result,
                    play_filter_result=play_filter_result,
                    performance_fetch=performance_fetch,
                    schedule_snapshot=time_gate if rule.get("trigger_mode") == "condition_schedule" else None,
                )
                unit.mark_auto_trigger_rule_triggered(
                    rule_id=int(rule["id"]),
                    user_id=int(rule["user_id"]),
                    issue_no=latest_issue_no,
                )
                events.append(event)
                summary["triggered_count"] += 1
        except Exception as exc:
            try:
                performance_fetch = exc.metadata if isinstance(exc, PerformanceFetchError) else None
                events.append(
                    _record_event(
                        repository,
                        rule=rule,
                        subscription=subscription,
                        performance=None,
                        status="failed",
                        reason=str(exc) or exc.__class__.__name__,
                        performance_fetch=performance_fetch,
                    )
                )
            finally:
                summary["failed_count"] += 1

    return {"rule_id": int(rule["id"]), "summary": summary, "events": events}


def run_auto_trigger_cycle(
    repository: Any,
    *,
    user_id: Any = None,
    rule_id: Any = None,
    fetcher=None,
    now: Optional[datetime] = None,
    draw_clock: Optional[Dict[str, Any]] = None,
    draw_fetcher=None,
) -> Dict[str, Any]:
    normalized_user_id = _to_positive_int(user_id, "user_id", allow_none=True)
    normalized_rule_id = _to_positive_int(rule_id, "rule_id", allow_none=True)
    if normalized_rule_id is not None:
        rule = repository.get_auto_trigger_rule(normalized_rule_id)
        if not rule or (normalized_user_id is not None and int(rule.get("user_id") or 0) != normalized_user_id):
            raise ValueError("rule_id 对应的自动触发规则不存在")
        rules = [rule] if str(rule.get("status") or "") == "active" else []
    else:
        rules = repository.list_auto_trigger_rules(user_id=normalized_user_id, status="active")

    from pc28touzhu.services.cycle_recovery_service import detach_expired_delivery_cycles, resolve_archived_cycles
    recovery = detach_expired_delivery_cycles(repository, now=now, user_id=normalized_user_id, rule_id=normalized_rule_id)
    archive_resolution = resolve_archived_cycles(repository, now=now, user_id=normalized_user_id)

    result = {
        "summary": {"rule_count": len(rules), "checked_count": 0, "triggered_count": 0, "skipped_count": 0, "failed_count": 0},
        "rules": [],
        "cycle_recovery": recovery,
        "archive_resolution": archive_resolution,
    }
    draw_data_cache: dict = {}
    for rule in rules:
        item = evaluate_auto_trigger_rule(
            repository, rule, fetcher=fetcher, now=now, draw_clock=draw_clock,
            draw_fetcher=draw_fetcher, _draw_data_cache=draw_data_cache,
        )
        summary = item.get("summary") or {}
        for key in ["checked_count", "triggered_count", "skipped_count", "failed_count"]:
            result["summary"][key] += int(summary.get(key) or 0)
        result["rules"].append(item)
    cleanup_user_id = normalized_user_id
    if cleanup_user_id is None and normalized_rule_id is not None and rules:
        cleanup_user_id = int(rules[0]["user_id"])
    result["cleanup"] = repository.prune_auto_trigger_events(
        user_id=cleanup_user_id,
        cutoffs_by_status=_event_retention_cutoffs(now=now),
    )
    runtime_cutoffs = _runtime_retention_cutoffs(now=now)
    result["runtime_cleanup"] = repository.prune_auto_trigger_rule_runtime_data(
        user_id=cleanup_user_id,
        runs_cutoff=runtime_cutoffs["runs"],
        stats_cutoff=runtime_cutoffs["stats"],
    )
    if hasattr(repository,'_connect'):
        from pc28touzhu.services.execution_observation import maintenance,observe_repository
        observe_repository(repository,maintenance,now=(now or datetime.now(timezone.utc)).isoformat())
    return result
