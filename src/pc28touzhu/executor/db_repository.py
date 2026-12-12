"""SQLite 仓储：提供平台侧最小 job/heartbeat/attempt 能力。"""
from __future__ import annotations

import copy
import json
import os
import calendar
import sqlite3
import secrets
import hashlib
import math
import re
from decimal import Decimal
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from pc28touzhu.domain.pc28_play_filter import resolve_signal_play_filter_key
from pc28touzhu.domain.auto_trigger_cycle import schedule_window_start_counts
from pc28touzhu.domain.execution_calendar import contract_version, normalize_execution_contract, resolve_execution_dates, shanghai_day
from pc28touzhu.domain.execution_risk import daily_stop_reason
from pc28touzhu.domain.pc28_group_play import GROUP_PLAY_TYPES, normalize_group_selection
from pc28touzhu.domain.pc28_profit_rules import coerce_odds_overrides
from pc28touzhu.domain.settlement_rules import build_settlement_snapshot, resolve_pc28_group_settlement, resolve_pc28_settled_hit_detail
from pc28touzhu.domain.subscription_strategy import (
    hit_rate_gate_stop_reason,
    present_subscription_item,
    resolve_risk_control_policy,
    resolve_settlement_runtime_policy,
    upgrade_subscription_strategy,
)
from pc28touzhu.executor.profit_reporting import ensure_profit_reporting
from pc28touzhu.domain.betting_protocol import normalize_protocol, parse_acceptance
from pc28touzhu.domain.win_streak_roll import CYCLE_DAY_STOP_REASONS
from pc28touzhu.domain.pc28_execution_issue import (
    execution_issue_window, guarded_source, trusted_issue_enabled,
)
from pc28touzhu.services.pc28_draw_service import get_pc28_draw_clock


SHANGHAI_TZ = timezone(timedelta(hours=8))
DEFAULT_SQLITE_BUSY_TIMEOUT_SECONDS = 30.0
# 手动结束轮次的统一标记，与自动风控的 profit_target_hit / loss_limit_hit 区分开。
MANUAL_STOP_REASON = "manual_stop"
# route 轮次收口带动规则轮收口的标记，与规则级日风控停轮区分开。
ROUTE_RUN_CLOSED_REASON = "route_run_closed"
# 条件触发建轮后从未产出任何派单（无下注、无路由轮、无待派任务）的空壳轮次，
# 超过该时长即自动收口，避免“在跑轮次”被永远空转的轮次占满。
PHANTOM_RULE_RUN_MIN_AGE_SECONDS = max(int(os.getenv("PHANTOM_RULE_RUN_MIN_AGE_SECONDS", "7200")), 300)
# 空壳轮次自动收口的标记，便于在数据库里与其余 stop 原因区分开。
PHANTOM_RULE_RUN_STOP_REASON = "phantom_no_dispatch"


class ExecutionContractError(ValueError):
    """A scoped conflict that the HTTP boundary may expose as a structured 409."""
    def __init__(self,code,message,*,status_code=409):
        super().__init__(message)
        self.code,self.status_code=code,status_code


def _execution_contract_identity(control):
    version=contract_version(control)
    return dict(execution_contract_version=version,
        stat_date_basis=control.get('stat_date_basis','draw' if version==2 else 'trigger'),
        **({'admission_date_basis':'decision'} if version==2 else {}))


def _execution_manifest_hash(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,
        allow_nan=False).encode()).hexdigest()


def _utc_now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def _parse_iso8601(value: Optional[str]) -> datetime:
    text = str(value or "").strip()
    if not text:
        return datetime.now(timezone.utc).replace(microsecond=0)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _format_iso8601(value: datetime) -> str:
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _shanghai_date(value: Optional[str]) -> str:
    return _parse_iso8601(value).astimezone(SHANGHAI_TZ).strftime("%Y-%m-%d")


def _safe_json_loads(value: Optional[str]) -> dict:
    if not value:
        return {}
    try:
        payload = json.loads(value)
    except Exception:
        return {}
    return payload if isinstance(payload, dict) else {}


def _safe_json_loads_list(value: Optional[str]) -> list:
    if not value:
        return []
    try:
        payload = json.loads(value)
    except Exception:
        return []
    return payload if isinstance(payload, list) else []


def _safe_json_dumps(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    except Exception:
        return "{}"


def _round_money(value: Any, digits: int = 2) -> float:
    try:
        return round(float(value or 0), digits)
    except (TypeError, ValueError):
        return 0.0


def _month_bounds(stat_month: str) -> tuple[str, str]:
    """Return inclusive/exclusive YYYY-MM bounds for month aggregations."""
    text = str(stat_month or "").strip()
    try:
        parsed = datetime.strptime(text, "%Y-%m")
    except ValueError as exc:
        raise ValueError("月份格式必须为 YYYY-MM") from exc
    if parsed.strftime("%Y-%m") != text:
        raise ValueError("月份格式必须为 YYYY-MM")
    days = calendar.monthrange(parsed.year, parsed.month)[1]
    return text + "-01", (parsed.replace(day=days) + timedelta(days=1)).strftime("%Y-%m-%d")


def _signal_risk_play_key(signal: Optional[dict]) -> str:
    signal_key = resolve_signal_play_filter_key(
        bet_type=str((signal or {}).get("bet_type") or ""),
        bet_value=str((signal or {}).get("bet_value") or ""),
    )
    if not signal_key or ":" not in signal_key:
        return ""
    return signal_key.split(":", 1)[0]


def _subscription_risk_control(strategy: Optional[dict], signal: Optional[dict] = None) -> Dict[str, Any]:
    risk_control = resolve_risk_control_policy(strategy)
    default_profit_target = max(0.0, _round_money(risk_control.get("profit_target")))
    default_loss_limit = max(0.0, _round_money(risk_control.get("loss_limit")))
    play_key = _signal_risk_play_key(signal)
    play_limits = risk_control.get("play_limits") if isinstance(risk_control.get("play_limits"), dict) else {}
    play_limit = play_limits.get(play_key) if play_key and isinstance(play_limits.get(play_key), dict) else {}
    play_profit_target = max(0.0, _round_money(play_limit.get("profit_target")))
    play_loss_limit = max(0.0, _round_money(play_limit.get("loss_limit")))
    uses_play_limit = play_profit_target > 0 or play_loss_limit > 0
    return {
        "enabled": bool(risk_control.get("enabled")),
        "profit_target": play_profit_target if play_profit_target > 0 else default_profit_target,
        "loss_limit": play_loss_limit if play_loss_limit > 0 else default_loss_limit,
        "play_key": play_key,
        "uses_play_limit": uses_play_limit,
    }


def _risk_stop_reason(risk_control: Dict[str, Any], *, net_profit: Any) -> str:
    if not bool(risk_control.get("enabled")):
        return ""
    profit_target = _round_money(risk_control.get("profit_target"))
    loss_limit = _round_money(risk_control.get("loss_limit"))
    current_net_profit = _round_money(net_profit)
    if profit_target > 0 and current_net_profit >= profit_target:
        return "profit_target_hit"
    if loss_limit > 0 and current_net_profit <= -loss_limit:
        return "loss_limit_hit"
    return ""


def _subscription_play_net_profit(
    conn: sqlite3.Connection,
    *,
    subscription_id: int,
    user_id: int,
    play_key: str,
    baseline_reset_at: Optional[str] = None,
) -> float:
    normalized_play_key = str(play_key or "").strip()
    if not normalized_play_key:
        return 0.0
    normalized_baseline = str(baseline_reset_at or "").strip()
    if normalized_baseline:
        rows = conn.execute(
            """
            SELECT e.net_delta AS net_delta,
                   s.bet_type AS bet_type,
                   s.bet_value AS bet_value
            FROM subscription_progression_events e
            JOIN normalized_signals s ON s.id = e.signal_id
            WHERE e.subscription_id = ?
              AND e.user_id = ?
              AND e.auto_trigger_route_id IS NULL
              AND e.status = 'settled'
              AND COALESCE(e.settled_at, '') > ?
            """,
            (int(subscription_id), int(user_id), normalized_baseline),
        ).fetchall()
    else:
        rows = conn.execute(
            """
            SELECT e.net_delta AS net_delta,
                   s.bet_type AS bet_type,
                   s.bet_value AS bet_value
            FROM subscription_progression_events e
            JOIN normalized_signals s ON s.id = e.signal_id
            WHERE e.subscription_id = ?
              AND e.user_id = ?
              AND e.auto_trigger_route_id IS NULL
              AND e.status = 'settled'
            """,
            (int(subscription_id), int(user_id)),
        ).fetchall()
    total = 0.0
    for row in rows:
        row_play_key = _signal_risk_play_key({"bet_type": row["bet_type"], "bet_value": row["bet_value"]})
        if row_play_key == normalized_play_key:
            total += _round_money(row["net_delta"])
    return _round_money(total)


def _subscription_play_filter_snapshot(strategy: Optional[dict]) -> Dict[str, Any]:
    strategy_v2 = upgrade_subscription_strategy(strategy or {})
    play_filter = strategy_v2.get("play_filter") if isinstance(strategy_v2.get("play_filter"), dict) else {}
    mode = str(play_filter.get("mode") or "all").strip()
    selected_keys = list(play_filter.get("selected_keys") or [])
    if mode != "selected" or not selected_keys:
        return {"mode": "all", "selected_keys": []}
    return {"mode": "selected", "selected_keys": selected_keys}


def _event_settlement_context(
    *,
    current_event: Optional[Dict[str, Any]],
    signal: Optional[Dict[str, Any]],
    strategy: Optional[dict],
) -> Dict[str, Any]:
    payload = (signal or {}).get("normalized_payload") if isinstance((signal or {}).get("normalized_payload"), dict) else {}
    snapshot = (current_event or {}).get("settlement_snapshot") if isinstance((current_event or {}).get("settlement_snapshot"), dict) else {}
    event_rule_id = str((current_event or {}).get("settlement_rule_id") or "").strip().lower()
    if event_rule_id or snapshot:
        normalized_rule_id = event_rule_id or str(snapshot.get("settlement_rule_id") or "").strip().lower() or None
        fallback_profit_ratio = round(float(snapshot.get("fallback_profit_ratio") or 1.0), 4)
        odds_overrides = coerce_odds_overrides(snapshot.get("odds_overrides"))
        if not snapshot:
            snapshot = build_settlement_snapshot(
                rule_source="event_snapshot",
                settlement_rule_id=normalized_rule_id,
                fallback_profit_ratio=fallback_profit_ratio,
                resolved_from="event_row",
                signal=signal,
                odds_overrides=odds_overrides,
            )
        return {
            "rule_source": str(snapshot.get("rule_source") or ""),
            "settlement_rule_id": normalized_rule_id,
            "fallback_profit_ratio": fallback_profit_ratio,
            "odds_overrides": odds_overrides,
            "resolved_from": str(snapshot.get("resolved_from") or "event_snapshot"),
            "snapshot": dict(snapshot),
        }
    settlement_policy = resolve_settlement_runtime_policy(strategy, payload)
    snapshot = build_settlement_snapshot(
        rule_source=str(settlement_policy.get("rule_source") or ""),
        settlement_rule_id=settlement_policy.get("settlement_rule_id"),
        fallback_profit_ratio=float(settlement_policy.get("fallback_profit_ratio") or 1.0),
        resolved_from=str(settlement_policy.get("resolved_from") or ""),
        signal=signal,
        odds_overrides=settlement_policy.get("odds_overrides"),
    )
    return {
        **settlement_policy,
        "snapshot": snapshot,
    }


def _leg_aware_signal(
    signal: Optional[Dict[str, Any]],
    result_context: Optional[dict],
    event_context: Optional[dict] = None,
) -> Optional[Dict[str, Any]]:
    """过关玩法每条腿有各自的押法（主注单双 / 辅助组合），盈亏必须按腿的玩法算。

    派单时事件会写入 result_context.leg；这里用腿的 bet_type/bet_value 覆盖信号原始玩法，
    否则组合信号触发的过关期会把主注（单双）按组合赔率入账——满赔2.8 下 2.84 倍被算成 6.79 倍。
    """
    leg: Dict[str, Any] = {}
    for context in (result_context, event_context):
        if isinstance(context, dict) and isinstance(context.get("leg"), dict):
            leg = context["leg"]
            break
    if not isinstance(signal, dict):
        return signal
    bet_type = str(leg.get("bet_type") or "").strip()
    bet_value = str(leg.get("bet_value") or "").strip()
    if not bet_type or not bet_value:
        return signal
    return {**signal, "bet_type": bet_type, "bet_value": bet_value}


def _progression_hit_profit_delta(
    *,
    settlement_context: Dict[str, Any],
    signal: Optional[Dict[str, Any]],
    stake_amount: float,
    result_context: Optional[dict] = None,
) -> float:
    settlement_rule_id = settlement_context.get("settlement_rule_id")
    fallback_profit_ratio = settlement_context.get("fallback_profit_ratio")
    snapshot = settlement_context.get("snapshot") if isinstance(settlement_context.get("snapshot"), dict) else {}
    odds_overrides = coerce_odds_overrides(
        settlement_context.get("odds_overrides")
        if settlement_context.get("odds_overrides") is not None
        else snapshot.get("odds_overrides")
    )
    draw_snapshot = None
    if isinstance(result_context, dict):
        raw_draw = result_context.get("draw_snapshot")
        draw_snapshot = raw_draw if isinstance(raw_draw, dict) else None
    if settlement_rule_id:
        detail = resolve_pc28_settled_hit_detail(
            stake_amount=float(stake_amount or 0),
            signal=signal,
            settlement_rule_id=settlement_rule_id,
            odds_overrides=odds_overrides,
            draw_snapshot=draw_snapshot,
            snapshot=snapshot,
        )
        if detail is not None:
            adjustment = detail.get("adjustment")
            if adjustment:
                next_snapshot = dict(snapshot)
                resolved_odds = dict(next_snapshot.get("resolved_odds") or {})
                resolved_odds["adjustment"] = adjustment
                next_snapshot["resolved_odds"] = resolved_odds
                settlement_context["snapshot"] = next_snapshot
            return _round_money(detail.get("profit"))
    return _round_money(float(stake_amount or 0) * float(fallback_profit_ratio or 1.0))


def _prediction_stat_result(result_type: str, result_context: Optional[dict]) -> str:
    hit = (result_context or {}).get("prediction_hit")
    return ("hit" if hit else "miss") if isinstance(hit, bool) else result_type


def _progression_money_deltas(
    *, result_type: str, settlement_context: dict, signal: Optional[dict],
    stake_amount: float, result_context: Optional[dict],
) -> tuple[float, float, float]:
    # group_settlement 只能来自 _settle_progression_event 根据冻结下注重新核算的结果。
    group = (result_context or {}).get("group_settlement")
    if isinstance(group, dict):
        return tuple(_round_money(group[key]) for key in ("profit_delta", "loss_delta", "net_delta"))
    if result_type == "hit":
        profit = _progression_hit_profit_delta(
            settlement_context=settlement_context, signal=signal,
            stake_amount=stake_amount, result_context=result_context,
        )
        return profit, 0.0, profit
    return (0.0, stake_amount, -stake_amount) if result_type == "miss" else (0.0, 0.0, 0.0)


class DatabaseRepository:
    """最小可运行 SQLite schema + 执行器接口仓储。"""

    SCHEMA_SQL = [
        """
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            email TEXT,
            password_hash TEXT NOT NULL DEFAULT '',
            role TEXT NOT NULL DEFAULT 'user',
            status TEXT NOT NULL DEFAULT 'inactive',
            session_version INTEGER NOT NULL DEFAULT 1,
            last_login_at TEXT,
            password_changed_at TEXT,
            telegram_user_id INTEGER,
            telegram_chat_id TEXT,
            telegram_username TEXT,
            telegram_bound_at TEXT,
            telegram_bind_token TEXT,
            telegram_bind_token_expire_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS signal_sources (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            owner_user_id INTEGER,
            source_type TEXT NOT NULL,
            name TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            visibility TEXT NOT NULL DEFAULT 'private',
            config_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(owner_user_id) REFERENCES users(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS source_raw_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_id INTEGER NOT NULL,
            external_item_id TEXT,
            issue_no TEXT,
            published_at TEXT,
            raw_payload TEXT NOT NULL DEFAULT '{}',
            parse_status TEXT NOT NULL DEFAULT 'pending',
            parse_error TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(source_id) REFERENCES signal_sources(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS normalized_signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_id INTEGER NOT NULL,
            source_raw_item_id INTEGER,
            lottery_type TEXT NOT NULL,
            issue_no TEXT NOT NULL,
            bet_type TEXT NOT NULL,
            bet_value TEXT NOT NULL,
            confidence REAL,
            normalized_payload TEXT NOT NULL DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'ready',
            published_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            dispatch_blocked_at TEXT,
            dispatch_block_reason TEXT,
            dispatch_block_verdict_json TEXT,
            FOREIGN KEY(source_id) REFERENCES signal_sources(id),
            FOREIGN KEY(source_raw_item_id) REFERENCES source_raw_items(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS delivery_targets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            telegram_account_id INTEGER,
            executor_type TEXT NOT NULL,
            target_key TEXT NOT NULL,
            target_name TEXT NOT NULL DEFAULT '',
            template_id INTEGER,
            status TEXT NOT NULL DEFAULT 'active',
            dispatch_mode TEXT NOT NULL DEFAULT 'shared' CHECK(dispatch_mode IN ('shared', 'rule_only', 'direct_only')),
            last_test_status TEXT NOT NULL DEFAULT '',
            last_test_error_code TEXT NOT NULL DEFAULT '',
            last_test_message TEXT NOT NULL DEFAULT '',
            last_tested_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(telegram_account_id) REFERENCES telegram_accounts(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS telegram_accounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            label TEXT NOT NULL,
            phone TEXT,
            session_path TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            meta_json TEXT NOT NULL DEFAULT '{}',
            deleted_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(user_id) REFERENCES users(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS user_subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            source_id INTEGER NOT NULL,
            name TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'active',
            strategy_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(source_id) REFERENCES signal_sources(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS subscription_progression_state (
            subscription_id INTEGER PRIMARY KEY,
            user_id INTEGER NOT NULL,
            current_step INTEGER NOT NULL DEFAULT 1,
            last_signal_id INTEGER,
            last_issue_no TEXT NOT NULL DEFAULT '',
            last_result_type TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS subscription_financial_state (
            subscription_id INTEGER PRIMARY KEY,
            user_id INTEGER NOT NULL,
            realized_profit REAL NOT NULL DEFAULT 0,
            realized_loss REAL NOT NULL DEFAULT 0,
            net_profit REAL NOT NULL DEFAULT 0,
            threshold_status TEXT NOT NULL DEFAULT '',
            threshold_scope TEXT NOT NULL DEFAULT 'subscription',
            stopped_reason TEXT NOT NULL DEFAULT '',
            baseline_reset_at TEXT,
            baseline_reset_note TEXT NOT NULL DEFAULT '',
            last_settled_event_id INTEGER,
            last_settled_at TEXT,
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS subscription_progression_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            subscription_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            signal_id INTEGER NOT NULL,
            issue_no TEXT NOT NULL DEFAULT '',
            progression_step INTEGER NOT NULL DEFAULT 1,
            stake_amount REAL NOT NULL DEFAULT 0,
            base_stake REAL NOT NULL DEFAULT 0,
            multiplier REAL NOT NULL DEFAULT 2,
            max_steps INTEGER NOT NULL DEFAULT 1,
            refund_action TEXT NOT NULL DEFAULT 'hold',
            cap_action TEXT NOT NULL DEFAULT 'reset',
            leg_key TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'pending',
            resolved_result_type TEXT NOT NULL DEFAULT '',
            prediction_hit INTEGER,
            settlement_rule_id TEXT NOT NULL DEFAULT '',
            profit_delta REAL NOT NULL DEFAULT 0,
            loss_delta REAL NOT NULL DEFAULT 0,
            net_delta REAL NOT NULL DEFAULT 0,
            settlement_snapshot_json TEXT NOT NULL DEFAULT '{}',
            result_context_json TEXT NOT NULL DEFAULT '{}',
            auto_trigger_rule_id INTEGER,
            auto_trigger_rule_run_id INTEGER,
            auto_trigger_route_id INTEGER,
            auto_trigger_runtime_run_id INTEGER,
            auto_trigger_stat_date TEXT NOT NULL DEFAULT '',
            settled_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(signal_id) REFERENCES normalized_signals(id),
            FOREIGN KEY(auto_trigger_route_id) REFERENCES auto_trigger_rule_routes(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS subscription_cycle_states (
            subscription_id INTEGER PRIMARY KEY,
            user_id INTEGER NOT NULL,
            stat_date TEXT NOT NULL DEFAULT '',
            balance REAL NOT NULL DEFAULT 0,
            cycle_stake REAL,
            day_pnl REAL,
            win_streak INTEGER NOT NULL DEFAULT 0,
            target_streak INTEGER NOT NULL DEFAULT 3,
            status TEXT NOT NULL DEFAULT 'running',
            stop_reason TEXT,
            periods INTEGER NOT NULL DEFAULT 0,
            pending_plan_json TEXT NOT NULL DEFAULT '',
            policy_json TEXT NOT NULL DEFAULT '{}',
            cycles_today INTEGER NOT NULL DEFAULT 0,
            day_closed INTEGER NOT NULL DEFAULT 0,
            day_close_scope TEXT,
            last_cycle_stop_reason TEXT,
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS message_templates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            name TEXT NOT NULL DEFAULT '',
            lottery_type TEXT NOT NULL,
            bet_type TEXT NOT NULL,
            template_text TEXT NOT NULL,
            config_json TEXT NOT NULL DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'active',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(user_id) REFERENCES users(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS execution_jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            signal_id INTEGER NOT NULL,
            subscription_id INTEGER,
            progression_event_id INTEGER,
            auto_trigger_route_id INTEGER,
            delivery_target_id INTEGER NOT NULL,
            telegram_account_id INTEGER,
            executor_type TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            leg_key TEXT NOT NULL DEFAULT '',
            send_with_job_id INTEGER REFERENCES execution_jobs(id),
            planned_message_text TEXT NOT NULL DEFAULT '',
            stake_plan_json TEXT NOT NULL DEFAULT '{}',
            execute_after TEXT NOT NULL,
            expire_at TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            error_message TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(signal_id) REFERENCES normalized_signals(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(progression_event_id) REFERENCES subscription_progression_events(id),
            FOREIGN KEY(auto_trigger_route_id) REFERENCES auto_trigger_rule_routes(id),
            FOREIGN KEY(delivery_target_id) REFERENCES delivery_targets(id),
            FOREIGN KEY(telegram_account_id) REFERENCES telegram_accounts(id),
            UNIQUE(user_id, idempotency_key)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS execution_attempts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER NOT NULL,
            executor_instance_id TEXT NOT NULL,
            attempt_no INTEGER NOT NULL,
            delivery_status TEXT NOT NULL,
            remote_message_id TEXT,
            raw_result TEXT NOT NULL DEFAULT '{}',
            error_message TEXT,
            executed_at TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(job_id) REFERENCES execution_jobs(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS executor_instances (
            executor_id TEXT PRIMARY KEY,
            version TEXT NOT NULL DEFAULT '',
            capabilities TEXT NOT NULL DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'online',
            last_seen_at TEXT NOT NULL,
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS platform_alert_records (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_key TEXT UNIQUE NOT NULL,
            alert_type TEXT NOT NULL,
            severity TEXT NOT NULL,
            title TEXT NOT NULL,
            message TEXT NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'active',
            first_seen_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL,
            resolved_at TEXT,
            last_sent_at TEXT,
            send_count INTEGER NOT NULL DEFAULT 0,
            occurrence_count INTEGER NOT NULL DEFAULT 1,
            last_error TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS subscription_daily_stats (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            stat_date TEXT NOT NULL,
            user_id INTEGER NOT NULL,
            subscription_id INTEGER NOT NULL,
            source_id INTEGER NOT NULL,
            profit_amount REAL NOT NULL DEFAULT 0,
            loss_amount REAL NOT NULL DEFAULT 0,
            net_profit REAL NOT NULL DEFAULT 0,
            settled_event_count INTEGER NOT NULL DEFAULT 0,
            hit_count INTEGER NOT NULL DEFAULT 0,
            miss_count INTEGER NOT NULL DEFAULT 0,
            refund_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(source_id) REFERENCES signal_sources(id),
            UNIQUE(subscription_id, stat_date)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS subscription_runtime_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            subscription_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            auto_trigger_rule_run_id INTEGER,
            status TEXT NOT NULL DEFAULT 'active',
            play_filter_json TEXT NOT NULL DEFAULT '{}',
            started_signal_id INTEGER,
            started_issue_no TEXT NOT NULL DEFAULT '',
            started_at TEXT NOT NULL,
            start_reason TEXT NOT NULL DEFAULT '',
            ended_at TEXT,
            end_reason TEXT NOT NULL DEFAULT '',
            last_issue_no TEXT NOT NULL DEFAULT '',
            last_result_type TEXT NOT NULL DEFAULT '',
            realized_profit REAL NOT NULL DEFAULT 0,
            realized_loss REAL NOT NULL DEFAULT 0,
            net_profit REAL NOT NULL DEFAULT 0,
            settled_event_count INTEGER NOT NULL DEFAULT 0,
            hit_count INTEGER NOT NULL DEFAULT 0,
            miss_count INTEGER NOT NULL DEFAULT 0,
            refund_count INTEGER NOT NULL DEFAULT 0,
            baseline_reset_at TEXT,
            baseline_reset_note TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(started_signal_id) REFERENCES normalized_signals(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS telegram_daily_report_records (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            report_key TEXT UNIQUE NOT NULL,
            stat_date TEXT NOT NULL,
            target_chat_id TEXT NOT NULL,
            report_type TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'sent',
            send_count INTEGER NOT NULL DEFAULT 0,
            last_sent_at TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS telegram_bot_runtime_state (
            bot_name TEXT PRIMARY KEY,
            last_update_id INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS platform_runtime_settings (
            setting_key TEXT PRIMARY KEY,
            value_json TEXT NOT NULL DEFAULT '{}',
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_rules (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            name TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'active',
            scope_mode TEXT NOT NULL DEFAULT 'selected_subscriptions',
            subscription_ids_json TEXT NOT NULL DEFAULT '[]',
            condition_mode TEXT NOT NULL DEFAULT 'any',
            conditions_json TEXT NOT NULL DEFAULT '[]',
            guard_groups_json TEXT NOT NULL DEFAULT '[]',
            action_json TEXT NOT NULL DEFAULT '{}',
            daily_risk_control_json TEXT NOT NULL DEFAULT '{}',
            cooldown_issues INTEGER NOT NULL DEFAULT 10,
            trigger_mode TEXT NOT NULL DEFAULT 'condition',
            schedule_json TEXT NOT NULL DEFAULT '{}',
            last_triggered_issue_no TEXT NOT NULL DEFAULT '',
            last_triggered_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(user_id) REFERENCES users(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rule_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            subscription_id INTEGER,
            source_id INTEGER,
            predictor_id INTEGER,
            latest_issue_no TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'triggered',
            reason TEXT NOT NULL DEFAULT '',
            matched_conditions_json TEXT NOT NULL DEFAULT '[]',
            snapshot_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(source_id) REFERENCES signal_sources(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_rule_daily_stats (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rule_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            stat_date TEXT NOT NULL,
            profit_amount REAL NOT NULL DEFAULT 0,
            loss_amount REAL NOT NULL DEFAULT 0,
            net_profit REAL NOT NULL DEFAULT 0,
            settled_event_count INTEGER NOT NULL DEFAULT 0,
            hit_count INTEGER NOT NULL DEFAULT 0,
            miss_count INTEGER NOT NULL DEFAULT 0,
            refund_count INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'active',
            stopped_reason TEXT NOT NULL DEFAULT '',
            stopped_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            UNIQUE(rule_id, stat_date)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_rule_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rule_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            subscription_id INTEGER NOT NULL,
            stat_date TEXT NOT NULL,
            window_id TEXT NOT NULL DEFAULT '',
            started_issue_no TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'active',
            stop_reason TEXT NOT NULL DEFAULT '',
            started_at TEXT NOT NULL,
            stopped_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            UNIQUE(rule_id, subscription_id, stat_date, window_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_rule_routes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rule_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            delivery_target_id INTEGER NOT NULL,
            name TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'active',
            sort_order INTEGER NOT NULL DEFAULT 0,
            risk_mode TEXT NOT NULL DEFAULT 'inherit',
            risk_control_json TEXT NOT NULL DEFAULT '{}',
            route_risk_mode TEXT NOT NULL DEFAULT 'inherit_rule',
            route_risk_control_json TEXT NOT NULL DEFAULT '{}',
            subscription_risk_mode TEXT NOT NULL DEFAULT 'inherit_rule',
            subscription_risk_control_json TEXT NOT NULL DEFAULT '{}',
            settlement_mode TEXT NOT NULL DEFAULT 'inherit',
            settlement_policy_json TEXT NOT NULL DEFAULT '{}',
            staking_mode TEXT NOT NULL DEFAULT 'inherit',
            staking_policy_json TEXT NOT NULL DEFAULT '{}',
            play_filter_mode TEXT NOT NULL DEFAULT 'inherit',
            play_filter_json TEXT NOT NULL DEFAULT '{}',
            template_mode TEXT NOT NULL DEFAULT 'target_default',
            template_id INTEGER,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(delivery_target_id) REFERENCES delivery_targets(id),
            FOREIGN KEY(template_id) REFERENCES message_templates(id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_route_daily_stats (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            route_id INTEGER NOT NULL,
            rule_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            stat_date TEXT NOT NULL,
            profit_amount REAL NOT NULL DEFAULT 0,
            loss_amount REAL NOT NULL DEFAULT 0,
            net_profit REAL NOT NULL DEFAULT 0,
            settled_event_count INTEGER NOT NULL DEFAULT 0,
            hit_count INTEGER NOT NULL DEFAULT 0,
            miss_count INTEGER NOT NULL DEFAULT 0,
            refund_count INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'active',
            stopped_reason TEXT NOT NULL DEFAULT '',
            stopped_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(route_id) REFERENCES auto_trigger_rule_routes(id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            UNIQUE(route_id, stat_date)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_route_progression_state (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            route_id INTEGER NOT NULL,
            rule_id INTEGER NOT NULL,
            subscription_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            current_step INTEGER NOT NULL DEFAULT 1,
            last_signal_id INTEGER,
            last_issue_no TEXT NOT NULL DEFAULT '',
            last_result_type TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(route_id) REFERENCES auto_trigger_rule_routes(id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            UNIQUE(route_id, subscription_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_route_subscription_financial_state (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            route_id INTEGER NOT NULL,
            rule_id INTEGER NOT NULL,
            subscription_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            realized_profit REAL NOT NULL DEFAULT 0,
            realized_loss REAL NOT NULL DEFAULT 0,
            net_profit REAL NOT NULL DEFAULT 0,
            threshold_status TEXT NOT NULL DEFAULT '',
            stopped_reason TEXT NOT NULL DEFAULT '',
            baseline_reset_at TEXT,
            baseline_reset_note TEXT NOT NULL DEFAULT '',
            last_settled_event_id INTEGER,
            last_settled_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(route_id) REFERENCES auto_trigger_rule_routes(id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(last_settled_event_id) REFERENCES subscription_progression_events(id),
            UNIQUE(route_id, subscription_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS auto_trigger_route_subscription_runtime_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            route_id INTEGER NOT NULL,
            rule_id INTEGER NOT NULL,
            auto_trigger_rule_run_id INTEGER,
            subscription_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            play_filter_json TEXT NOT NULL DEFAULT '{}',
            started_signal_id INTEGER,
            started_issue_no TEXT NOT NULL DEFAULT '',
            started_at TEXT NOT NULL,
            start_reason TEXT NOT NULL DEFAULT '',
            ended_at TEXT,
            end_reason TEXT NOT NULL DEFAULT '',
            last_issue_no TEXT NOT NULL DEFAULT '',
            last_result_type TEXT NOT NULL DEFAULT '',
            realized_profit REAL NOT NULL DEFAULT 0,
            realized_loss REAL NOT NULL DEFAULT 0,
            net_profit REAL NOT NULL DEFAULT 0,
            settled_event_count INTEGER NOT NULL DEFAULT 0,
            hit_count INTEGER NOT NULL DEFAULT 0,
            miss_count INTEGER NOT NULL DEFAULT 0,
            refund_count INTEGER NOT NULL DEFAULT 0,
            baseline_reset_at TEXT,
            baseline_reset_note TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
            FOREIGN KEY(route_id) REFERENCES auto_trigger_rule_routes(id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(started_signal_id) REFERENCES normalized_signals(id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_execution_jobs_status_time ON execution_jobs(status, execute_after, expire_at)",
        "CREATE INDEX IF NOT EXISTS idx_execution_jobs_user_id_desc ON execution_jobs(user_id, id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_execution_jobs_target_user_desc ON execution_jobs(delivery_target_id, user_id, id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_execution_attempts_job ON execution_attempts(job_id, attempt_no)",
        "CREATE INDEX IF NOT EXISTS idx_execution_attempts_status_job ON execution_attempts(delivery_status, job_id, id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_platform_alert_records_status_seen ON platform_alert_records(status, last_seen_at)",
        "CREATE INDEX IF NOT EXISTS idx_signal_sources_owner ON signal_sources(owner_user_id, status)",
        "CREATE INDEX IF NOT EXISTS idx_source_raw_items_source_id_desc ON source_raw_items(source_id, id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_source_raw_items_source_status ON source_raw_items(source_id, parse_status)",
        "CREATE INDEX IF NOT EXISTS idx_normalized_signals_source_id_desc ON normalized_signals(source_id, id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_normalized_signals_source_issue_numeric ON normalized_signals(source_id, lottery_type, CAST(issue_no AS INTEGER))",
        "CREATE INDEX IF NOT EXISTS idx_normalized_signals_source_status ON normalized_signals(source_id, status)",
        "CREATE INDEX IF NOT EXISTS idx_normalized_signals_source_issue_metric ON normalized_signals(source_id, lottery_type, issue_no, bet_type)",
        "CREATE INDEX IF NOT EXISTS idx_normalized_signals_raw_item ON normalized_signals(source_raw_item_id, id)",
        "CREATE INDEX IF NOT EXISTS idx_source_raw_items_source_external ON source_raw_items(source_id, external_item_id)",
        "CREATE INDEX IF NOT EXISTS idx_source_raw_items_source_issue_published ON source_raw_items(source_id, issue_no, published_at)",
        "CREATE INDEX IF NOT EXISTS idx_telegram_accounts_user ON telegram_accounts(user_id, status)",
        "CREATE INDEX IF NOT EXISTS idx_delivery_targets_user ON delivery_targets(user_id, status)",
        "CREATE INDEX IF NOT EXISTS idx_user_subscriptions_user ON user_subscriptions(user_id, status)",
        "CREATE INDEX IF NOT EXISTS idx_subscription_financial_state_user ON subscription_financial_state(user_id)",
        "CREATE INDEX IF NOT EXISTS idx_subscription_daily_stats_date_user ON subscription_daily_stats(stat_date, user_id)",
        "CREATE INDEX IF NOT EXISTS idx_subscription_daily_stats_date_net ON subscription_daily_stats(stat_date, net_profit)",
        "CREATE INDEX IF NOT EXISTS idx_subscription_runtime_runs_subscription ON subscription_runtime_runs(subscription_id, user_id, started_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_progression_events_settled_time ON subscription_progression_events(status, settled_at, user_id, subscription_id)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_rules_user_status ON auto_trigger_rules(user_id, status)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_events_user_time ON auto_trigger_events(user_id, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_rule_daily_stats_user_date ON auto_trigger_rule_daily_stats(user_id, stat_date, status)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_rule_runs_subscription ON auto_trigger_rule_runs(subscription_id, user_id, id)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_rule_routes_rule_status ON auto_trigger_rule_routes(rule_id, status, sort_order)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_route_daily_stats_user_date ON auto_trigger_route_daily_stats(user_id, stat_date, status)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_route_progression_state_route ON auto_trigger_route_progression_state(route_id, subscription_id)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_route_subscription_financial ON auto_trigger_route_subscription_financial_state(route_id, subscription_id, user_id)",
        "CREATE INDEX IF NOT EXISTS idx_auto_trigger_route_subscription_runs ON auto_trigger_route_subscription_runtime_runs(route_id, subscription_id, user_id, status)",
    ]

    def __init__(
        self,
        db_path: str = "pc28touzhu.db",
        *,
        busy_timeout_seconds: float = DEFAULT_SQLITE_BUSY_TIMEOUT_SECONDS,
    ):
        self.db_path = db_path
        self.busy_timeout_seconds = max(0.0, float(busy_timeout_seconds))
        self._transaction_connection: Optional[sqlite3.Connection] = None

    @contextmanager
    def _connect(self):
        if self._transaction_connection is not None:
            yield self._transaction_connection
            return
        busy_timeout_ms = int(round(self.busy_timeout_seconds * 1000))
        conn = sqlite3.connect(self.db_path, timeout=self.busy_timeout_seconds)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
            conn.execute("PRAGMA foreign_keys = ON")
            with conn:
                yield conn
        finally:
            conn.close()

    @contextmanager
    def transaction(self):
        """多步派单、停轮与结算共享事务；绑定仓储只在当前调用中使用。"""
        if self._transaction_connection is not None:
            conn = self._transaction_connection
            conn.execute("SAVEPOINT pc28_unit")
            try:
                yield self
            except BaseException:
                conn.execute("ROLLBACK TO pc28_unit")
                conn.execute("RELEASE pc28_unit")
                raise
            else:
                conn.execute("RELEASE pc28_unit")
            return
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            bound = copy.copy(self)
            bound._transaction_connection = conn
            yield bound

    def initialize_database(self) -> None:
        with self._connect() as conn:
            cursor = conn.cursor()
            for ddl in self.SCHEMA_SQL:
                cursor.execute(ddl)
            self._ensure_user_telegram_columns(conn)
            self._ensure_user_auth_columns(conn)
            self._ensure_telegram_account_columns(conn)
            self._ensure_delivery_target_columns(conn)
            self._ensure_message_template_columns(conn)
            self._ensure_execution_job_columns(conn)
            self._ensure_execution_safety_columns(conn)
            self._ensure_progression_event_columns(conn)
            self._ensure_progression_event_route_indexes(conn)
            self._ensure_subscription_financial_state_columns(conn)
            self._ensure_subscription_cycle_state_columns(conn)
            self._ensure_progression_event_leg_column(conn)
            self._ensure_user_subscription_columns(conn)
            self._rebuild_user_subscriptions_without_source_unique(conn)
            self._ensure_subscription_launch_columns(conn)
            self._ensure_subscription_runtime_run_columns(conn)
            self._ensure_auto_trigger_rule_columns(conn)
            self._ensure_auto_trigger_rule_run_columns(conn)
            self._ensure_auto_trigger_rule_route_columns(conn)
            self._ensure_route_runtime_run_columns(conn)
            self._ensure_normalized_signal_columns(conn)
            self._ensure_dispatch_lookup_indexes(conn)
            self._ensure_user_telegram_indexes(conn)
            self._ensure_auto_trigger_cycle_tables(conn)
            self._ensure_auto_trigger_lab_origins(conn)
            self._ensure_execution_contract_tables(conn)
            from pc28touzhu.services.execution_observation import initialize as observation_schema
            observation_schema(conn)
            ensure_profit_reporting(conn)
            from pc28touzhu.services.strategy_live import initialize as live_schema
            live_schema(conn)
            self._migrate_legacy_cycle_states(conn)
            conn.commit()

    @staticmethod
    def _ensure_execution_contract_tables(conn: sqlite3.Connection) -> None:
        """Add v2 facts after legacy event-table rebuilds; never backfill old money."""
        columns = {row['name'] for row in conn.execute('PRAGMA table_info(subscription_progression_events)')}
        additions = {
            'execution_contract_version': 'INTEGER NOT NULL DEFAULT 1',
            'admission_stat_date': "TEXT NOT NULL DEFAULT ''",
            'accounting_stat_date': "TEXT NOT NULL DEFAULT ''",
            'draw_open_at': 'TEXT', 'result_available_at': 'TEXT',
            'execution_snapshot_json': "TEXT NOT NULL DEFAULT '{}'",
            'risk_accounted_version': 'INTEGER NOT NULL DEFAULT 0',
            'risk_group_id': 'INTEGER',
            'execution_permission_json': "TEXT NOT NULL DEFAULT '{}'",
        }
        for column, definition in additions.items():
            if column not in columns:
                conn.execute('ALTER TABLE subscription_progression_events ADD COLUMN '+column+' '+definition)
        conn.execute('''CREATE TABLE IF NOT EXISTS auto_trigger_risk_days (
            user_id INTEGER NOT NULL, rule_id INTEGER NOT NULL, route_id INTEGER NOT NULL DEFAULT 0,
            contract_version INTEGER NOT NULL CHECK(contract_version=2), stat_date TEXT NOT NULL,
            profit_cents INTEGER NOT NULL DEFAULT 0, loss_cents INTEGER NOT NULL DEFAULT 0,
            net_cents INTEGER NOT NULL DEFAULT 0, settled_event_count INTEGER NOT NULL DEFAULT 0,
            hit_count INTEGER NOT NULL DEFAULT 0, miss_count INTEGER NOT NULL DEFAULT 0,
            refund_count INTEGER NOT NULL DEFAULT 0, financial_hit_count INTEGER NOT NULL DEFAULT 0,
            financial_miss_count INTEGER NOT NULL DEFAULT 0, financial_refund_count INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'active', stopped_reason TEXT NOT NULL DEFAULT '',
            stopped_at TEXT, cause_event_id INTEGER, revision INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
            PRIMARY KEY(user_id,rule_id,route_id,contract_version,stat_date),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id) ON DELETE CASCADE)''')
        conn.execute('''CREATE TABLE IF NOT EXISTS auto_trigger_risk_groups (
            id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, rule_id INTEGER NOT NULL,
            route_id INTEGER NOT NULL DEFAULT 0, subscription_id INTEGER NOT NULL,
            contract_version INTEGER NOT NULL CHECK(contract_version=2), period_key TEXT NOT NULL,
            issue_no TEXT NOT NULL, member_event_ids_json TEXT NOT NULL,
            draw_open_at TEXT, accounting_stat_date TEXT NOT NULL DEFAULT '',
            net_cents INTEGER NOT NULL DEFAULT 0, settled_event_count INTEGER NOT NULL DEFAULT 0,
            financial_result TEXT NOT NULL DEFAULT '', completed_at TEXT,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
            UNIQUE(user_id,rule_id,route_id,subscription_id,contract_version,period_key),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id) ON DELETE CASCADE,
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id) ON DELETE CASCADE)''')
        conn.execute('''CREATE TABLE IF NOT EXISTS auto_trigger_execution_contract_switches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,user_id INTEGER NOT NULL,rule_id INTEGER NOT NULL,
            request_id TEXT NOT NULL,effective_stat_date TEXT NOT NULL,
            source_contract_json TEXT NOT NULL,target_contract_json TEXT NOT NULL,
            manifest_hash TEXT NOT NULL,manifest_json TEXT NOT NULL,applied_at TEXT NOT NULL,
            UNIQUE(user_id,request_id),UNIQUE(user_id,rule_id,effective_stat_date),
            FOREIGN KEY(user_id) REFERENCES users(id))''')
        conn.execute('''CREATE INDEX IF NOT EXISTS idx_execution_risk_events
            ON subscription_progression_events(user_id,auto_trigger_rule_id,execution_contract_version,
                accounting_stat_date,auto_trigger_route_id) WHERE execution_contract_version=2''')
        conn.execute('''CREATE INDEX IF NOT EXISTS idx_execution_risk_group_members
            ON subscription_progression_events(risk_group_id,id) WHERE risk_group_id IS NOT NULL''')
        conn.execute('''CREATE INDEX IF NOT EXISTS idx_execution_pending_scope
            ON subscription_progression_events(user_id,auto_trigger_rule_id,execution_contract_version,status,issue_no)
            WHERE execution_contract_version=2''')
        group_columns={row['name'] for row in conn.execute('PRAGMA table_info(auto_trigger_risk_groups)')}
        for column,definition in {'risk_evaluated_at':'TEXT','risk_outcome_json':"TEXT NOT NULL DEFAULT '{}'"}.items():
            if column not in group_columns:conn.execute('ALTER TABLE auto_trigger_risk_groups ADD COLUMN '+column+' '+definition)
        day_columns={row['name'] for row in conn.execute('PRAGMA table_info(auto_trigger_risk_days)')}
        if 'financial_net_cents' not in day_columns:
            conn.execute('ALTER TABLE auto_trigger_risk_days ADD COLUMN financial_net_cents INTEGER NOT NULL DEFAULT 0')
        for table in ('auto_trigger_rule_runs','auto_trigger_route_subscription_runtime_runs',
                      'subscription_runtime_runs','auto_trigger_cycle_sessions','auto_trigger_cycle_states'):
            present={row['name'] for row in conn.execute('PRAGMA table_info('+table+')')}
            for column,definition in {'blocked_stat_date':"TEXT NOT NULL DEFAULT ''",'stop_scope':"TEXT NOT NULL DEFAULT ''",'cause_event_id':'INTEGER'}.items():
                if column not in present:conn.execute('ALTER TABLE '+table+' ADD COLUMN '+column+' '+definition)

    @staticmethod
    def _execution_switch_schema_ready(conn):
        return bool(conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='auto_trigger_execution_contract_switches'").fetchone())

    def execution_contract_switch(self, *, user_id,rule_id):
        with self._connect() as conn:
            if not self._execution_switch_schema_ready(conn):return None
            row=conn.execute('''SELECT * FROM auto_trigger_execution_contract_switches
                WHERE user_id=? AND rule_id=? ORDER BY effective_stat_date DESC,id DESC LIMIT 1''',(user_id,rule_id)).fetchone()
            if not row:return None
            return dict(effective_stat_date=row['effective_stat_date'],applied_at=row['applied_at'],
                source_contract=_safe_json_loads(row['source_contract_json']),
                target_contract=_safe_json_loads(row['target_contract_json']),request_id=row['request_id'])

    def execution_contract_for_day(self, *, user_id,rule_id,stat_date,route_id=0):
        """Resolve history by the recorded boundary; an explicit version bypasses this."""
        with self._connect() as conn:
            row=conn.execute('SELECT daily_risk_control_json FROM auto_trigger_rules WHERE id=? AND user_id=?',
                (rule_id,user_id)).fetchone()
            current=_execution_contract_identity(_safe_json_loads(row[0]) if row else {})
            if route_id:
                route=conn.execute('SELECT route_risk_mode,route_risk_control_json FROM auto_trigger_rule_routes WHERE id=? AND user_id=? AND rule_id=?',
                    (route_id,user_id,rule_id)).fetchone()
                if not route:raise ValueError('路由不属于指定规则或用户')
                if current['execution_contract_version']==1 and route['route_risk_mode']=='override':
                    current=_execution_contract_identity(_safe_json_loads(route['route_risk_control_json']))
            if not self._execution_switch_schema_ready(conn):return current
            changes=conn.execute('''SELECT * FROM auto_trigger_execution_contract_switches
                WHERE user_id=? AND rule_id=? ORDER BY effective_stat_date,id''',(user_id,rule_id)).fetchall()
            if not changes:return current
            first_manifest=_safe_json_loads(changes[0]['manifest_json'])
            selected=((first_manifest.get('source_route_contracts') or {}).get(str(route_id)) if route_id else None)
            selected=selected or _safe_json_loads(changes[0]['source_contract_json'])
            for change in changes:
                if stat_date<change['effective_stat_date']:break
                selected=_safe_json_loads(change['target_contract_json'])
            return selected

    @staticmethod
    def _execution_rule_has_history(conn,*,user_id,rule_id):
        if conn.execute('''SELECT 1 FROM subscription_progression_events e
                LEFT JOIN auto_trigger_rule_routes r ON r.id=e.auto_trigger_route_id AND r.user_id=e.user_id
                LEFT JOIN auto_trigger_rule_runs t ON t.id=e.auto_trigger_rule_run_id AND t.user_id=e.user_id
                WHERE e.user_id=? AND (e.auto_trigger_rule_id=? OR r.rule_id=? OR t.rule_id=?) LIMIT 1''',
                (user_id,rule_id,rule_id,rule_id)).fetchone():return True
        for table,column in (('auto_trigger_events','rule_id'),('auto_trigger_rule_runs','rule_id'),
                             ('auto_trigger_rule_daily_stats','rule_id'),('auto_trigger_risk_days','rule_id'),
                             ('auto_trigger_execution_contract_switches','rule_id')):
            if conn.execute('SELECT 1 FROM '+table+' WHERE user_id=? AND '+column+'=? LIMIT 1',(user_id,rule_id)).fetchone():
                return True
        return False

    def _guard_execution_contract_update(self,conn,*,user_id,rule_id,control,routes):
        current=conn.execute('SELECT daily_risk_control_json FROM auto_trigger_rules WHERE id=? AND user_id=?',
            (rule_id,user_id)).fetchone()
        if not current:return
        old_control=_safe_json_loads(current[0]);new_control=control or {}
        changed=_execution_contract_identity(old_control)!=_execution_contract_identity(new_control)
        for route in routes or []:
            if not route.get('id'):continue
            old=conn.execute('SELECT route_risk_control_json,route_risk_mode FROM auto_trigger_rule_routes WHERE id=? AND rule_id=? AND user_id=?',
                (route['id'],rule_id,user_id)).fetchone()
            if old:
                old_route=_safe_json_loads(old[0]);new_route=route.get('route_risk_control') or {}
                old_identity=(_execution_contract_identity(old_control) if contract_version(old_control)==2 or old['route_risk_mode']!='override' else _execution_contract_identity(old_route))
                new_identity=(_execution_contract_identity(new_control) if contract_version(new_control)==2 or route.get('route_risk_mode')!='override' else _execution_contract_identity(new_route))
                changed|=old_identity!=new_identity
        if changed and self._execution_rule_has_history(conn,user_id=user_id,rule_id=rule_id):
            raise ExecutionContractError('execution_contract_locked','规则已有执行历史，不能通过普通保存修改执行版本或日期口径；请使用受控切换或新建规则')

    def check_auto_trigger_execution_contract_change(self,*,user_id,rule_id,control,routes):
        with self._connect() as conn:
            self._guard_execution_contract_update(conn,user_id=user_id,rule_id=rule_id,control=control,routes=routes)

    @staticmethod
    def _execution_switch_config(rule):
        fields=('id','user_id','name','status','scope_mode','subscription_ids','condition_mode','conditions',
            'guard_groups','action','daily_risk_control','cooldown_issues','trigger_mode','schedule','cycle_policy','routes')
        return {key:rule.get(key) for key in fields}

    def _execution_switch_config_hash(self,rule):
        selected=set(rule.get('subscription_ids') or [])
        subscriptions=[sub for sub in self.list_subscriptions(user_id=rule['user_id'])
            if sub['id'] in selected or rule.get('scope_mode')=='all_subscriptions' and sub['status']!='archived']
        frozen=[]
        for sub in subscriptions:
            source=self.get_source(sub['source_id'])
            frozen.append(dict(subscription={key:sub.get(key) for key in ('id','source_id','status','launch_mode','strategy')},
                source_hash=_execution_manifest_hash({key:(source or {}).get(key) for key in
                    ('id','owner_user_id','source_type','status','visibility','config')})))
        return _execution_manifest_hash(dict(rule=self._execution_switch_config(rule),subscriptions=frozen))

    @staticmethod
    def _execution_route_contracts(rule):
        parent=rule.get('daily_risk_control') or {}
        return {str(route['id']):_execution_contract_identity(route.get('route_risk_control') or {})
            if contract_version(parent)==1 and route.get('route_risk_mode')=='override'
            else _execution_contract_identity(parent) for route in rule['routes']}

    def _execution_switch_blockers(self,conn,rule,effective_day):
        uid,rid=rule['user_id'],rule['id'];blockers=[]
        def block(code,message):blockers.append(dict(code=code,message=message))
        if rule['status']!='inactive':block('rule_active','切换前必须停用规则')
        if contract_version(rule.get('daily_risk_control') or {})!=1:block('already_current','规则已使用当前执行口径')
        required={'auto_trigger_execution_contract_switches':set(),'auto_trigger_risk_groups':{'completed_at'},
            'auto_trigger_risk_days':set(),'subscription_progression_events':{'execution_contract_version','admission_stat_date','accounting_stat_date'}}
        if any(not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone()
                or not columns.issubset({row['name'] for row in conn.execute('PRAGMA table_info('+table+')')})
                for table,columns in required.items()):
            block('switch_schema_missing','请先部署加法数据库结构，再准备切换')
            return blockers
        owned_events='''FROM subscription_progression_events e
            LEFT JOIN auto_trigger_rule_routes r ON r.id=e.auto_trigger_route_id AND r.user_id=e.user_id
            LEFT JOIN auto_trigger_rule_runs t ON t.id=e.auto_trigger_rule_run_id AND t.user_id=e.user_id
            WHERE e.user_id=? AND (e.auto_trigger_rule_id=? OR r.rule_id=? OR t.rule_id=?)'''
        owner_args=(uid,rid,rid,rid)
        if conn.execute("SELECT 1 "+owned_events+" AND e.status IN ('pending','placed') LIMIT 1",owner_args).fetchone():
            block('unfinished_events','仍有未发送或已发送待结算事件')
        if conn.execute('''SELECT 1 FROM execution_jobs j LEFT JOIN subscription_progression_events e ON e.id=j.progression_event_id
                LEFT JOIN auto_trigger_rule_routes r ON r.id=j.auto_trigger_route_id
                WHERE j.user_id=? AND (e.auto_trigger_rule_id=? OR r.rule_id=?)
                AND (j.status IN ('pending','sending','unconfirmed') OR j.status='failed' AND j.retry_eligible=1) LIMIT 1''',(uid,rid,rid)).fetchone():
            block('unfinished_jobs','仍有待发送、发送中、结果不明或待重试任务')
        if conn.execute('SELECT 1 FROM auto_trigger_risk_groups WHERE user_id=? AND rule_id=? AND completed_at IS NULL LIMIT 1',(uid,rid)).fetchone():
            block('open_risk_groups','仍有未完成的逻辑下注组')
        for table,status in (('auto_trigger_rule_runs','active'),('auto_trigger_route_subscription_runtime_runs','active'),
                             ('auto_trigger_cycle_sessions','running'),('auto_trigger_cycle_states','running')):
            if conn.execute('SELECT 1 FROM '+table+' WHERE user_id=? AND rule_id=? AND status=? LIMIT 1',(uid,rid,status)).fetchone():
                block('active_runtime','仍有运行中的轮次，先结束并等待结算完成');break
        if conn.execute('''SELECT 1 FROM subscription_runtime_runs s JOIN auto_trigger_rule_runs r ON r.id=s.auto_trigger_rule_run_id
                WHERE s.user_id=? AND r.rule_id=? AND s.status='active' LIMIT 1''',(uid,rid)).fetchone():
            block('active_subscription_runtime','仍有运行中的方案轮次')
        if conn.execute("SELECT 1 FROM auto_trigger_cycle_states WHERE user_id=? AND rule_id=? AND pending_plan_json NOT IN ('','{}','null') LIMIT 1",(uid,rid)).fetchone():
            block('pending_cycle_plan','仍有未完成的过关期计划')
        if conn.execute('SELECT 1 '+owned_events+''' AND (e.admission_stat_date=? OR e.accounting_stat_date=? OR e.auto_trigger_stat_date=?
                     OR date(e.created_at,'+8 hours')=? OR date(e.settled_at,'+8 hours')=?) LIMIT 1''',
                (*owner_args,effective_day,effective_day,effective_day,effective_day,effective_day)).fetchone():
            block('mixed_day_events','计划生效日已有事件，不能在同一自然日混用执行口径')
        if any(conn.execute('SELECT 1 FROM '+table+' WHERE user_id=? AND rule_id=? AND stat_date=? LIMIT 1',
                (uid,rid,effective_day)).fetchone() for table in ('auto_trigger_rule_daily_stats','auto_trigger_risk_days')):
            block('mixed_day_ledger','计划生效日已有风险账，不能清空或重解释历史金额')
        return blockers

    def preview_execution_contract_switch(self, *, user_id,rule_id,effective_stat_date,request_id,now=None):
        if self._transaction_connection is None:
            # A preview must never create a missing database or initialize schema.
            connection=sqlite3.connect(Path(self.db_path).resolve().as_uri()+'?mode=ro',uri=True,
                timeout=self.busy_timeout_seconds)
            connection.row_factory=sqlite3.Row
            try:
                connection.execute('PRAGMA query_only=ON');connection.execute('BEGIN')
                bound=copy.copy(self);bound._transaction_connection=connection
                return bound.preview_execution_contract_switch(user_id=user_id,rule_id=rule_id,
                    effective_stat_date=effective_stat_date,request_id=request_id,now=now)
            finally:connection.close()
        now=now or _utc_now_iso();today=shanghai_day(now)
        if type(user_id) is not int or user_id<=0 or type(rule_id) is not int or rule_id<=0:
            raise ExecutionContractError('invalid_input','用户和规则编号须为正整数',status_code=400)
        try:effective=date.fromisoformat(effective_stat_date).isoformat()
        except (TypeError,ValueError):raise ExecutionContractError('invalid_input','生效日须为 YYYY-MM-DD',status_code=400)
        if effective!=effective_stat_date or effective<=today:
            raise ExecutionContractError('invalid_effective_date','必须提前选择未来的上海自然日')
        if not isinstance(request_id,str) or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}',request_id):
            raise ExecutionContractError('invalid_input','请求编号无效',status_code=400)
        with self._connect() as conn:
            rule=self.get_auto_trigger_rule(rule_id)
            if not rule or rule['user_id']!=user_id:
                raise ExecutionContractError('not_found','规则不存在或不属于当前账号',status_code=404)
            target=dict(rule['daily_risk_control'],execution_contract_version=2,stat_date_basis='draw',admission_date_basis='decision')
            route_controls={str(route['id']):dict(route.get('route_risk_control') or {},execution_contract_version=2,
                stat_date_basis='draw',admission_date_basis='decision') for route in rule['routes'] if route.get('route_risk_mode')=='override'}
            manifest=dict(schema_version=1,user_id=user_id,rule_id=rule_id,request_id=request_id,
                database_identity=str(Path(self.db_path).resolve()),effective_stat_date=effective,prepared_at=now,
                source_contract=_execution_contract_identity(rule['daily_risk_control']),
                source_route_contracts=self._execution_route_contracts(rule),
                target_contract=_execution_contract_identity(target),target_risk_control=target,target_route_controls=route_controls,
                rule_name=rule['name'],config_hash=self._execution_switch_config_hash(rule))
            manifest['manifest_hash']=_execution_manifest_hash(manifest)
            blockers=self._execution_switch_blockers(conn,rule,effective)
            return dict(eligible=not blockers,blockers=blockers,manifest=manifest,
                message='仅生成预检清单；须在计划生效日显式执行，届时重新核验，规则保持停用')

    def apply_execution_contract_switch(self, *, user_id,rule_id,manifest,now=None):
        now=now or _utc_now_iso();today=shanghai_day(now)
        fields={'schema_version','user_id','rule_id','request_id','database_identity','effective_stat_date','prepared_at',
            'source_contract','source_route_contracts','target_contract','target_risk_control','target_route_controls','rule_name','config_hash','manifest_hash'}
        if (not isinstance(manifest,dict) or set(manifest)!=fields or type(manifest.get('schema_version')) is not int
                or manifest['schema_version']!=1 or type(manifest.get('user_id')) is not int or type(manifest.get('rule_id')) is not int):
            raise ExecutionContractError('invalid_switch_manifest','切换清单格式无效')
        if (type(user_id) is not int or type(rule_id) is not int or manifest['user_id']!=user_id or manifest['rule_id']!=rule_id
                or manifest['database_identity']!=str(Path(self.db_path).resolve())):
            raise ExecutionContractError('switch_owner_mismatch','切换清单与数据库、用户或规则不一致')
        expected_hash=_execution_manifest_hash({key:value for key,value in manifest.items() if key!='manifest_hash'})
        if expected_hash!=manifest['manifest_hash']:
            raise ExecutionContractError('invalid_switch_manifest','切换清单已被修改，请重新预检')
        with self.transaction() as unit:
            with unit._connect() as conn:
                if not self._execution_switch_schema_ready(conn):
                    raise ExecutionContractError('switch_schema_missing','数据库尚未安装切换审计结构')
                prior=conn.execute('SELECT * FROM auto_trigger_execution_contract_switches WHERE user_id=? AND request_id=?',
                    (user_id,manifest['request_id'])).fetchone()
                rule=unit.get_auto_trigger_rule(rule_id)
                if not rule or rule['user_id']!=user_id:
                    raise ExecutionContractError('not_found','规则不存在或不属于当前账号',status_code=404)
                if prior:
                    if prior['manifest_hash']!=expected_hash:raise ExecutionContractError('request_conflict','相同请求编号对应不同切换清单')
                    return dict(applied=False,item=rule,effective_stat_date=prior['effective_stat_date'])
                effective=manifest['effective_stat_date']
                if effective!=today or shanghai_day(manifest['prepared_at'])>=effective:
                    raise ExecutionContractError('invalid_effective_date','只能在提前约定的上海自然日执行；错过日期请重新预检')
                if unit._execution_switch_config_hash(rule)!=manifest['config_hash']:
                    raise ExecutionContractError('stale_switch_manifest','规则或路由配置已变化，请重新预检')
                target=dict(rule['daily_risk_control'],execution_contract_version=2,stat_date_basis='draw',admission_date_basis='decision')
                target_routes={str(route['id']):dict(route.get('route_risk_control') or {},execution_contract_version=2,
                    stat_date_basis='draw',admission_date_basis='decision') for route in rule['routes'] if route.get('route_risk_mode')=='override'}
                if (manifest['target_risk_control']!=target or manifest['target_route_controls']!=target_routes
                        or manifest['source_contract']!=_execution_contract_identity(rule['daily_risk_control'])
                        or manifest['source_route_contracts']!=self._execution_route_contracts(rule)
                        or manifest['target_contract']!=_execution_contract_identity(target)):
                    raise ExecutionContractError('invalid_switch_manifest','切换清单只能修改版本与日期口径')
                blockers=unit._execution_switch_blockers(conn,rule,effective)
                if blockers:raise ExecutionContractError(blockers[0]['code'],blockers[0]['message'])
                conn.execute('UPDATE auto_trigger_rules SET daily_risk_control_json=?,updated_at=? WHERE id=? AND user_id=?',
                    (_safe_json_dumps(target),now,rule_id,user_id))
                for route_id,control in target_routes.items():
                    conn.execute('UPDATE auto_trigger_rule_routes SET route_risk_control_json=?,risk_control_json=?,updated_at=? WHERE id=? AND user_id=? AND rule_id=?',
                        (_safe_json_dumps(control),_safe_json_dumps(control),now,int(route_id),user_id,rule_id))
                conn.execute('''INSERT INTO auto_trigger_execution_contract_switches(user_id,rule_id,request_id,effective_stat_date,
                    source_contract_json,target_contract_json,manifest_hash,manifest_json,applied_at) VALUES(?,?,?,?,?,?,?,?,?)''',
                    (user_id,rule_id,manifest['request_id'],effective,_safe_json_dumps(manifest['source_contract']),
                     _safe_json_dumps(manifest['target_contract']),expected_hash,_safe_json_dumps(manifest),now))
                return dict(applied=True,item=unit.get_auto_trigger_rule(rule_id),effective_stat_date=effective)

    @staticmethod
    def _ensure_auto_trigger_lab_origins(conn) -> None:
        # Independent provenance/receipt: deleting a rule or lab never destroys it.
        conn.execute('''CREATE TABLE IF NOT EXISTS auto_trigger_lab_origins (
            rule_id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL,
            request_id TEXT NOT NULL, request_hash TEXT NOT NULL,
            source_batch_id INTEGER NOT NULL, source_experiment_id INTEGER NOT NULL,
            source_favorite_id INTEGER, snapshot_json TEXT NOT NULL,
            receipt_json TEXT NOT NULL, created_at TEXT NOT NULL,
            UNIQUE(user_id,request_id))''')
        for field in ('source_batch_id', 'source_experiment_id', 'source_favorite_id'):
            conn.execute('CREATE INDEX IF NOT EXISTS auto_trigger_lab_' + field +
                         ' ON auto_trigger_lab_origins(user_id,' + field + ',rule_id)')

    def get_auto_trigger_lab_receipt(self, user_id: int, request_id: str):
        return self._fetch_one('SELECT * FROM auto_trigger_lab_origins WHERE user_id=? AND request_id=?',
                               (user_id, request_id))

    def get_auto_trigger_lab_origin(self, user_id: int, rule_id: int):
        return self._fetch_one('SELECT * FROM auto_trigger_lab_origins WHERE user_id=? AND rule_id=?',
                               (user_id,rule_id))

    def get_auto_trigger_lab_origins_for_rules(self, user_id: int, rule_ids):
        rows=[]
        for offset in range(0,len(rule_ids),400):
            ids=rule_ids[offset:offset+400]
            rows.extend(self._fetch_all('SELECT * FROM auto_trigger_lab_origins WHERE user_id=? AND rule_id IN ('+
                         ','.join('?' for _ in ids)+')',tuple([user_id]+ids)))
        return rows

    def save_auto_trigger_lab_origin(self, *, rule_id, user_id, request_id, request_hash,
                                    source_batch_id, source_experiment_id, source_favorite_id,
                                    snapshot, receipt, created_at):
        with self._connect() as conn:
            conn.execute('''INSERT INTO auto_trigger_lab_origins
                (rule_id,user_id,request_id,request_hash,source_batch_id,source_experiment_id,
                 source_favorite_id,snapshot_json,receipt_json,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)''',
                (rule_id,user_id,request_id,request_hash,source_batch_id,source_experiment_id,
                 source_favorite_id,_safe_json_dumps(snapshot),_safe_json_dumps(receipt),created_at))

    def list_auto_trigger_lab_origins(self, user_id: int, *, experiment_id=None, favorite_id=None,
                                     before_rule_id=None, limit=None):
        query = 'SELECT * FROM auto_trigger_lab_origins WHERE user_id=?'
        params = [user_id]
        for field, value in (('source_experiment_id',experiment_id),('source_favorite_id',favorite_id)):
            if value is not None:
                query += ' AND ' + field + '=?'; params.append(value)
        if before_rule_id is not None:
            query += ' AND rule_id<?'; params.append(before_rule_id)
        query += ' ORDER BY rule_id DESC'
        if limit is not None:
            query += ' LIMIT ?'; params.append(limit)
        return self._fetch_all(query,tuple(params))

    def list_rule_lab_available_sources(self, user_id: int):
        rows = self._fetch_all("SELECT * FROM signal_sources WHERE owner_user_id=? OR visibility='public' ORDER BY id", (user_id,))
        return [self._serialize_source_row(row) for row in rows]

    def _ensure_subscription_cycle_state_columns(self, conn: sqlite3.Connection) -> None:
        """过关玩法周期状态：补上收工开关需要的列（老库用 ALTER 添加）。"""
        existing = {
            str(row["name"])
            for row in conn.execute("PRAGMA table_info(subscription_cycle_states)").fetchall()
        }
        column_definitions = {
            "cycles_today": "ALTER TABLE subscription_cycle_states ADD COLUMN cycles_today INTEGER NOT NULL DEFAULT 0",
            "day_closed": "ALTER TABLE subscription_cycle_states ADD COLUMN day_closed INTEGER NOT NULL DEFAULT 0",
            "day_close_scope": "ALTER TABLE subscription_cycle_states ADD COLUMN day_close_scope TEXT",
            "last_cycle_stop_reason": "ALTER TABLE subscription_cycle_states ADD COLUMN last_cycle_stop_reason TEXT",
            "owner_version": "ALTER TABLE subscription_cycle_states ADD COLUMN owner_version INTEGER NOT NULL DEFAULT 0",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing:
                conn.execute(ddl)

    def _normalize_cycle_state_row(self, state: Dict[str, Any]) -> Dict[str, Any]:
        """把周期状态行里需要转换类型的字段补齐（兼容老库缺列的情况）。"""
        state["pending_plan"] = _safe_json_loads(state.get("pending_plan_json")) or None
        state["policy"] = _safe_json_loads(state.get("policy_json") or "{}")
        state["cycles_today"] = int(state.get("cycles_today") or 0)
        state["day_closed"] = bool(state.get("day_closed"))
        return state

    def _ensure_auto_trigger_cycle_tables(self, conn: sqlite3.Connection) -> None:
        """加性隔离：旧表专属于手动，自动状态和启动次数单独保存。"""
        route_columns = {str(row['name']) for row in conn.execute('PRAGMA table_info(auto_trigger_rule_routes)')}
        if 'is_implicit' not in route_columns:
            conn.execute('ALTER TABLE auto_trigger_rule_routes ADD COLUMN is_implicit INTEGER NOT NULL DEFAULT 0')
        conn.execute('''CREATE UNIQUE INDEX IF NOT EXISTS idx_auto_trigger_implicit_target
                        ON auto_trigger_rule_routes(rule_id, delivery_target_id) WHERE is_implicit=1''')
        conn.execute('''CREATE TABLE IF NOT EXISTS auto_trigger_cycle_states (
            rule_id INTEGER NOT NULL, subscription_id INTEGER NOT NULL, route_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL, rule_run_id INTEGER, stat_date TEXT NOT NULL DEFAULT '',
            balance REAL NOT NULL DEFAULT 0, cycle_stake REAL, day_pnl REAL,
            win_streak INTEGER NOT NULL DEFAULT 0, target_streak INTEGER NOT NULL DEFAULT 3,
            status TEXT NOT NULL DEFAULT 'running', stop_reason TEXT, periods INTEGER NOT NULL DEFAULT 0,
            pending_plan_json TEXT NOT NULL DEFAULT '', policy_json TEXT NOT NULL DEFAULT '{}',
            cycles_today INTEGER NOT NULL DEFAULT 0, day_closed INTEGER NOT NULL DEFAULT 0,
            day_close_scope TEXT, last_cycle_stop_reason TEXT, updated_at TEXT NOT NULL,
            PRIMARY KEY(rule_id, subscription_id, route_id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(user_id) REFERENCES users(id))''')
        conn.execute('''CREATE TABLE IF NOT EXISTS auto_trigger_cycle_sessions (
            rule_id INTEGER NOT NULL, subscription_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'waiting', active_run_id INTEGER, start_stat_date TEXT NOT NULL DEFAULT '',
            last_start_issue TEXT NOT NULL DEFAULT '', last_completed_issue TEXT NOT NULL DEFAULT '',
            stop_reason TEXT NOT NULL DEFAULT '', policy_json TEXT NOT NULL DEFAULT '{}',
            legacy_policy_json TEXT NOT NULL DEFAULT '{}', participating_route_ids_json TEXT NOT NULL DEFAULT '[]',
            updated_at TEXT NOT NULL, PRIMARY KEY(rule_id,subscription_id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id), FOREIGN KEY(user_id) REFERENCES users(id))''')
        conn.execute('''CREATE TABLE IF NOT EXISTS auto_trigger_cycle_daily_starts (
            rule_id INTEGER NOT NULL, subscription_id INTEGER NOT NULL, stat_date TEXT NOT NULL,
            user_id INTEGER NOT NULL, starts_count INTEGER NOT NULL DEFAULT 0,
            last_start_issue TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL,
            PRIMARY KEY(rule_id,subscription_id,stat_date),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id), FOREIGN KEY(user_id) REFERENCES users(id))''')
        conn.execute('''CREATE TABLE IF NOT EXISTS cycle_state_migrations (
            subscription_id INTEGER PRIMARY KEY, original_state_json TEXT NOT NULL,
            owner_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '',
            migrated_at TEXT NOT NULL)''')
        conn.execute('''CREATE INDEX IF NOT EXISTS idx_auto_cycle_pending
                        ON auto_trigger_cycle_states(user_id) WHERE pending_plan_json != '' ''')
        conn.execute('''CREATE TABLE IF NOT EXISTS auto_trigger_cycle_archives (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL, rule_id INTEGER NOT NULL, subscription_id INTEGER NOT NULL,
            route_id INTEGER NOT NULL, rule_run_id INTEGER NOT NULL,
            stat_date TEXT NOT NULL, issue_no TEXT NOT NULL DEFAULT '',
            state_json TEXT NOT NULL, policy_json TEXT NOT NULL, pending_plan_json TEXT NOT NULL,
            settled_net_at_detach REAL NOT NULL DEFAULT 0,
            initial_reserved_stake REAL NOT NULL DEFAULT 0 CHECK(initial_reserved_stake >= 0),
            reserved_stake REAL NOT NULL DEFAULT 0 CHECK(reserved_stake >= 0),
            spendable_balance_at_detach REAL NOT NULL DEFAULT 0,
            capital_credit REAL, credit_applied_run_id INTEGER, credit_applied_at TEXT,
            status TEXT NOT NULL DEFAULT 'awaiting_reconciliation'
                CHECK(status IN ('awaiting_reconciliation','awaiting_settlement','resolved')),
            reason TEXT NOT NULL DEFAULT 'delivery_uncertain_expired',
            detached_at TEXT NOT NULL, resolved_at TEXT, updated_at TEXT NOT NULL,
            UNIQUE(rule_run_id, route_id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
            FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
            FOREIGN KEY(rule_run_id) REFERENCES auto_trigger_rule_runs(id),
            FOREIGN KEY(credit_applied_run_id) REFERENCES auto_trigger_rule_runs(id))''')
        conn.execute('''CREATE INDEX IF NOT EXISTS idx_cycle_archives_pending
            ON auto_trigger_cycle_archives(status, updated_at, id)''')
        conn.execute('''CREATE INDEX IF NOT EXISTS idx_cycle_archives_owner
            ON auto_trigger_cycle_archives(user_id,rule_id,subscription_id,route_id,id)''')
        conn.execute('''CREATE INDEX IF NOT EXISTS idx_cycle_archives_credit
            ON auto_trigger_cycle_archives(rule_id,subscription_id,route_id)
            WHERE status='resolved' AND credit_applied_run_id IS NULL''')
        for table in ('auto_trigger_cycle_states','auto_trigger_cycle_archives'):
            columns = {str(row['name']) for row in conn.execute('PRAGMA table_info('+table+')')}
            for column in ('recovery_checked_at','recovery_error'):
                if column not in columns:
                    conn.execute('ALTER TABLE '+table+' ADD COLUMN '+column+" TEXT NOT NULL DEFAULT ''")
        archive_columns={str(row['name']) for row in conn.execute('PRAGMA table_info(auto_trigger_cycle_archives)')}
        for column,definition in {'capital_route_id':'INTEGER','carry_applied_run_id':'INTEGER'}.items():
            if column not in archive_columns:
                conn.execute('ALTER TABLE auto_trigger_cycle_archives ADD COLUMN '+column+' '+definition)
        conn.execute('''CREATE TABLE IF NOT EXISTS execution_reconciliation_state (
            leader_job_id INTEGER PRIMARY KEY, lease_token TEXT, lease_executor TEXT, lease_until TEXT,
            original_attempt_token TEXT, next_check_at TEXT NOT NULL DEFAULT '',
            check_count INTEGER NOT NULL DEFAULT 0, last_outcome TEXT NOT NULL DEFAULT '',
            last_reason TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL,
            FOREIGN KEY(leader_job_id) REFERENCES execution_jobs(id))''')
        conn.execute('''CREATE INDEX IF NOT EXISTS idx_execution_reconciliation_due
            ON execution_reconciliation_state(next_check_at,lease_until)''')
        conn.execute('''CREATE TABLE IF NOT EXISTS execution_reconciliation_audits (
            id INTEGER PRIMARY KEY AUTOINCREMENT, leader_job_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
            executor_id TEXT NOT NULL, reconciliation_token TEXT NOT NULL UNIQUE,
            original_attempt_token TEXT, outcome TEXT NOT NULL, delivery_status TEXT NOT NULL,
            evidence_json TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
            FOREIGN KEY(leader_job_id) REFERENCES execution_jobs(id),FOREIGN KEY(user_id) REFERENCES users(id))''')
        conn.execute('''CREATE TABLE IF NOT EXISTS execution_ignored_reports (
            id INTEGER PRIMARY KEY AUTOINCREMENT, leader_job_id INTEGER NOT NULL,
            executor_id TEXT NOT NULL, attempt_token TEXT NOT NULL DEFAULT '', attempt_no INTEGER NOT NULL,
            reported_status TEXT NOT NULL, effective_status TEXT NOT NULL, remote_message_id TEXT,
            raw_result_json TEXT NOT NULL, error_message TEXT, executed_at TEXT NOT NULL, created_at TEXT NOT NULL,
            UNIQUE(leader_job_id,executor_id,attempt_token,attempt_no),
            FOREIGN KEY(leader_job_id) REFERENCES execution_jobs(id))''')

    def _migrate_legacy_cycle_states(self, conn: sqlite3.Connection) -> None:
        """只迁移能够证明唯一归属的旧周期，原始证据永久保留且不改历史账本。"""
        unit = copy.copy(self)
        unit._transaction_connection = conn
        rows = conn.execute('''SELECT * FROM subscription_cycle_states s WHERE owner_version=0
            AND NOT EXISTS (SELECT 1 FROM cycle_state_migrations m WHERE m.subscription_id=s.subscription_id)''').fetchall()
        for raw in rows:
            original = dict(raw)
            sub_id, user_id = int(raw['subscription_id']), int(raw['user_id'])
            pending = _safe_json_loads(raw['pending_plan_json'])
            events = []
            if pending:
                leg_ids = pending.get('leg_event_ids') or []
                try:
                    leg_ids = [int(value) for value in leg_ids]
                except (TypeError, ValueError):
                    leg_ids = []
                if leg_ids:
                    marks = ','.join('?' for _ in leg_ids)
                    events = [dict(row) for row in conn.execute('SELECT * FROM subscription_progression_events WHERE id IN (%s)' % marks, tuple(leg_ids))]
                complete_evidence = len(events) == 2 and len(leg_ids) == 2 and {e.get('leg_key') for e in events} == {'main','aux'}
            else:
                candidates = conn.execute('''SELECT * FROM subscription_progression_events
                    WHERE subscription_id=? AND user_id=? AND leg_key IN ('main','aux')
                    AND created_at<=? ORDER BY id DESC''', (sub_id,user_id,str(raw['updated_at']))).fetchall()
                manual_runs = [dict(row) for row in conn.execute('''SELECT * FROM subscription_runtime_runs
                    WHERE subscription_id=? AND user_id=? AND auto_trigger_rule_run_id IS NULL
                      AND started_at<=?''', (sub_id,user_id,str(raw['updated_at'])))]
                for event in candidates:
                    explicit_day = str((_safe_json_loads(event['result_context_json']).get('cycle') or {}).get('stat_date') or event['auto_trigger_stat_date'] or '')
                    if explicit_day == str(raw['stat_date']):
                        events.append(dict(event))
                        continue
                    if explicit_day or event['auto_trigger_rule_id'] or event['auto_trigger_route_id'] or event['auto_trigger_rule_run_id']:
                        continue
                    # 老手动腿结算后 result_context 不再保留 cycle。只在其时间落于
                    # 唯一的手动 runtime，且创建/结算归属本交易日时恢复手动证据。
                    try:
                        created = _parse_iso8601(event['created_at'])
                        same_day = str(raw['stat_date']) in {
                            _shanghai_date(event['created_at']),
                            _shanghai_date(event['settled_at']) if event['settled_at'] else '',
                        }
                        matching_runs = [run for run in manual_runs
                            if _parse_iso8601(run['started_at']) <= created
                            and (not run.get('ended_at') or created <= _parse_iso8601(run['ended_at']))]
                    except (TypeError, ValueError):
                        continue
                    if same_day and len(matching_runs) == 1:
                        events.append(dict(event))
                latest_issue = str(events[0]['issue_no']) if events else ''
                complete_evidence = bool(events) and {event['leg_key'] for event in events if str(event['issue_no']) == latest_issue} == {'main', 'aux'}
                if len({(event.get('auto_trigger_rule_id'), event.get('auto_trigger_route_id')) for event in events}) > 1:
                    proven = self._proven_closed_cycle_events(conn, original, candidates)
                    if proven:
                        events = proven
                        complete_evidence = True
            valid_events = all(int(event['subscription_id']) == sub_id and int(event['user_id']) == user_id for event in events)
            owners = {(int(e.get('auto_trigger_rule_id') or 0), int(e.get('auto_trigger_route_id') or 0)) for e in events}
            expected = (int(pending.get('rule_id') or 0), int(pending.get('route_id') or 0)) if pending else None
            if expected and events and owners != {expected}:
                complete_evidence = False
            if pending and pending.get('rule_run_id'):
                if any(int(e.get('auto_trigger_rule_run_id') or 0) != int(pending['rule_run_id']) for e in events):
                    complete_evidence = False
            # 未使用且没有旧投注证据的初始值是手动基线，绝不复制给自动。
            unused = not pending and not events and int(raw['periods'] or 0) == 0 and not raw['day_closed']
            if unused or (complete_evidence and valid_events and owners == {(0,0)}):
                conn.execute('UPDATE subscription_cycle_states SET owner_version=1 WHERE subscription_id=?',(sub_id,))
                conn.execute('INSERT INTO cycle_state_migrations VALUES(?,?,?,?,?,?)',
                    (sub_id,_safe_json_dumps(original),_safe_json_dumps({'scope':'manual'}),'manual','manual_owner',_utc_now_iso()))
                continue
            reason = 'migration_owner_ambiguous'
            if complete_evidence and valid_events and len(owners) == 1 and next(iter(owners))[0] > 0:
                rule_id, route_id = next(iter(owners))
                run_ids = {int(e.get('auto_trigger_rule_run_id') or 0) for e in events}
                run_id = int(pending.get('rule_run_id') or 0) if pending else int(events[0].get('auto_trigger_rule_run_id') or 0)
                conn.execute('SAVEPOINT migrate_cycle_owner')
                try:
                    unit._validate_auto_cycle_owner(rule_id=rule_id,subscription_id=sub_id,user_id=user_id,route_id=route_id,rule_run_id=run_id or None)
                    # 多个旧run同属同日时只接受最新run的状态；旧表本身没有run id，不能跨归属猜测。
                    if not run_id or (pending and run_ids != {run_id}):
                        raise ValueError('missing_run')
                    owner = {'scope':'auto','rule_id':rule_id,'route_id':route_id,'rule_run_id':run_id}
                    unit.upsert_auto_trigger_cycle_state(rule_id=rule_id,subscription_id=sub_id,route_id=route_id,user_id=user_id,
                        rule_run_id=run_id,state=original,policy=_safe_json_loads(raw['policy_json']),pending_plan=pending or None)
                    run = unit.get_auto_trigger_rule_run(run_id) or {}
                    is_closed = bool(raw['day_closed']) or run.get('status') == 'stopped'
                    status = 'day_closed' if is_closed else ('running' if raw['status'] == 'running' or pending else 'waiting')
                    stop_reason = str(raw['last_cycle_stop_reason'] or raw['stop_reason'] or run.get('stop_reason') or '')
                    policy = _safe_json_loads(raw['policy_json'])
                    legacy = policy.get('stop_policy') if isinstance(policy.get('stop_policy'),dict) else {}
                    unit.upsert_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=sub_id,user_id=user_id,values={
                        'status':status,'active_run_id':run_id if status=='running' or pending else None,
                        'start_stat_date':str(run.get('stat_date') or raw['stat_date']),
                        'last_start_issue':str(run.get('started_issue_no') or ''),
                        'last_completed_issue':str(events[0].get('issue_no') or '') if not pending else '',
                        'stop_reason':stop_reason,'policy':{'mode':'legacy'},'legacy_policy':legacy,
                        'participating_route_ids':[route_id],
                    })
                    day = str(run.get('stat_date') or raw['stat_date'])
                    run_count = conn.execute('''SELECT COUNT(DISTINCT auto_trigger_rule_run_id) FROM subscription_progression_events
                        WHERE auto_trigger_rule_id=? AND subscription_id=? AND auto_trigger_stat_date=? AND leg_key IN ('main','aux')''',
                        (rule_id,sub_id,day)).fetchone()[0]
                    starts = max(1,int(raw['cycles_today'] or 0)+1,int(run_count or 0))
                    conn.execute('''INSERT INTO auto_trigger_cycle_daily_starts VALUES(?,?,?,?,?,?,?)
                        ON CONFLICT(rule_id,subscription_id,stat_date) DO UPDATE SET starts_count=MAX(starts_count,excluded.starts_count)''',
                        (rule_id,sub_id,day,user_id,starts,str(run.get('started_issue_no') or ''),_utc_now_iso()))
                    conn.execute('INSERT INTO cycle_state_migrations VALUES(?,?,?,?,?,?)',
                        (sub_id,_safe_json_dumps(original),_safe_json_dumps(owner),'migrated_auto','unique_event_owner',_utc_now_iso()))
                    conn.execute('DELETE FROM subscription_cycle_states WHERE subscription_id=?',(sub_id,))
                    conn.execute('RELEASE migrate_cycle_owner')
                    continue
                except (ValueError, sqlite3.IntegrityError):
                    conn.execute('ROLLBACK TO migrate_cycle_owner')
                    conn.execute('RELEASE migrate_cycle_owner')
                    reason = 'migration_owner_invalid'
            owner_rules = {rule_id for rule_id,_ in owners if rule_id>0}
            if expected and expected[0]>0:
                owner_rules.add(expected[0])
            # 无明确owner时，所有引用此旧方案的规则都必须先停下，不能凭空新建一份资金。
            if not owner_rules:
                for rule in conn.execute('SELECT * FROM auto_trigger_rules WHERE user_id=?',(user_id,)):
                    if rule['scope_mode']=='all_subscriptions' or sub_id in _safe_json_loads_list(rule['subscription_ids_json']):
                        owner_rules.add(int(rule['id']))
            for rule_id in owner_rules:
                try:
                    unit.upsert_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=sub_id,user_id=user_id,
                        values={'status':'blocked','start_stat_date':str(raw['stat_date']),'stop_reason':reason})
                except ValueError:
                    pass  # 其他用户/已删除的旧引用不创建跨用户状态。
            conn.execute('INSERT INTO cycle_state_migrations VALUES(?,?,?,?,?,?)',
                (sub_id,_safe_json_dumps(original),_safe_json_dumps({'rule_ids':sorted(owner_rules)}),'blocked',reason,_utc_now_iso()))
            # 保存原pending证据，但禁止作为可运行手动周期重新派单。
            conn.execute("UPDATE subscription_cycle_states SET status='stopped',stop_reason=?,day_closed=1 WHERE subscription_id=?",(reason,sub_id))

        # 旧规则首次升级冻结生命周期；以后手动方案改设置不反向改自动行为。
        for rule in conn.execute('SELECT * FROM auto_trigger_rules'):
            policy = _safe_json_loads(rule['cycle_policy_json'])
            if policy.get('mode') == 'rule':
                continue
            for sub in conn.execute('SELECT * FROM user_subscriptions WHERE user_id=?',(int(rule['user_id']),)):
                if rule['scope_mode']=='selected_subscriptions' and int(sub['id']) not in _safe_json_loads_list(rule['subscription_ids_json']):
                    continue
                strategy = upgrade_subscription_strategy(_safe_json_loads(sub['strategy_json']))
                staking = strategy.get('staking_policy') or {}
                if staking.get('mode') != 'win_streak_roll':
                    continue
                owner = dict(rule_id=int(rule['id']),subscription_id=int(sub['id']),user_id=int(rule['user_id']))
                session = unit.get_auto_trigger_cycle_session(**owner)
                if not session or not session.get('legacy_policy'):
                    unit.upsert_auto_trigger_cycle_session(**owner,values={'legacy_policy': staking.get('stop_policy') or {
                        'on_target':'close_day','on_bust':'close_day','close_scope':'rule','max_cycles_per_day':1}})

    def _proven_closed_cycle_events(self, conn: sqlite3.Connection, state: dict, candidates: list) -> list[dict]:
        """同日早期旧轮不等于当前周期：只有闭轮时刻、完整腿和资金链全部吻合才收窄证据。

        这不是“取最近owner”或忽略void。只处理没有内部重开的链条闭轮；早期事件必须
        已终态且发生于该轮开始前，时间交叠、最新void或金额不符均返回空并保留blocked。
        """
        from pc28touzhu.domain.split_roll_strategy import split_integer_stakes

        policy = _safe_json_loads(state.get('policy_json'))
        if (state.get('status') != 'stopped' or not state.get('day_closed')
                or int(state.get('cycles_today') or 0) != 0 or policy.get('roll_mode', 'chain') != 'chain'
                or int(state.get('periods') or 0) < 1):
            return []
        expected_reason = state.get('last_cycle_stop_reason') or {
            'balance_depleted': 'cycle_balance_depleted', 'win_streak_target': 'cycle_target_hit',
        }.get(str(state.get('stop_reason') or ''))
        if expected_reason not in {'cycle_balance_depleted', 'cycle_target_hit'}:
            return []
        latest_run = conn.execute('''SELECT * FROM auto_trigger_rule_runs
            WHERE subscription_id=? AND user_id=? AND stat_date=? ORDER BY id DESC LIMIT 1''',
            (int(state['subscription_id']), int(state['user_id']), str(state['stat_date']))).fetchone()
        if (not latest_run or latest_run['status'] != 'stopped'
                or latest_run['stop_reason'] != expected_reason or not latest_run['stopped_at']):
            return []
        try:
            started = _parse_iso8601(latest_run['started_at'])
            stopped = _parse_iso8601(latest_run['stopped_at'])
            if stopped != _parse_iso8601(state['updated_at']) or started >= stopped:
                return []
            chosen = []
            for raw_event in candidates:
                event = dict(raw_event)
                created = _parse_iso8601(event['created_at'])
                settled = _parse_iso8601(event['settled_at']) if event.get('settled_at') else None
                if int(event.get('auto_trigger_rule_run_id') or 0) == int(latest_run['id']):
                    if (event['status'] != 'settled' or settled is None or created < started
                            or created > stopped or settled < created or settled > stopped):
                        return []
                    chosen.append(event)
                elif created >= started or (settled and settled >= started) or event['status'] not in {'settled', 'void'}:
                    return []
            if len(chosen) != 2 * int(state['periods']):
                return []
            owners = {(int(e.get('auto_trigger_rule_id') or 0), int(e.get('auto_trigger_route_id') or 0)) for e in chosen}
            if len(owners) != 1 or next(iter(owners))[0] != int(latest_run['rule_id']):
                return []
            by_issue: dict[str, list[dict]] = {}
            for event in chosen:
                by_issue.setdefault(str(event['issue_no']), []).append(event)
            if len(by_issue) != int(state['periods']):
                return []
            available = float(policy.get('base_amount') or 0)
            net_total, win_streak = 0.0, 0
            for issue in sorted(by_issue, key=int):
                legs = by_issue[issue]
                if len(legs) != 2 or {e['leg_key'] for e in legs} != {'main', 'aux'}:
                    return []
                expected = split_integer_stakes(available, policy.get('main_share', 0.7))
                if any(_round_money(e['stake_amount']) != expected[e['leg_key']] for e in legs):
                    return []
                net = _round_money(sum(float(e['net_delta']) for e in legs))
                available = _round_money(expected['total'] + net)
                net_total = _round_money(net_total + net)
                win_streak = win_streak + 1 if net > 0 else (0 if net < 0 else win_streak)
            if (_round_money(state.get('day_pnl')) != net_total
                    or _round_money(state.get('balance')) != _round_money(float(policy.get('base_amount') or 0) + net_total)
                    or _round_money(state.get('cycle_stake')) != available
                    or int(state.get('win_streak') or 0) != win_streak):
                return []
            if expected_reason == 'cycle_balance_depleted' and available >= 2:
                return []
            if expected_reason == 'cycle_target_hit' and win_streak < int(state.get('target_streak') or 3):
                return []
            return sorted(chosen, key=lambda event: int(event['id']), reverse=True)
        except (TypeError, ValueError, OverflowError, KeyError):
            return []

    def _validate_auto_cycle_owner(self, *, rule_id: int, subscription_id: int, user_id: int,
                                   route_id: Optional[int] = None, rule_run_id: Optional[int] = None) -> tuple[dict, dict]:
        rule = self._fetch_one('SELECT * FROM auto_trigger_rules WHERE id=? AND user_id=?', (int(rule_id), int(user_id)))
        sub = self._fetch_one('SELECT * FROM user_subscriptions WHERE id=? AND user_id=?', (int(subscription_id), int(user_id)))
        if not rule or not sub:
            raise ValueError('规则或跟单方案不存在')
        if route_id is not None and int(route_id) > 0:
            route = self._fetch_one('SELECT id FROM auto_trigger_rule_routes WHERE id=? AND rule_id=? AND user_id=?',
                                   (int(route_id), int(rule_id), int(user_id)))
            if not route:
                raise ValueError('过关周期的路由归属不匹配')
        if rule_run_id is not None:
            run = self._fetch_one('''SELECT id FROM auto_trigger_rule_runs
                WHERE id=? AND rule_id=? AND subscription_id=? AND user_id=?''',
                (int(rule_run_id), int(rule_id), int(subscription_id), int(user_id)))
            if not run:
                raise ValueError('过关周期的轮次归属不匹配')
        return rule, sub

    def get_auto_trigger_cycle_state(self, *, rule_id: int, subscription_id: int,
                                     route_id: int, user_id: int) -> Optional[Dict[str, Any]]:
        self._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id, route_id=route_id)
        row = self._fetch_one('''SELECT * FROM auto_trigger_cycle_states
            WHERE rule_id=? AND subscription_id=? AND route_id=? AND user_id=?''',
            (int(rule_id), int(subscription_id), int(route_id), int(user_id)))
        return {**self._normalize_cycle_state_row(row), 'scope': 'auto'} if row else None

    def get_auto_trigger_execution_funding_ledger(self, *, user_id: int, rule_id: int,
                                                   subscription_id: int, route_id: int,
                                                   initial_capital_cents: int) -> dict:
        """Rebuild a route-scoped finite budget inside the dispatch transaction.

        Uncertain sends reserve their original stake until the same terminal
        delivery proof used by cycle recovery establishes that no bet exists.
        Manual subscriptions and other automatic routes are deliberately absent.
        """
        if self._transaction_connection is None:
            raise ValueError('自动资金准入必须在派单事务内读取')
        if type(initial_capital_cents) is not int or initial_capital_cents <= 0:
            raise ValueError('自动资金起始预算须为正分值整数')
        self._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id,
                                        route_id=route_id, user_id=user_id)
        conn = self._transaction_connection
        rows = conn.execute('''SELECT * FROM subscription_progression_events
            WHERE user_id=? AND auto_trigger_rule_id=? AND subscription_id=? AND auto_trigger_route_id=?
            ORDER BY id''', (int(user_id), int(rule_id), int(subscription_id), int(route_id))).fetchall()
        settled_net_cents = 0
        reserved_cents = 0
        for raw in rows:
            event = dict(raw)
            if event.get('status') == 'settled':
                settled_net_cents += int(round(Decimal(str(event.get('net_delta') or 0)) * 100))
            elif not self._cycle_event_terminal(conn, event):
                reserved_cents += int(round(Decimal(str(event.get('stake_amount') or 0)) * 100))
        return dict(initial_capital_cents=int(initial_capital_cents), settled_net_cents=settled_net_cents,
                    reserved_cents=reserved_cents,
                    available_cents=int(initial_capital_cents) + settled_net_cents - reserved_cents,
                    event_count=len(rows))

    def stop_auto_trigger_route_round_runtime(self, *, user_id: int, rule_id: int,
                                               subscription_id: int, route_id: int,
                                               rule_run_id: int, end_reason: str) -> dict:
        """Close only one empty active route runtime after a finite limit denial.

        This is a round terminal, not daily risk. It never touches accumulated
        financial totals, parent runs, another route, or unresolved bet events.
        Callers run it in the dispatch write transaction before finishing the
        corresponding rollover session.
        """
        if self._transaction_connection is None:
            raise ValueError('单轮派单限制必须在事务内收口')
        if end_reason not in {'stake_limit', 'insufficient_base',
                              'insufficient_next_stake', 'insufficient_allocation'}:
            raise ValueError('自动过关资金收口原因无效')
        self._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id,
                                        route_id=route_id, user_id=user_id, rule_run_id=rule_run_id)
        conn = self._transaction_connection
        pending = conn.execute('''SELECT * FROM subscription_progression_events
            WHERE user_id=? AND auto_trigger_rule_id=? AND auto_trigger_rule_run_id=?
              AND subscription_id=? AND auto_trigger_route_id=? AND status IN ('pending','placed')''',
            (int(user_id), int(rule_id), int(rule_run_id), int(subscription_id), int(route_id))).fetchall()
        if any(not self._cycle_event_terminal(conn, dict(event)) for event in pending):
            raise ValueError('仍有未终态投注，不能因资金限制关闭过关轮')
        row = conn.execute('''SELECT id,status,net_profit FROM auto_trigger_route_subscription_runtime_runs
            WHERE user_id=? AND rule_id=? AND auto_trigger_rule_run_id=? AND subscription_id=?
              AND route_id=? AND status='active' ORDER BY id DESC LIMIT 1''',
            (int(user_id), int(rule_id), int(rule_run_id), int(subscription_id), int(route_id))).fetchone()
        if row is None:
            return {'closed': False, 'reason': 'route_runtime_not_active'}
        stamp = _utc_now_iso()
        conn.execute('''UPDATE auto_trigger_route_subscription_runtime_runs SET status='closed',
            ended_at=COALESCE(ended_at,?),end_reason=?,updated_at=? WHERE id=? AND status='active' ''',
            (stamp, end_reason, stamp, int(row['id'])))
        return {'closed': True, 'runtime_run_id': int(row['id']),
                'end_reason': end_reason, 'net_profit': _round_money(row['net_profit'])}

    def get_auto_trigger_financial_hit_counts(self, *, user_id: int, rule_id: int,
                                               stat_date: str, route_id: int | None = None,
                                               stat_date_basis: str = 'trigger') -> dict:
        """Derive financial win/loss counts without changing prediction reports."""
        if stat_date_basis=='draw':
            stat=self.get_auto_trigger_risk_day(user_id=user_id,rule_id=rule_id,route_id=int(route_id or 0),stat_date=stat_date)
            return {key:int(stat[key]) for key in ('financial_hit_count','financial_miss_count',
                'financial_refund_count','financial_settled_count')}
        if stat_date_basis not in {'trigger', 'settlement'}:
            raise ValueError('资金统计日期口径无效')
        date_filter = ('date(settled_at, \'+8 hours\')=?' if stat_date_basis == 'settlement'
                       else 'auto_trigger_stat_date=?')
        where = ['user_id=?', 'auto_trigger_rule_id=?', date_filter, "status='settled'"]
        params: list[Any] = [int(user_id), int(rule_id), str(stat_date)]
        if route_id is not None:
            route = self._fetch_one('SELECT id FROM auto_trigger_rule_routes WHERE id=? AND rule_id=? AND user_id=?',
                                    (int(route_id), int(rule_id), int(user_id)))
            if not route:
                raise ValueError('资金风控路由归属不匹配')
            where.append('auto_trigger_route_id=?')
            params.append(int(route_id))
        row = self._fetch_one('''SELECT
            COALESCE(SUM(CASE WHEN net_delta>0 THEN 1 ELSE 0 END),0) financial_hit_count,
            COALESCE(SUM(CASE WHEN net_delta<0 THEN 1 ELSE 0 END),0) financial_miss_count,
            COALESCE(SUM(CASE WHEN net_delta=0 THEN 1 ELSE 0 END),0) financial_refund_count,
            COUNT(*) financial_settled_count
            FROM subscription_progression_events WHERE ''' + ' AND '.join(where), tuple(params)) or {}
        return {key: int(row.get(key) or 0) for key in
                ('financial_hit_count','financial_miss_count','financial_refund_count','financial_settled_count')}

    @staticmethod
    def _auto_trigger_financial_counts(conn: sqlite3.Connection, *, user_id: int, rule_id: int,
                                       stat_date: str, route_id: int | None = None,
                                       stat_date_basis: str = 'trigger') -> dict:
        if stat_date_basis not in {'trigger', 'settlement'}:
            raise ValueError('资金统计日期口径无效')
        date_filter = ('date(settled_at, \'+8 hours\')=?' if stat_date_basis == 'settlement'
                       else 'auto_trigger_stat_date=?')
        where = ['user_id=?', 'auto_trigger_rule_id=?', date_filter, "status='settled'"]
        params: list[Any] = [int(user_id), int(rule_id), str(stat_date)]
        if route_id is not None:
            where.append('auto_trigger_route_id=?')
            params.append(int(route_id))
        row = conn.execute('''SELECT
            COALESCE(SUM(CASE WHEN net_delta>0 THEN 1 ELSE 0 END),0) financial_hit_count,
            COALESCE(SUM(CASE WHEN net_delta<0 THEN 1 ELSE 0 END),0) financial_miss_count,
            COALESCE(SUM(CASE WHEN net_delta=0 THEN 1 ELSE 0 END),0) financial_refund_count,
            COUNT(*) financial_settled_count
            FROM subscription_progression_events WHERE ''' + ' AND '.join(where), tuple(params)).fetchone()
        return {key: int(row[key] or 0) for key in
                ('financial_hit_count','financial_miss_count','financial_refund_count','financial_settled_count')}

    def upsert_auto_trigger_cycle_state(self, *, rule_id: int, subscription_id: int, route_id: int,
                                        user_id: int, rule_run_id: Optional[int], state: Dict[str, Any],
                                        policy: Optional[Dict[str, Any]] = None,
                                        pending_plan: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        if self._transaction_connection is None:
            with self.transaction() as unit:
                return unit.upsert_auto_trigger_cycle_state(
                    rule_id=rule_id, subscription_id=subscription_id, route_id=route_id, user_id=user_id,
                    rule_run_id=rule_run_id, state=state, policy=policy, pending_plan=pending_plan,
                )
        self._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id,
                                       route_id=route_id, rule_run_id=rule_run_id)
        values = {
            'rule_id': int(rule_id), 'subscription_id': int(subscription_id), 'route_id': int(route_id),
            'user_id': int(user_id), 'rule_run_id': rule_run_id, 'stat_date': str(state.get('stat_date') or ''),
            'balance': _round_money(state.get('balance')), 'cycle_stake': state.get('cycle_stake'),
            'day_pnl': state.get('day_pnl'), 'win_streak': int(state.get('win_streak') or 0),
            'target_streak': int(state.get('target_streak') or 3), 'status': str(state.get('status') or 'running'),
            'stop_reason': state.get('stop_reason'), 'periods': int(state.get('periods') or 0),
            'pending_plan_json': _safe_json_dumps(pending_plan) if pending_plan else '',
            'policy_json': _safe_json_dumps(policy or {}), 'cycles_today': int(state.get('cycles_today') or 0),
            'day_closed': int(bool(state.get('day_closed'))), 'day_close_scope': state.get('day_close_scope'),
            'last_cycle_stop_reason': state.get('last_cycle_stop_reason'), 'updated_at': _utc_now_iso(),
            'blocked_stat_date':str(state.get('blocked_stat_date') or ''),'stop_scope':str(state.get('stop_scope') or ''),
            'cause_event_id':state.get('cause_event_id'),
        }
        columns = list(values)
        with self._connect() as conn:
            conn.execute('INSERT INTO auto_trigger_cycle_states (%s) VALUES (%s) ON CONFLICT(rule_id,subscription_id,route_id) DO UPDATE SET %s' % (
                ','.join(columns), ','.join('?' for _ in columns),
                ','.join('%s=excluded.%s' % (key, key) for key in columns[3:])), tuple(values.values()))
        return self.get_auto_trigger_cycle_state(rule_id=rule_id, subscription_id=subscription_id, route_id=route_id, user_id=user_id) or {}

    def get_auto_trigger_cycle_session(self, *, rule_id: int, subscription_id: int, user_id: int) -> Optional[dict]:
        self._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id)
        row = self._fetch_one('SELECT * FROM auto_trigger_cycle_sessions WHERE rule_id=? AND subscription_id=? AND user_id=?',
                              (int(rule_id), int(subscription_id), int(user_id)))
        if row:
            row['policy'] = _safe_json_loads(row.get('policy_json'))
            row['legacy_policy'] = _safe_json_loads(row.get('legacy_policy_json'))
            row['participating_route_ids'] = [int(value) for value in _safe_json_loads_list(row.get('participating_route_ids_json'))]
        return row

    @staticmethod
    def _cycle_archive_row(row: dict) -> dict:
        item = dict(row)
        for key in ('state', 'policy', 'pending_plan'):
            item[key] = _safe_json_loads(item.pop(key + '_json', None))
        return item

    def list_auto_trigger_cycle_archives(self, *, user_id: int, rule_id: Optional[int] = None,
                                        subscription_id: Optional[int] = None,
                                        before_id: Optional[int] = None, limit: int = 50) -> list[dict]:
        conditions, params = ['user_id=?'], [int(user_id)]
        if rule_id is not None:
            rule = self.get_auto_trigger_rule(int(rule_id))
            if not rule or int(rule['user_id']) != int(user_id):
                raise ValueError('规则不存在或无权查看历史轮次')
            conditions.append('rule_id=?'); params.append(int(rule_id))
        if subscription_id is not None:
            conditions.append('subscription_id=?'); params.append(int(subscription_id))
        if before_id is not None:
            conditions.append('id<?'); params.append(int(before_id))
        params.append(max(1, min(int(limit), 100)))
        return [self._cycle_archive_row(row) for row in self._fetch_all(
            'SELECT * FROM auto_trigger_cycle_archives WHERE ' + ' AND '.join(conditions) +
            ' ORDER BY id DESC LIMIT ?', tuple(params))]

    def list_unresolved_cycle_alerts(self, *, user_id: Optional[int] = None, limit: int = 50) -> list[dict]:
        condition='';params=[]
        if user_id is not None:
            condition=' AND user_id=?';params.append(int(user_id))
        params.append(max(1,min(int(limit),200)))
        return self._fetch_all('''SELECT user_id,rule_id,subscription_id,rule_run_id,
            SUM(reserved_stake) reserved_stake,MIN(detached_at) detached_at
            FROM auto_trigger_cycle_archives WHERE status!='resolved' '''+condition+'''
            GROUP BY user_id,rule_id,subscription_id,rule_run_id ORDER BY detached_at LIMIT ?''',tuple(params))

    @staticmethod
    def _cycle_event_terminal(conn: sqlite3.Connection, event: dict) -> bool:
        if event.get('status') == 'settled':
            return True
        if event.get('status') not in ('void', 'cancelled'):
            return False
        # A cancellation is a no-bet outcome only if no send can still exist.
        return conn.execute("""SELECT 1 FROM execution_jobs j
            WHERE j.progression_event_id=? AND (j.status IN ('sending','unconfirmed','delivered')
                OR EXISTS (SELECT 1 FROM execution_attempts a
                    WHERE a.job_id=j.id AND (a.delivery_status='delivered' OR
                        (a.delivery_status='unconfirmed' AND j.status!='rejected')))) LIMIT 1""",
            (int(event['id']),)).fetchone() is None

    def is_terminal_cycle_event(self, event: dict) -> bool:
        with self._connect() as conn:
            return self._cycle_event_terminal(conn, event)

    def _cycle_archive_events(self, conn: sqlite3.Connection, owner: dict, pending: dict) -> list[dict]:
        raw_ids=pending.get('leg_event_ids') or []
        if not isinstance(raw_ids,list) or any(isinstance(value,bool) or not isinstance(value,int) or value<1 for value in raw_ids):
            raise ValueError('历史周期投注流水标识不合法')
        ids = list(raw_ids)
        if not ids:
            if pending:
                raise ValueError('历史周期缺少投注流水，不能释放运行占用')
            return []
        if len(ids) != len(set(ids)):
            raise ValueError('历史周期投注流水重复')
        rows = conn.execute('SELECT * FROM subscription_progression_events WHERE id IN (%s)' %
                            ','.join('?' for _ in ids), ids).fetchall()
        if len(rows) != len(ids):
            raise ValueError('历史周期投注流水不完整')
        events = [dict(row) for row in rows]
        for event in events:
            mapping = {'rule_id':'auto_trigger_rule_id', 'rule_run_id':'auto_trigger_rule_run_id',
                       'route_id':'auto_trigger_route_id', 'subscription_id':'subscription_id', 'user_id':'user_id'}
            if any(int(event.get(field) or 0) != int(owner[key]) for key, field in mapping.items()):
                raise ValueError('历史周期投注归属不匹配')
            if str(event['issue_no']) != str(pending.get('issue_no') or ''):
                raise ValueError('历史周期投注期号不匹配')
        expected = conn.execute('''SELECT id FROM subscription_progression_events
            WHERE user_id=? AND auto_trigger_rule_id=? AND subscription_id=?
              AND COALESCE(auto_trigger_route_id,0)=? AND auto_trigger_rule_run_id=? AND issue_no=?''',
            (owner['user_id'],owner['rule_id'],owner['subscription_id'],owner['route_id'],owner['rule_run_id'],
             str(pending.get('issue_no') or ''))).fetchall()
        if {int(row['id']) for row in expected} != set(ids):
            raise ValueError('历史周期遗漏投注流水')
        total = sum(float(event['stake_amount'] or 0) for event in events)
        if not math.isfinite(total) or any(float(event['stake_amount'] or 0)<0 for event in events):
            raise ValueError('历史周期本金不合法')
        if _round_money(total) != _round_money(pending.get('stake_total')):
            raise ValueError('历史周期本金与计划不一致')
        return events

    def detach_expired_auto_trigger_cycles(self, *, now: Optional[datetime] = None,
                                          user_id: Optional[int] = None,
                                          rule_id: Optional[int] = None, limit: int = 50) -> dict:
        """Release expired uncertain runs while retaining every route's original ledger."""
        instant = now or _parse_iso8601(_utc_now_iso())
        stamp = _format_iso8601(instant)
        clauses, params = [], [stamp, stamp]
        if user_id is not None:
            clauses.append('cs.user_id=?'); params.append(int(user_id))
        if rule_id is not None:
            clauses.append('cs.rule_id=?'); params.append(int(rule_id))
        where = (' AND ' + ' AND '.join(clauses)) if clauses else ''
        params.append(max(1, min(int(limit), 200)))
        candidates = self._fetch_all('''SELECT DISTINCT cs.rule_id,cs.subscription_id,cs.user_id,cs.rule_run_id
            FROM auto_trigger_cycle_states cs
            JOIN auto_trigger_cycle_sessions s ON s.rule_id=cs.rule_id AND s.subscription_id=cs.subscription_id
                AND s.user_id=cs.user_id AND s.active_run_id=cs.rule_run_id
            JOIN subscription_progression_events e ON e.auto_trigger_rule_run_id=cs.rule_run_id
                AND COALESCE(e.auto_trigger_route_id,0)=cs.route_id AND e.user_id=cs.user_id
            JOIN execution_jobs j ON j.progression_event_id=e.id
            WHERE cs.pending_plan_json!='' AND j.expire_at<=?
              AND (j.status='unconfirmed' OR (j.status='sending' AND COALESCE(j.claim_until,'')<=?))
            ''' + where + ' ORDER BY cs.recovery_checked_at,cs.rule_run_id LIMIT ?', tuple(params))
        items, errors = [], []
        for candidate in candidates:
            try:
                with self.transaction() as unit:
                    result = unit._detach_expired_auto_trigger_cycle(candidate, instant)
                    if result:
                        items.append(result)
            except ValueError as exc:
                errors.append({'rule_run_id':candidate['rule_run_id'], 'reason':str(exc)})
                with self._connect() as conn:
                    conn.execute('''UPDATE auto_trigger_cycle_states SET recovery_checked_at=?,recovery_error=?
                        WHERE rule_run_id=? AND user_id=?''',(stamp,str(exc),candidate['rule_run_id'],candidate['user_id']))
        return {'detached_count':len(items), 'items':items, 'errors':errors}

    def _detach_expired_auto_trigger_cycle(self, candidate: dict, now: datetime) -> Optional[dict]:
        conn = self._transaction_connection
        owner = {key:int(candidate[key]) for key in ('rule_id','subscription_id','user_id')}
        run_id = int(candidate['rule_run_id'])
        session = self.get_auto_trigger_cycle_session(**owner) or {}
        if int(session.get('active_run_id') or 0) != run_id:
            return None
        self._validate_auto_cycle_owner(**owner, rule_run_id=run_id)
        run = self.get_auto_trigger_rule_run(run_id) or {}
        if run.get('status') not in ('active','stopped'):
            return None
        route_ids = session.get('participating_route_ids') or []
        if not route_ids:
            raise ValueError('历史周期缺少参与路由')
        states = []
        triggered = False
        for route_id in route_ids:
            row = self.get_auto_trigger_cycle_state(**owner, route_id=int(route_id))
            if not row or int(row.get('rule_run_id') or 0) != run_id:
                raise ValueError('历史周期参与路由不完整')
            if row.get('pending_plan_json'):
                try:
                    valid_pending = json.loads(row['pending_plan_json'])
                except (ValueError, TypeError) as exc:
                    raise ValueError('历史周期待处理快照损坏') from exc
                if not isinstance(valid_pending, dict) or not valid_pending:
                    raise ValueError('历史周期待处理快照不完整')
            pending = row.get('pending_plan') or {}
            events = self._cycle_archive_events(conn, {**owner,'route_id':route_id,'rule_run_id':run_id}, pending)
            for event in events:
                jobs = conn.execute('SELECT * FROM execution_jobs WHERE progression_event_id=?',(event['id'],)).fetchall()
                for job in jobs:
                    if _parse_iso8601(job['expire_at']) <= now and (
                        job['status']=='unconfirmed' or (job['status']=='sending'
                            and (not job['claim_until'] or _parse_iso8601(job['claim_until'])<=now))):
                        triggered = True
            states.append(row)
        if not triggered:
            return None
        stamp = _format_iso8601(now)
        reason = 'delivery_uncertain_expired'
        archives = []
        for row in states:
            pending = row.get('pending_plan') or {}
            route_id = int(row['route_id'])
            scope = {**owner, 'route_id':route_id, 'rule_run_id':run_id}
            events = self._cycle_archive_events(conn, scope, pending)
            # Only unattempted queue work or a classified pre-send failure can be cancelled.
            for event in events:
                jobs = conn.execute('SELECT * FROM execution_jobs WHERE progression_event_id=?',(event['id'],)).fetchall()
                for job in jobs:
                    raw = _safe_json_loads(job['delivery_evidence_json'])
                    attempts = conn.execute('SELECT delivery_status,raw_result FROM execution_attempts WHERE job_id=?',(job['id'],)).fetchall()
                    before_send_only = all(a['delivery_status']=='failed' and
                        _safe_json_loads(a['raw_result']).get('failure_stage')=='connect' and
                        _safe_json_loads(a['raw_result']).get('retryable') is True for a in attempts)
                    known_unsent = (job['status']=='pending' and before_send_only) or (
                        job['status']=='failed' and raw.get('failure_stage')=='connect' and raw.get('retryable') is True)
                    if known_unsent:
                        conn.execute("UPDATE execution_jobs SET status='expired',retry_eligible=0,error_message=?,updated_at=? WHERE id=?",
                                     (reason,stamp,job['id']))
                    elif job['status'] in ('sending','pending','failed'):
                        conn.execute("UPDATE execution_jobs SET status='unconfirmed',acceptance_status='unconfirmed',retry_eligible=0,error_message=?,updated_at=? WHERE id=?",
                                     (reason,stamp,job['id']))
                self._sync_progression_event_delivery_status(conn,progression_event_id=event['id'],now=stamp)
            events = self._cycle_archive_events(conn, scope, pending)
            saved_state=pending.get('state') if pending else row
            if not isinstance(saved_state,dict):
                raise ValueError('历史周期资金快照不合法')
            snapshot = dict(saved_state)
            try:
                balances=[float(snapshot.get('balance') or 0),
                          *[float(e['net_delta'] or 0) for e in events]]
            except (ValueError,TypeError) as exc:
                raise ValueError('历史周期金额不合法') from exc
            if not all(math.isfinite(value) for value in balances):
                raise ValueError('历史周期金额不合法')
            known_net = _round_money(sum(float(e['net_delta'] or 0) for e in events if e['status']=='settled'))
            unresolved = [e for e in events if not self._cycle_event_terminal(conn,e)]
            reserve = _round_money(sum(float(e['stake_amount'] or 0) for e in unresolved))
            balance = _round_money(float(snapshot.get('balance') or 0) + known_net - reserve)
            if balance < 0:
                raise ValueError('历史周期本金超过可核对策略余额')
            unknown = any(e['status'] != 'placed' for e in unresolved)
            status = 'awaiting_reconciliation' if unknown else ('awaiting_settlement' if unresolved else 'resolved')
            cursor = conn.execute('''INSERT INTO auto_trigger_cycle_archives
                (user_id,rule_id,subscription_id,route_id,rule_run_id,stat_date,issue_no,state_json,policy_json,
                 pending_plan_json,settled_net_at_detach,initial_reserved_stake,reserved_stake,
                 spendable_balance_at_detach,capital_credit,status,reason,detached_at,resolved_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (owner['user_id'],owner['rule_id'],owner['subscription_id'],route_id,run_id,row['stat_date'],
                 str(pending.get('issue_no') or ''),_safe_json_dumps(row),_safe_json_dumps(row.get('policy') or {}),
                 _safe_json_dumps(pending),known_net,reserve,reserve,balance,0.0 if not unresolved else None,
                 status,reason,stamp,stamp if not unresolved else None,stamp))
            archives.append(int(cursor.lastrowid))
            stopped = {**snapshot, 'balance':balance, 'status':'stopped','stop_reason':reason,
                       'last_cycle_stop_reason':reason, 'day_closed':False,'day_close_scope':None}
            if stopped.get('day_pnl') is not None:
                stopped['day_pnl'] = _round_money(float(stopped['day_pnl']) + known_net)
            self.upsert_auto_trigger_cycle_state(**owner,route_id=route_id,rule_run_id=run_id,
                                                state=stopped,policy=row.get('policy') or {},pending_plan=None)
        conn.execute("UPDATE auto_trigger_rule_runs SET status='closed',stop_reason=?,stopped_at=?,updated_at=? WHERE id=? AND status='active'",
                     (reason,stamp,stamp,run_id))
        conn.execute("""UPDATE auto_trigger_route_subscription_runtime_runs
            SET status='closed',ended_at=COALESCE(ended_at,?),end_reason=CASE WHEN end_reason='' THEN ? ELSE end_reason END,updated_at=?
            WHERE auto_trigger_rule_run_id=? AND user_id=? AND status='active'""",(stamp,reason,stamp,run_id,owner['user_id']))
        conn.execute("""UPDATE subscription_runtime_runs SET status='closed',ended_at=COALESCE(ended_at,?),
            end_reason=CASE WHEN end_reason='' THEN ? ELSE end_reason END,updated_at=?
            WHERE auto_trigger_rule_run_id=? AND user_id=? AND status='active'""",(stamp,reason,stamp,run_id,owner['user_id']))
        next_status, stop_reason = 'waiting', reason
        if session.get('status') in ('blocked','day_closed'):
            next_status, stop_reason = session['status'], session.get('stop_reason') or reason
        if run.get('status') == 'stopped':
            stop_reason = run.get('stop_reason') or 'manual_stop'
            next_status = 'day_closed' if stop_reason in CYCLE_DAY_STOP_REASONS else 'blocked'
        self.upsert_auto_trigger_cycle_session(**owner, values={'status':next_status,'active_run_id':None,'stop_reason':stop_reason})
        return {**owner,'rule_run_id':run_id,'archive_ids':archives,'status':next_status}

    def resolve_auto_trigger_cycle_archives(self, *, user_id: Optional[int] = None,
                                           now: Optional[datetime] = None, limit: int = 100) -> dict:
        stamp = _format_iso8601(now or _parse_iso8601(_utc_now_iso()))
        conditions, params = ["status!='resolved'"], []
        if user_id is not None:
            conditions.append('user_id=?');params.append(int(user_id))
        # Filter potentially finished ledgers before LIMIT, so unknown old rows cannot starve them.
        conditions.append("""NOT EXISTS (SELECT 1 FROM subscription_progression_events e
            JOIN json_each(json_extract(CASE WHEN json_valid(auto_trigger_cycle_archives.pending_plan_json)
                THEN auto_trigger_cycle_archives.pending_plan_json ELSE '{}' END,'$.leg_event_ids')) leg ON leg.value=e.id
            WHERE e.status NOT IN ('settled','void','cancelled'))""")
        params.append(max(1,min(int(limit),500)))
        candidates=self._fetch_all('SELECT id FROM auto_trigger_cycle_archives WHERE '+' AND '.join(conditions)+' ORDER BY recovery_checked_at,id LIMIT ?',tuple(params))
        resolved=[];errors=[]
        for candidate in candidates:
            try:
                with self.transaction() as unit:
                    conn=unit._transaction_connection
                    raw=conn.execute('SELECT * FROM auto_trigger_cycle_archives WHERE id=?',(candidate['id'],)).fetchone()
                    if not raw or raw['status']=='resolved':
                        continue
                    try:
                        pending=json.loads(raw['pending_plan_json'])
                    except (TypeError,ValueError) as exc:
                        raise ValueError('历史归档待处理快照损坏') from exc
                    if not isinstance(pending,dict) or not pending.get('leg_event_ids'):
                        raise ValueError('未结清历史归档缺少原投注流水')
                    archive=unit._cycle_archive_row(dict(raw))
                    events=unit._cycle_archive_events(conn,archive,pending)
                    if any(not unit._cycle_event_terminal(conn,event) for event in events):
                        conn.execute('UPDATE auto_trigger_cycle_archives SET recovery_checked_at=?,recovery_error=? WHERE id=?',
                                     (stamp,'取消/作废流水仍有未确认发送证据',archive['id']))
                        continue
                    net=_round_money(sum(float(e['net_delta'] or 0) for e in events if e['status']=='settled'))
                    credit=_round_money(float(archive['initial_reserved_stake']) + net - float(archive['settled_net_at_detach']))
                    if credit < 0:
                        raise ValueError('历史周期返还金额不一致，需核对原账本')
                    conn.execute("""UPDATE auto_trigger_cycle_archives SET status='resolved',reserved_stake=0,
                        capital_credit=?,resolved_at=?,updated_at=?,recovery_checked_at=?,recovery_error=''
                        WHERE id=? AND status!='resolved'""",(credit,stamp,stamp,stamp,archive['id']))
                    resolved.append({'id':archive['id'],'rule_run_id':archive['rule_run_id'],'capital_credit':credit})
            except ValueError as exc:
                errors.append({'id':candidate['id'],'reason':str(exc)})
                with self._connect() as conn:
                    conn.execute('UPDATE auto_trigger_cycle_archives SET recovery_checked_at=?,recovery_error=? WHERE id=?',
                                 (stamp,str(exc),candidate['id']))
        return {'resolved_count':len(resolved),'items':resolved,'errors':errors}

    def _refresh_archive_delivery_status(self, conn: sqlite3.Connection, members: list[int], stamp: str) -> None:
        archives=conn.execute('''SELECT DISTINCT a.* FROM auto_trigger_cycle_archives a
            JOIN subscription_progression_events e ON e.auto_trigger_rule_run_id=a.rule_run_id
                AND COALESCE(e.auto_trigger_route_id,0)=a.route_id AND e.user_id=a.user_id
            JOIN execution_jobs j ON j.progression_event_id=e.id
            WHERE a.status!='resolved' AND j.id IN (%s)''' % ','.join('?' for _ in members),members).fetchall()
        for raw in archives:
            archive=self._cycle_archive_row(dict(raw))
            try:
                events=self._cycle_archive_events(conn,archive,archive['pending_plan'])
                pending=[e for e in events if not self._cycle_event_terminal(conn,e)]
                state='awaiting_settlement' if pending and all(e['status']=='placed' for e in pending) else 'awaiting_reconciliation'
                if pending and state!=archive['status']:
                    conn.execute('UPDATE auto_trigger_cycle_archives SET status=?,updated_at=? WHERE id=?',
                                 (state,stamp,archive['id']))
            except ValueError:
                continue  # The bounded archive validator records the specific error.

    def prepare_auto_trigger_cycle_capital(self, *, rule_id: int, subscription_id: int, route_id: int,
                                           user_id: int, rule_run_id: int, previous_balance: Optional[float],
                                           policy: dict, previous_state: Optional[dict] = None) -> dict:
        """Apply proven historical credits only at an atomic new-run boundary."""
        if self._transaction_connection is None:
            raise ValueError('周期本金准备必须在开轮事务内')
        self._validate_auto_cycle_owner(rule_id=rule_id,subscription_id=subscription_id,route_id=route_id,
                                       user_id=user_id,rule_run_id=rule_run_id)
        conn=self._transaction_connection
        run=conn.execute('SELECT * FROM auto_trigger_rule_runs WHERE id=?',(rule_run_id,)).fetchone()
        audit=_safe_json_loads(run['capital_audit_json'])
        routes=audit.setdefault('routes',{})
        if str(route_id) in routes:
            return routes[str(route_id)]
        base=float(policy['base_amount'])
        chain=policy.get('roll_mode')=='chain'
        legacy_carry=0.0;legacy_carry_ids=[]
        route=conn.execute('SELECT * FROM auto_trigger_rule_routes WHERE id=?',(route_id,)).fetchone()
        if route and route['is_implicit']:
            legacy=conn.execute('''SELECT * FROM auto_trigger_cycle_archives WHERE user_id=? AND rule_id=?
                AND subscription_id=? AND route_id=0 ORDER BY id DESC''',(user_id,rule_id,subscription_id)).fetchall()
            for old in legacy:
                original_pending=_safe_json_loads(old['pending_plan_json'])
                ids=original_pending.get('leg_event_ids') or []
                if not ids:
                    continue
                targets={row[0] for row in conn.execute('SELECT DISTINCT delivery_target_id FROM execution_jobs WHERE progression_event_id IN (%s)' %
                    ','.join('?' for _ in ids),ids)}
                if targets!={route['delivery_target_id']}:
                    continue  # No guessed mapping when one old route had multiple targets.
                if old['capital_route_id'] not in (None,route_id):
                    continue
                conn.execute('UPDATE auto_trigger_cycle_archives SET capital_route_id=? WHERE id=?',(route_id,old['id']))
                if chain and _safe_json_loads(old['policy_json']).get('roll_mode','chain')=='chain' and old['carry_applied_run_id'] is None and previous_balance is None:
                    previous_balance=float(old['spendable_balance_at_detach'])
                    legacy_carry=previous_balance;legacy_carry_ids.append(int(old['id']))
                    conn.execute('UPDATE auto_trigger_cycle_archives SET carry_applied_run_id=? WHERE id=?',(rule_run_id,old['id']))
        rows=conn.execute("""SELECT * FROM auto_trigger_cycle_archives
            WHERE user_id=? AND rule_id=? AND subscription_id=? AND (route_id=? OR capital_route_id=?)
              AND status='resolved' AND credit_applied_run_id IS NULL ORDER BY id""",
            (user_id,rule_id,subscription_id,route_id,route_id)).fetchall()
        credited=[];independent=[];credit=0.0
        for row in rows:
            original_chain=_safe_json_loads(row['policy_json']).get('roll_mode','chain')=='chain'
            if original_chain and not chain:
                continue  # A temporary switch to all-in must not consume chain money.
            if original_chain:
                credit+=float(row['capital_credit'] or 0);credited.append(int(row['id']))
            else:
                independent.append(int(row['id']))
            conn.execute('UPDATE auto_trigger_cycle_archives SET credit_applied_run_id=?,credit_applied_at=? WHERE id=? AND credit_applied_run_id IS NULL',
                         (rule_run_id,_utc_now_iso(),row['id']))
        carry=float(previous_balance) if previous_balance is not None else 0.0
        adjusted=_round_money(carry+credit) if chain else 0.0
        result={'roll_mode':policy.get('roll_mode'),'carry_balance':carry if chain else 0.0,
                'previous_cycle_state':copy.deepcopy(previous_state or {}),
                'legacy_carry_balance':legacy_carry,'legacy_carry_archive_ids':legacy_carry_ids,
                'applied_credit':_round_money(credit),'credit_archive_ids':credited,
                'independent_return_archive_ids':independent,
                'top_up_amount':_round_money(max(0,base-adjusted)),
                'account_balance':_round_money(max(base,adjusted)) if chain else None}
        routes[str(route_id)]=result
        conn.execute('UPDATE auto_trigger_rule_runs SET capital_audit_json=? WHERE id=?',(_safe_json_dumps(audit),rule_run_id))
        return result

    def _execution_reconciliation_payload(self, conn: sqlite3.Connection, leader: dict) -> dict:
        identity=_safe_json_loads(leader['delivery_identity_json'])
        if not identity or not identity.get('target_key'):
            raise ValueError('original_identity_unavailable')
        target=conn.execute('SELECT * FROM delivery_targets WHERE id=?',(leader['delivery_target_id'],)).fetchone()
        if not target or int(target['user_id']) != int(leader['user_id']):
            raise ValueError('original_target_unavailable')
        account=None
        if leader['telegram_account_id']:
            account=conn.execute('SELECT * FROM telegram_accounts WHERE id=? AND user_id=?',
                (leader['telegram_account_id'],leader['user_id'])).fetchone()
            if not account or str(account['session_path']) != str(identity.get('session_path') or ''):
                raise ValueError('original_account_identity_unavailable')
        if identity.get('account_id') != leader['telegram_account_id']:
            raise ValueError('original_account_identity_mismatch')
        signal=conn.execute('SELECT * FROM normalized_signals WHERE id=?',(leader['signal_id'],)).fetchone()
        if not signal:
            raise ValueError('original_signal_unavailable')
        members=self._delivery_job_ids(conn,int(leader['id']))
        rows=[dict(row) for row in conn.execute('SELECT * FROM execution_jobs WHERE id IN (%s) ORDER BY id' %
            ','.join('?' for _ in members),members).fetchall()]
        if any(row['user_id']!=leader['user_id'] or row['signal_id']!=leader['signal_id'] or
               row['delivery_identity_json']!=leader['delivery_identity_json'] or row['betting_protocol_json']!=leader['betting_protocol_json']
               for row in rows):
            raise ValueError('combined_original_identity_mismatch')
        rows.sort(key=lambda row:(row['id']!=leader['id'],row['id']))
        stake=_safe_json_loads(leader['stake_plan_json'])
        stake['amount']=_round_money(sum(float(_safe_json_loads(row['stake_plan_json']).get('amount') or 0) for row in rows))
        attempt=conn.execute('SELECT * FROM execution_attempts WHERE job_id=? ORDER BY id DESC LIMIT 1',(leader['id'],)).fetchone()
        original={'token':attempt['attempt_token'] if attempt else leader['claim_token'],
                  'no':int(attempt['attempt_no']) if attempt else 1,
                  'executor_id':attempt['executor_instance_id'] if attempt else leader['claim_executor'],
                  'executed_at':attempt['executed_at'] if attempt else leader['created_at']}
        evidence=_safe_json_loads(leader['delivery_evidence_json'])
        if attempt and attempt['remote_message_id'] and not evidence.get('message_id'):
            evidence['message_id']=attempt['remote_message_id']
        return {'job_id':str(leader['id']),'signal_id':str(leader['signal_id']),
                'lottery_type':str(signal['lottery_type']),'issue_no':str(signal['issue_no']),
                'bet_type':str(signal['bet_type']),'bet_value':str(signal['bet_value']),
                'message_text':' '.join(str(row['planned_message_text']) for row in rows),
                'stake_plan':stake,'idempotency_key':leader['idempotency_key'],
                'execute_after':leader['execute_after'],'expire_at':leader['expire_at'],
                'target':{'type':target['executor_type'],'key':identity['target_key'],'name':target['target_name'],
                          'metadata':{'betting_protocol':normalize_protocol(_safe_json_loads(leader['betting_protocol_json']))}},
                'telegram_account':{'id':int(account['id']),'label':account['label'],'phone':account['phone'],
                                    'session_path':account['session_path']} if account else None,
                'original_attempt':original,'delivery_evidence':evidence}

    def claim_execution_reconciliations(self, *, executor_id: str, limit: int = 1) -> list[dict]:
        if not executor_id or not self._fetch_one('SELECT 1 FROM executor_instances WHERE executor_id=?',(executor_id,)):
            raise ValueError('执行器未注册')
        now=_parse_iso8601(_utc_now_iso());stamp=_format_iso8601(now)
        items=[]
        with self.transaction() as unit:
            conn=unit._transaction_connection
            candidates=conn.execute('''SELECT j.* FROM execution_jobs j
                LEFT JOIN execution_reconciliation_state r ON r.leader_job_id=j.id
                WHERE j.status='unconfirmed' AND j.send_with_job_id IS NULL
                  AND COALESCE((SELECT a.executor_instance_id FROM execution_attempts a WHERE a.job_id=j.id ORDER BY a.id DESC LIMIT 1),j.claim_executor)=?
                  AND COALESCE(r.next_check_at,'')<=? AND COALESCE(r.lease_until,'')<=?
                ORDER BY COALESCE(r.next_check_at,''),j.id LIMIT ?''',
                (executor_id,stamp,stamp,max(10,min(int(limit),10)*5))).fetchall()
            for raw in candidates:
                leader=dict(raw)
                try:
                    payload=unit._execution_reconciliation_payload(conn,leader)
                except ValueError as exc:
                    conn.execute('''INSERT INTO execution_reconciliation_state(leader_job_id,next_check_at,last_reason,updated_at)
                        VALUES(?,?,?,?) ON CONFLICT(leader_job_id) DO UPDATE SET next_check_at=excluded.next_check_at,
                        last_reason=excluded.last_reason,updated_at=excluded.updated_at''',
                        (leader['id'],_format_iso8601(now+timedelta(hours=1)),str(exc),stamp))
                    continue
                token=secrets.token_hex(16)
                conn.execute('''INSERT INTO execution_reconciliation_state
                    (leader_job_id,lease_token,lease_executor,lease_until,original_attempt_token,updated_at)
                    VALUES(?,?,?,?,?,?) ON CONFLICT(leader_job_id) DO UPDATE SET lease_token=excluded.lease_token,
                        lease_executor=excluded.lease_executor,lease_until=excluded.lease_until,
                        original_attempt_token=excluded.original_attempt_token,updated_at=excluded.updated_at''',
                    (leader['id'],token,executor_id,_format_iso8601(now+timedelta(seconds=30)),payload['original_attempt']['token'],stamp))
                payload['reconciliation_token']=token;items.append(payload)
                if len(items)>=max(1,min(int(limit),10)):
                    break
        return items

    @staticmethod
    def _verified_reconciliation_result(payload: dict, outcome: str, evidence: dict) -> tuple[str,dict]:
        for field in ('verified_message','acceptance_reply','opening_evidence','current_opening_evidence','acceptance'):
            if field in evidence and evidence[field] is not None and not isinstance(evidence[field],dict):
                raise ValueError('核对证据 %s 必须为对象' % field)
        def evidence_time(value: Any) -> datetime:
            if not isinstance(value,str) or not value.strip():
                raise ValueError('核对证据时间必须为 ISO 字符串')
            return _parse_iso8601(value)
        account_id=(payload.get('telegram_account') or {}).get('id')
        if (evidence.get('target_key')!=payload['target']['key'] or evidence.get('telegram_account_id')!=account_id
                or evidence.get('text')!=payload['message_text'] or str(evidence.get('issue_no') or '')!=payload['issue_no']):
            raise ValueError('核对证据的原账号、目标、内容或期号不匹配')
        message_id=evidence.get('message_id')
        if isinstance(message_id,bool) or not str(message_id or '').isdigit() or int(message_id)<=0:
            raise ValueError('核对证据缺少原消息标识')
        date=evidence.get('telegram_message_date')
        if not date:
            raise ValueError('核对证据缺少原消息时间')
        sent=evidence_time(date)
        if not (_parse_iso8601(payload['execute_after'])-timedelta(seconds=2)<=sent<=
                _parse_iso8601(payload['expire_at'])+timedelta(seconds=2)):
            raise ValueError('原消息时间不在原发送窗口内')
        provenance=evidence.get('provenance')
        if provenance=='remote_history':
            verified=evidence.get('verified_message') or {}
            if (str(verified.get('id'))!=str(message_id) or verified.get('out') is not True
                    or verified.get('text')!=payload['message_text'] or evidence_time(verified.get('date'))!=sent):
                raise ValueError('历史消息证据不完整')
        elif provenance!='local_result':
            raise ValueError('核对证据来源无效')
        protocol=normalize_protocol(payload['target']['metadata']['betting_protocol'])
        if outcome=='transport_confirmed':
            if protocol['mode']!='legacy':
                raise ValueError('本目标须有受理回执，消息送达不足以结算')
            return 'delivered',{}
        reply=evidence.get('acceptance_reply')
        if not isinstance(reply,dict) or reply.get('sender_id')!=protocol.get('bot_id') or str(reply.get('reply_to'))!=str(message_id):
            raise ValueError('缺少可信机器人对应原消息的回复')
        if (isinstance(reply.get('id'),bool) or not str(reply.get('id') or '').isdigit()
                or int(reply['id'])<=0 or not isinstance(reply.get('text'),str) or not reply.get('date')):
            raise ValueError('受理回复证据不完整')
        replied=evidence_time(reply['date'])
        if replied<sent-timedelta(seconds=2):
            raise ValueError('受理回复早于原消息')
        parsed=parse_acceptance([reply],protocol,int(message_id),payload['issue_no'],payload['message_text'],
                                evidence.get('opening_evidence') or {},evidence.get('current_opening_evidence') or {})
        if parsed.get('state')!=outcome:
            raise ValueError('受理证据的期号、玩法、金额或结论不匹配')
        period=str(parsed.get('target_round_id') or '')
        if outcome=='accepted' and not (period.isdigit() and len(period)<20):
            if provenance!='local_result' or not evidence.get('acceptance_checked_at') or not evidence.get('send_finished_at'):
                raise ValueError('历史不透明轮号缺少当时映射证据')
            checked=evidence_time(evidence['acceptance_checked_at']);finished=evidence_time(evidence['send_finished_at'])
            if not (finished-timedelta(seconds=2)<=replied<=checked+timedelta(seconds=2)
                    and 0<=(checked-finished).total_seconds()<=protocol['ack_timeout_seconds']+6
                    and replied<=_parse_iso8601(payload['expire_at'])+timedelta(seconds=protocol['ack_timeout_seconds']+6)):
                raise ValueError('不透明轮号受理证据时序不一致')
        return ('delivered' if outcome=='accepted' else 'rejected'),parsed

    def reconcile_execution_delivery(self, *, job_id: int, executor_id: str, payload: dict) -> dict:
        token=payload.get('reconciliation_token');outcome=payload.get('outcome')
        if not isinstance(token,str) or not token or outcome not in {'unknown','transport_confirmed','accepted','rejected'}:
            raise ValueError('核对标识或结论不合法')
        evidence=payload.get('evidence') or {}
        if not isinstance(evidence,dict) or len(_safe_json_dumps(evidence))>24000:
            raise ValueError('核对证据不合法或过长')
        reason=str(payload.get('reason') or '')[:500]
        stamp=_utc_now_iso();now=_parse_iso8601(stamp)
        with self.transaction() as unit:
            conn=unit._transaction_connection
            members=unit._delivery_job_ids(conn,int(job_id));leader=conn.execute('SELECT * FROM execution_jobs WHERE id=?',(members[0],)).fetchone()
            if not leader or not executor_id:
                raise ValueError('原任务或执行器不存在')
            prior=conn.execute('SELECT * FROM execution_reconciliation_audits WHERE reconciliation_token=?',(token,)).fetchone()
            if prior:
                if prior['executor_id']!=executor_id or int(prior['leader_job_id'])!=int(leader['id']):
                    raise ValueError('核对标识归属不匹配')
                return {'job_id':str(leader['id']),'delivery_status':prior['delivery_status'],'duplicate':True}
            lease=conn.execute('SELECT * FROM execution_reconciliation_state WHERE leader_job_id=?',(leader['id'],)).fetchone()
            if (not lease or lease['lease_token']!=token or lease['lease_executor']!=executor_id
                    or not lease['lease_until'] or _parse_iso8601(lease['lease_until'])<=now
                    or lease['original_attempt_token']!=payload.get('original_attempt_token')):
                raise ValueError('核对租约或原发送标识不匹配')
            original=unit._execution_reconciliation_payload(conn,dict(leader))
            if original['original_attempt']['executor_id']!=executor_id or original['original_attempt']['token']!=payload.get('original_attempt_token'):
                raise ValueError('原发送尝试已改变')
            status=str(leader['status'])
            verified={}
            if outcome!='unknown':
                desired,verified=unit._verified_reconciliation_result(original,outcome,evidence)
                if status not in ('unconfirmed',desired):
                    outcome='unknown';reason='conflicting_delivery_evidence'
                elif status=='unconfirmed':
                    status=desired
                    combined={**evidence,'acceptance':verified} if verified else evidence
                    for member in members:
                        current=conn.execute('SELECT * FROM execution_jobs WHERE id=?',(member,)).fetchone()
                        if current['status']!='unconfirmed':
                            raise ValueError('合并发送成员的核对状态不一致')
                        conn.execute('''UPDATE execution_jobs SET status=?,acceptance_status=?,delivery_evidence_json=?,
                            retry_eligible=0,error_message=NULL,updated_at=? WHERE id=?''',
                            (status,verified.get('state',''),_safe_json_dumps(combined),stamp,member))
                    for member in members:
                        event=conn.execute('SELECT progression_event_id FROM execution_jobs WHERE id=?',(member,)).fetchone()
                        if event['progression_event_id']:
                            unit._sync_progression_event_delivery_status(conn,progression_event_id=event['progression_event_id'],now=stamp)
                    unit._refresh_archive_delivery_status(conn,members,stamp)
            reconciliation_id=conn.execute('''INSERT INTO execution_reconciliation_audits
                (leader_job_id,user_id,executor_id,reconciliation_token,original_attempt_token,outcome,
                 delivery_status,evidence_json,reason,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)''',
                (leader['id'],leader['user_id'],executor_id,token,payload.get('original_attempt_token'),outcome,status,
                 _safe_json_dumps(evidence),reason,stamp)).lastrowid
            delay=min(3600,30*2**min(int(lease['check_count']),7))
            conn.execute('''UPDATE execution_reconciliation_state SET lease_until=NULL,check_count=check_count+1,
                next_check_at=?,last_outcome=?,last_reason=?,updated_at=? WHERE leader_job_id=?''',
                (_format_iso8601(now+timedelta(seconds=delay)),outcome,reason,stamp,leader['id']))
            from pc28touzhu.services.execution_observation import record_delivery
            for member in members:
                record_delivery(conn,job_id=member,now=stamp,identity='reconciliation:%s:%s'%(reconciliation_id,member),
                    reported_status=status,executed_at=evidence.get('telegram_message_date') or stamp)
        return {'job_id':str(leader['id']),'delivery_status':status,'outcome':outcome}

    def upsert_auto_trigger_cycle_session(self, *, rule_id: int, subscription_id: int, user_id: int, values: dict) -> dict:
        self._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id)
        with self.transaction() as unit:
            current = unit.get_auto_trigger_cycle_session(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id) or {}
            data = {**current, **values}
            status = str(data.get('status') or 'waiting')
            if status not in {'waiting', 'running', 'continuation', 'day_closed', 'blocked'}:
                raise ValueError('自动过关会话状态无效')
            allowed = ['status', 'active_run_id', 'start_stat_date', 'last_start_issue', 'last_completed_issue', 'stop_reason',
                       'blocked_stat_date','stop_scope','cause_event_id']
            fields = {key: data.get(key, None if key in ('active_run_id','cause_event_id') else '') for key in allowed}
            fields['status'] = status
            fields.update({
                'policy_json': _safe_json_dumps(data.get('policy') or {}),
                'legacy_policy_json': _safe_json_dumps(current.get('legacy_policy') or data.get('legacy_policy') or {}),
                'participating_route_ids_json': _safe_json_dumps(data.get('participating_route_ids') or []),
                'updated_at': _utc_now_iso(),
            })
            columns = ['rule_id', 'subscription_id', 'user_id', *fields]
            with unit._connect() as conn:
                conn.execute('INSERT INTO auto_trigger_cycle_sessions (%s) VALUES (%s) ON CONFLICT(rule_id,subscription_id) DO UPDATE SET %s' % (
                    ','.join(columns), ','.join('?' for _ in columns), ','.join('%s=excluded.%s' % (key,key) for key in fields)),
                    (int(rule_id), int(subscription_id), int(user_id), *fields.values()))
            return unit.get_auto_trigger_cycle_session(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id) or {}

    def get_auto_trigger_cycle_daily_starts(self, *, rule_id: int, subscription_id: int, user_id: int, stat_date: str) -> dict:
        self._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id)
        return self._fetch_one('''SELECT * FROM auto_trigger_cycle_daily_starts
            WHERE rule_id=? AND subscription_id=? AND user_id=? AND stat_date=?''',
            (int(rule_id), int(subscription_id), int(user_id), str(stat_date))) or {
                'rule_id': int(rule_id), 'subscription_id': int(subscription_id), 'user_id': int(user_id),
                'stat_date': str(stat_date), 'starts_count': 0, 'last_start_issue': '',
            }

    def claim_auto_trigger_cycle_start(self, *, rule_id: int, subscription_id: int, user_id: int,
                                       stat_date: str, started_issue_no: str, max_starts_per_day: int,
                                       policy: dict, route_ids: list[int], window_id: str = '') -> dict:
        """启动额度与独立run一起认领；派单失败由调用者回滚外层事务。"""
        if isinstance(max_starts_per_day, bool) or not isinstance(max_starts_per_day, int) or not 0 <= max_starts_per_day <= 1000:
            raise ValueError('每天最多启动次数必须是 0 到 1000 的整数，0 表示不限')
        with self.transaction() as unit:
            rule, sub = unit._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id)
            route_ids = list(dict.fromkeys(int(value) for value in route_ids))
            if not route_ids:
                raise ValueError('新自动过关轮必须有参与路由')
            for route_id in route_ids:
                if route_id <= 0:
                    raise ValueError('新自动过关轮必须有有效路由')
                unit._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id, user_id=user_id, route_id=route_id)
            daily = unit.get_auto_trigger_cycle_daily_starts(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id,stat_date=stat_date)
            session = unit.get_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id) or {}
            reason = ''
            if rule.get('status') != 'active':
                reason = 'rule_not_active'
            elif rule.get('scope_mode') == 'selected_subscriptions' and int(subscription_id) not in _safe_json_loads_list(rule.get('subscription_ids_json')):
                reason = 'subscription_outside_rule_scope'
            elif sub.get('status') not in {'active','standby'}:
                reason = 'subscription_not_active'
            elif session.get('status') == 'running':
                reason = 'cycle_running'
            elif session.get('status') == 'blocked':
                reason = str(session.get('stop_reason') or 'cycle_blocked')
            elif session.get('status') == 'day_closed' and (session.get('blocked_stat_date') or session.get('start_stat_date')) == str(stat_date):
                reason = str(session.get('stop_reason') or 'cycle_day_closed')
            elif max_starts_per_day and int(daily['starts_count']) >= max_starts_per_day:
                reason = 'cycle_daily_limit'
            elif session.get('last_start_issue') and self._cycle_issue_not_newer(started_issue_no, session['last_start_issue']):
                reason = 'cycle_issue_already_started'
            elif unit._fetch_one('''SELECT 1 FROM auto_trigger_cycle_states WHERE rule_id=? AND subscription_id=? AND pending_plan_json != '' LIMIT 1''', (int(rule_id),int(subscription_id))):
                reason = 'cycle_pending_settlement'
            # 与日额度、run 及派单共用同一写事务；并发或进程重启不能重复占用时段。
            window_limit = 1 if policy.get('mode') == 'legacy' else policy.get('max_starts_per_window', 1)
            if isinstance(window_limit, bool) or not isinstance(window_limit, int) or not 0 <= window_limit <= 1000:
                raise ValueError('每个时段最多启动次数必须为 0 到 1000 的整数，0 表示不限')
            if not reason and window_id and rule.get('trigger_mode') in {'schedule', 'condition_schedule'} and window_limit:
                counts = schedule_window_start_counts(unit.list_auto_trigger_rule_runs_for_subscription_date(
                    rule_id=rule_id, subscription_id=subscription_id, stat_date=stat_date))
                if counts.get(str(window_id), 0) >= window_limit:
                    reason = 'schedule_window_limit'
            if reason:
                return {'claimed': False, 'reason': reason, 'run': None, 'starts_count': int(daily['starts_count'])}
            ordinal = int(daily['starts_count']) + 1
            key = 'roll:%s%s' % (ordinal, (':' + str(window_id)) if window_id else '')
            # 唯一日轮身份不重用已有历史。迁移日计数缺证据时也不可覆盖旧run。
            with unit._connect() as conn:
                while conn.execute('SELECT 1 FROM auto_trigger_rule_runs WHERE rule_id=? AND subscription_id=? AND stat_date=? AND window_id=?',
                                   (int(rule_id),int(subscription_id),str(stat_date),key)).fetchone():
                    ordinal += 1
                    key = 'roll:%s%s' % (ordinal, (':' + str(window_id)) if window_id else '')
                run = unit.ensure_auto_trigger_rule_run(rule_id=rule_id,user_id=user_id,subscription_id=subscription_id,stat_date=stat_date,
                    started_issue_no=started_issue_no,window_id=key)
                conn.execute('''INSERT INTO auto_trigger_cycle_daily_starts(rule_id,subscription_id,stat_date,user_id,starts_count,last_start_issue,updated_at)
                    VALUES(?,?,?,?,?,?,?) ON CONFLICT(rule_id,subscription_id,stat_date) DO UPDATE SET
                    starts_count=excluded.starts_count,last_start_issue=excluded.last_start_issue,updated_at=excluded.updated_at''',
                    (int(rule_id),int(subscription_id),str(stat_date),int(user_id),int(daily['starts_count'])+1,str(started_issue_no),_utc_now_iso()))
            unit.upsert_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id,values={
                'status':'running','active_run_id':run['id'],'start_stat_date':str(stat_date),'last_start_issue':str(started_issue_no),
                'stop_reason':'','policy':dict(policy),'participating_route_ids':route_ids,
                'blocked_stat_date':'','stop_scope':'','cause_event_id':None,
            })
            return {'claimed':True,'reason':'started','run':run,'starts_count':int(daily['starts_count'])+1}

    @staticmethod
    def _cycle_issue_not_newer(current: Any, previous: Any) -> bool:
        try:
            return int(str(current)) <= int(str(previous))
        except (ValueError,TypeError):
            return str(current) == str(previous)

    def complete_auto_trigger_cycle_session(self, *, rule_id: int, subscription_id: int, user_id: int,
                                           rule_run_id: int, completed_issue_no: str,
                                           status: str, stop_reason: str = '') -> dict:
        if status not in {'waiting','continuation','day_closed','blocked'}:
            raise ValueError('过关轮结束状态无效')
        with self.transaction() as unit:
            unit._validate_auto_cycle_owner(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id,rule_run_id=rule_run_id)
            session = unit.get_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id)
            if not session or int(session.get('active_run_id') or 0) != int(rule_run_id):
                return {'completed':False,'reason':'cycle_run_changed'}
            for route_id in session.get('participating_route_ids') or []:
                row = unit.get_auto_trigger_cycle_state(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id,route_id=route_id)
                if not row or int(row.get('rule_run_id') or 0) != int(rule_run_id) or row.get('pending_plan') or row.get('status') == 'running':
                    return {'completed':False,'reason':'cycle_routes_unfinished'}
            now = _utc_now_iso()
            with unit._connect() as conn:
                conn.execute("UPDATE auto_trigger_rule_runs SET status='closed',stop_reason=?,stopped_at=?,updated_at=? WHERE id=? AND status='active'",
                             (str(stop_reason),now,now,int(rule_run_id)))
                conn.execute("""UPDATE auto_trigger_route_subscription_runtime_runs SET status='closed',ended_at=?,end_reason=?,updated_at=?
                    WHERE auto_trigger_rule_run_id=? AND rule_id=? AND subscription_id=? AND user_id=? AND status='active'""",
                    (now,str(stop_reason or 'cycle_completed'),now,int(rule_run_id),int(rule_id),int(subscription_id),int(user_id)))
                if 0 in (session.get('participating_route_ids') or []):
                    # 旧无route自动单仅允许原腿完成；精确关闭其绑定的旧直派runtime，
                    # 不关闭同方案另外的手动runtime，不改原账本与事件归属。
                    conn.execute("""UPDATE subscription_runtime_runs SET status='closed',ended_at=?,end_reason=?,updated_at=?
                        WHERE auto_trigger_rule_run_id=? AND subscription_id=? AND user_id=? AND status='active'""",
                        (now,str(stop_reason or 'legacy_route_drained'),now,int(rule_run_id),int(subscription_id),int(user_id)))
            result = unit.upsert_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id,values={
                'status':status,'active_run_id':None,'last_completed_issue':str(completed_issue_no),'stop_reason':str(stop_reason),
            })
            return {'completed':True,'session':result}

    def ensure_auto_trigger_cycle_route_runtime(
        self, *, rule_id: int, subscription_id: int, route_id: int, user_id: int,
        rule_run_id: int, strategy: dict, started_issue_no: str, signal_id: Optional[int] = None,
    ) -> dict:
        """已认领的轮次建立自动续派入口，支持不立即派单；不消耗额外日额度。"""
        with self.transaction() as unit:
            unit._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id,
                route_id=route_id, user_id=user_id, rule_run_id=rule_run_id)
            session = unit.get_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id) or {}
            if session.get('status') != 'running' or int(session.get('active_run_id') or 0) != int(rule_run_id):
                raise ValueError('自动过关轮未运行')
            if int(route_id) not in (session.get('participating_route_ids') or []):
                raise ValueError('路由未参与此自动过关轮')
            if signal_id is not None:
                signal = unit.get_signal(int(signal_id)) or {}
                sub = unit.get_subscription(int(subscription_id)) or {}
                if not signal or int(signal.get('source_id') or 0) != int(sub.get('source_id') or 0):
                    raise ValueError('自动过关信号归属不匹配')
            with unit._connect() as conn:
                return unit._ensure_active_route_subscription_runtime_run(
                    conn, route_id=int(route_id),rule_id=int(rule_id),subscription_id=int(subscription_id),
                    user_id=int(user_id),issue_no=str(started_issue_no),signal_id=signal_id,
                    started_at=_utc_now_iso(),strategy=strategy,rule_run_id=int(rule_run_id),
                )

    def discard_unstarted_auto_trigger_cycle_routes(
        self, *, rule_id: int, subscription_id: int, user_id: int,
        rule_run_id: int, route_ids: list[int],
    ) -> dict:
        """部分路由成功时关闭本轮未实际起投的入口，不能影响历史资金或已派任务。"""
        discarded = []
        with self.transaction() as unit:
            unit._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id,
                user_id=user_id, rule_run_id=rule_run_id)
            for route_id in dict.fromkeys(int(value) for value in route_ids):
                unit._validate_auto_cycle_owner(rule_id=rule_id, subscription_id=subscription_id,
                    user_id=user_id, route_id=route_id)
                with unit._connect() as conn:
                    has_events = conn.execute('''SELECT 1 FROM subscription_progression_events
                        WHERE auto_trigger_rule_run_id=? AND auto_trigger_route_id=? AND subscription_id=? AND user_id=? LIMIT 1''',
                        (int(rule_run_id), route_id, int(subscription_id), int(user_id))).fetchone()
                    if has_events:
                        continue
                    run_row = conn.execute('SELECT capital_audit_json FROM auto_trigger_rule_runs WHERE id=?',
                                           (int(rule_run_id),)).fetchone()
                    audit = _safe_json_loads(run_row['capital_audit_json']) if run_row else {}
                    capital = (audit.get('routes') or {}).pop(str(route_id), None)
                    if capital:
                        conn.execute('''UPDATE auto_trigger_cycle_archives SET credit_applied_run_id=NULL,credit_applied_at=NULL
                            WHERE credit_applied_run_id=? AND (route_id=? OR capital_route_id=?) AND user_id=?''',
                            (int(rule_run_id),route_id,route_id,int(user_id)))
                        conn.execute('''UPDATE auto_trigger_cycle_archives SET carry_applied_run_id=NULL
                            WHERE carry_applied_run_id=? AND capital_route_id=? AND user_id=?''',
                            (int(rule_run_id),route_id,int(user_id)))
                        previous = capital.get('previous_cycle_state') or {}
                        if previous:
                            unit.upsert_auto_trigger_cycle_state(rule_id=rule_id,subscription_id=subscription_id,
                                route_id=route_id,user_id=user_id,rule_run_id=previous.get('rule_run_id'),
                                state=previous,policy=previous.get('policy') or {},pending_plan=previous.get('pending_plan'))
                        else:
                            conn.execute('''UPDATE auto_trigger_cycle_states SET balance=? WHERE rule_id=?
                                AND subscription_id=? AND route_id=? AND user_id=? AND rule_run_id=?''',
                                (capital.get('carry_balance') or 0,rule_id,subscription_id,route_id,user_id,rule_run_id))
                        audit.setdefault('discarded_routes',{})[str(route_id)]={'reason':'cycle_route_not_started'}
                        conn.execute('UPDATE auto_trigger_rule_runs SET capital_audit_json=? WHERE id=?',
                                     (_safe_json_dumps(audit),rule_run_id))
                    now = _utc_now_iso()
                    conn.execute('''UPDATE auto_trigger_route_subscription_runtime_runs
                        SET status='closed', ended_at=?, end_reason='cycle_route_not_started', updated_at=?
                        WHERE auto_trigger_rule_run_id=? AND route_id=? AND subscription_id=? AND user_id=? AND status='active' ''',
                        (now, now, int(rule_run_id), route_id, int(subscription_id), int(user_id)))
                    conn.execute('''UPDATE auto_trigger_cycle_states
                        SET status='stopped',stop_reason='cycle_route_not_started',updated_at=?
                        WHERE rule_id=? AND subscription_id=? AND route_id=? AND user_id=? AND rule_run_id=? AND pending_plan_json='' ''',
                        (now,int(rule_id),int(subscription_id),route_id,int(user_id),int(rule_run_id)))
                    discarded.append(route_id)
        return {'discarded_route_ids': discarded}

    def ensure_implicit_auto_trigger_route(self, *, rule_id: int, user_id: int, delivery_target_id: int) -> dict:
        with self.transaction() as unit:
            rule = unit._fetch_one('SELECT id FROM auto_trigger_rules WHERE id=? AND user_id=?',(int(rule_id),int(user_id)))
            target = unit._fetch_one('''SELECT dt.*, ta.status AS account_status FROM delivery_targets dt
                LEFT JOIN telegram_accounts ta ON ta.id=dt.telegram_account_id WHERE dt.id=? AND dt.user_id=?''',
                (int(delivery_target_id),int(user_id)))
            if not rule or not target or target.get('status') != 'active' or target.get('dispatch_mode') == 'direct_only':
                raise ValueError('规则投递目标不存在或不可用')
            if target.get('telegram_account_id') and target.get('account_status') != 'active':
                raise ValueError('规则投递账号不可用')
            with unit._connect() as conn:
                conn.execute('''INSERT INTO auto_trigger_rule_routes(rule_id,user_id,delivery_target_id,name,status,is_implicit)
                    VALUES(?,?,?,?,'active',1) ON CONFLICT(rule_id,delivery_target_id) WHERE is_implicit=1
                    DO UPDATE SET status='active',name=excluded.name''',
                    (int(rule_id),int(user_id),int(delivery_target_id),str(target.get('target_name') or '继承方案投递')))
                row = conn.execute('SELECT id FROM auto_trigger_rule_routes WHERE rule_id=? AND delivery_target_id=? AND is_implicit=1',
                                   (int(rule_id),int(delivery_target_id))).fetchone()
            return unit.get_auto_trigger_rule_route(int(row['id'])) or {}

    def list_auto_trigger_cycle_runtime(self, *, rule_id: int, user_id: int, stat_date: str) -> list[dict]:
        rule = self.get_auto_trigger_rule(int(rule_id))
        if not rule or int(rule['user_id']) != int(user_id):
            raise ValueError('规则不存在')
        subscriptions = self._fetch_all('SELECT id,name,strategy_json FROM user_subscriptions WHERE user_id=? ORDER BY id',(int(user_id),))
        selected = set(int(value) for value in rule.get('subscription_ids') or [])
        items = []
        for sub in subscriptions:
            owner = dict(rule_id=int(rule_id),subscription_id=int(sub['id']),user_id=int(user_id))
            session = self.get_auto_trigger_cycle_session(**owner) or {}
            existing_state = self._fetch_one(
                'SELECT 1 FROM auto_trigger_cycle_states WHERE rule_id=? AND subscription_id=? AND user_id=? LIMIT 1',
                (int(rule_id),int(sub['id']),int(user_id)),
            )
            outside_scope = rule.get('scope_mode') == 'selected_subscriptions' and int(sub['id']) not in selected
            if outside_scope and not session and not existing_state:
                continue
            strategy = upgrade_subscription_strategy(_safe_json_loads(sub.get('strategy_json')))
            if (strategy.get('staking_policy') or {}).get('mode') != 'win_streak_roll' and not session and not existing_state:
                continue
            daily = self.get_auto_trigger_cycle_daily_starts(**owner,stat_date=str(stat_date))
            recovery_rows=self._fetch_all('SELECT * FROM auto_trigger_cycle_archives WHERE rule_id=? AND subscription_id=? AND user_id=? ORDER BY id DESC',
                (int(rule_id),int(sub['id']),int(user_id)))
            unresolved={int(a['rule_run_id']) for a in recovery_rows if a['status']!='resolved'}
            def pending_credit(archive):
                return float(archive.get('capital_credit') or 0) if archive['status']=='resolved' and archive.get('credit_applied_run_id') is None and _safe_json_loads(archive.get('policy_json')).get('roll_mode','chain')=='chain' else 0.0
            current_run=self.get_auto_trigger_rule_run(int(session['active_run_id'])) if session.get('active_run_id') else None
            capital_routes=((current_run or {}).get('capital_audit') or {}).get('routes') or {}
            states = self._fetch_all('''SELECT c.*,r.name AS route_name,t.target_name FROM auto_trigger_cycle_states c
                LEFT JOIN auto_trigger_rule_routes r ON r.id=c.route_id LEFT JOIN delivery_targets t ON t.id=r.delivery_target_id
                WHERE c.rule_id=? AND c.subscription_id=? AND c.user_id=? ORDER BY c.route_id''',
                (int(rule_id),int(sub['id']),int(user_id)))
            routes = []
            for row in states:
                pending = _safe_json_loads(row.get('pending_plan_json'))
                routes.append({key:row.get(key) for key in ('route_id','status','balance','cycle_stake','win_streak','target_streak')} | {
                    'route_name':str(row.get('route_name') or row.get('target_name') or '继承方案投递'), 'pending_issue':str(pending.get('issue_no') or ''),
                    'reserved_stake':_round_money(sum(float(a['reserved_stake']) for a in recovery_rows if a['route_id']==row['route_id'])),
                    'pending_capital_credit':_round_money(sum(pending_credit(a) for a in recovery_rows if a['route_id']==row['route_id'])),
                    'current_top_up_amount':float((capital_routes.get(str(row['route_id'])) or {}).get('top_up_amount') or 0),
                })
            maximum = (rule.get('cycle_policy') or {}).get('max_starts_per_day')
            if maximum is None:
                maximum = (session.get('legacy_policy') or {}).get('max_cycles_per_day',1)
            window_limit = (rule.get('cycle_policy') or {}).get('max_starts_per_window', 1)
            window_counts = schedule_window_start_counts(self.list_auto_trigger_rule_runs_for_subscription_date(
                rule_id=int(rule['id']), subscription_id=int(sub['id']), stat_date=str(stat_date)))
            items.append({
                'subscription_id':int(sub['id']),'subscription_name':str(sub.get('name') or ''),'stat_date':str(stat_date),
                'starts_today':int(daily['starts_count']),'max_starts_per_day':int(maximum),'status':str(session.get('status') or 'waiting'),
                'active_run_id':session.get('active_run_id'),'start_stat_date':str(session.get('start_stat_date') or ''),
                'last_completed_issue':str(session.get('last_completed_issue') or ''),'stop_reason':str(session.get('stop_reason') or ''), 'routes':routes,
                'outside_scope': bool(outside_scope),
                'unresolved_run_count':len(unresolved),
                'reserved_stake':_round_money(sum(float(a['reserved_stake']) for a in recovery_rows)),
                'pending_capital_credit':_round_money(sum(pending_credit(a) for a in recovery_rows)),
                'last_interrupted_run_id':recovery_rows[0]['rule_run_id'] if recovery_rows else None,
                'last_interrupted_at':recovery_rows[0]['detached_at'] if recovery_rows else None,
                'last_interruption_reason':recovery_rows[0]['reason'] if recovery_rows else '',
                'recovery_errors':[{'rule_run_id':a['rule_run_id'],'reason':a['recovery_error']} for a in recovery_rows if a.get('recovery_error')],
                'max_starts_per_window':int(window_limit),
                'window_starts':[{**window, 'starts_count':window_counts.get(str(window['id']), 0)}
                    for window in (rule.get('schedule') or {}).get('windows', [])],
            })
        return items

    def _ensure_normalized_signal_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(normalized_signals)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "dispatch_blocked_at": "ALTER TABLE normalized_signals ADD COLUMN dispatch_blocked_at TEXT",
            "dispatch_block_reason": "ALTER TABLE normalized_signals ADD COLUMN dispatch_block_reason TEXT",
            "dispatch_block_verdict_json": "ALTER TABLE normalized_signals ADD COLUMN dispatch_block_verdict_json TEXT",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)

    def _ensure_dispatch_lookup_indexes(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_normalized_signals_dispatch_blocked
            ON normalized_signals(status, published_at, id)
            WHERE dispatch_blocked_at IS NOT NULL
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_execution_jobs_signal ON execution_jobs(signal_id)"
        )
        # 过关滚仓玩法同期同目标会有两笔任务（主注/辅助各一条，leg_key 区分），
        # 唯一索引必须带上 leg_key；老库里的旧索引先删再建。
        conn.execute("DROP INDEX IF EXISTS idx_execution_jobs_signal_subscription_target")
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_jobs_signal_subscription_target
            ON execution_jobs(user_id, signal_id, subscription_id, delivery_target_id, leg_key)
            WHERE subscription_id IS NOT NULL
            """
        )

    def _ensure_route_runtime_run_columns(self, conn: sqlite3.Connection) -> None:
        columns = {str(row["name"]) for row in conn.execute(
            "PRAGMA table_info(auto_trigger_route_subscription_runtime_runs)"
        )}
        if "auto_trigger_rule_run_id" not in columns:
            conn.execute(
                "ALTER TABLE auto_trigger_route_subscription_runtime_runs ADD COLUMN auto_trigger_rule_run_id INTEGER"
            )

    def _ensure_subscription_financial_state_columns(self, conn: sqlite3.Connection) -> None:
        columns = {
            str(row["name"])
            for row in conn.execute("PRAGMA table_info(subscription_financial_state)").fetchall()
        }
        if "threshold_scope" not in columns:
            conn.execute(
                "ALTER TABLE subscription_financial_state ADD COLUMN threshold_scope TEXT NOT NULL DEFAULT 'subscription'"
            )

    def _ensure_progression_event_leg_column(self, conn: sqlite3.Connection) -> None:
        """存量库补齐两腿派单字段（过关滚仓玩法：同期主注/辅助注各一条事件）。"""
        try:
            columns = {
                str(row["name"])
                for row in conn.execute("PRAGMA table_info(subscription_progression_events)").fetchall()
            }
            if "leg_key" not in columns:
                conn.execute("ALTER TABLE subscription_progression_events ADD COLUMN leg_key TEXT NOT NULL DEFAULT ''")
        except sqlite3.OperationalError as exc:
            if "duplicate column name" not in str(exc):
                raise

    def _ensure_user_telegram_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(users)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "telegram_user_id": "ALTER TABLE users ADD COLUMN telegram_user_id INTEGER",
            "telegram_chat_id": "ALTER TABLE users ADD COLUMN telegram_chat_id TEXT",
            "telegram_username": "ALTER TABLE users ADD COLUMN telegram_username TEXT",
            "telegram_bound_at": "ALTER TABLE users ADD COLUMN telegram_bound_at TEXT",
            "telegram_bind_token": "ALTER TABLE users ADD COLUMN telegram_bind_token TEXT",
            "telegram_bind_token_expire_at": "ALTER TABLE users ADD COLUMN telegram_bind_token_expire_at TEXT",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)

    def _ensure_user_telegram_indexes(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_users_telegram_user_id_unique
            ON users(telegram_user_id)
            WHERE telegram_user_id IS NOT NULL
            """
        )
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_users_telegram_bind_token_unique
            ON users(telegram_bind_token)
            WHERE telegram_bind_token IS NOT NULL AND telegram_bind_token <> ''
            """
        )

    def _ensure_user_auth_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(users)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "session_version": "ALTER TABLE users ADD COLUMN session_version INTEGER NOT NULL DEFAULT 1",
            "last_login_at": "ALTER TABLE users ADD COLUMN last_login_at TEXT",
            "password_changed_at": "ALTER TABLE users ADD COLUMN password_changed_at TEXT",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)

    def _ensure_execution_safety_columns(self, conn):
        definitions = {
            'delivery_targets': {'betting_protocol_json': "TEXT NOT NULL DEFAULT '{}'"},
            'execution_jobs': {
                'retry_policy_version': 'INTEGER NOT NULL DEFAULT 0',
                'retry_eligible': 'INTEGER NOT NULL DEFAULT 0',
                'betting_protocol_json': "TEXT NOT NULL DEFAULT '{}'",
                'acceptance_status': "TEXT NOT NULL DEFAULT ''",
                'delivery_evidence_json': "TEXT NOT NULL DEFAULT '{}'",
                'delivery_identity_json': "TEXT NOT NULL DEFAULT '{}'",
                'telegram_random_id': 'TEXT', 'send_fingerprint': 'TEXT',
                'claim_token': 'TEXT', 'claim_until': 'TEXT', 'claim_executor': 'TEXT',
            },
            'execution_attempts': {'attempt_token': 'TEXT'},
        }
        for table, columns in definitions.items():
            existing = {row['name'] for row in conn.execute(f'PRAGMA table_info({table})')}
            for name, definition in columns.items():
                if name not in existing:
                    conn.execute(f'ALTER TABLE {table} ADD COLUMN {name} {definition}')
        conn.execute('CREATE TABLE IF NOT EXISTS execution_deferred_reports(job_id INTEGER NOT NULL,attempt_token TEXT NOT NULL,executor_id TEXT NOT NULL,PRIMARY KEY(job_id,attempt_token))')
        conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS idx_attempt_token ON execution_attempts(job_id,attempt_token) WHERE attempt_token IS NOT NULL')
        conn.execute("CREATE INDEX IF NOT EXISTS idx_retry_eligible ON execution_jobs(status,retry_eligible,execute_after,expire_at)")

    def _ensure_delivery_target_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(delivery_targets)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "dispatch_mode": "ALTER TABLE delivery_targets ADD COLUMN dispatch_mode TEXT NOT NULL DEFAULT 'shared' CHECK(dispatch_mode IN ('shared', 'rule_only', 'direct_only'))",
            "last_test_status": "ALTER TABLE delivery_targets ADD COLUMN last_test_status TEXT NOT NULL DEFAULT ''",
            "last_test_error_code": "ALTER TABLE delivery_targets ADD COLUMN last_test_error_code TEXT NOT NULL DEFAULT ''",
            "last_test_message": "ALTER TABLE delivery_targets ADD COLUMN last_test_message TEXT NOT NULL DEFAULT ''",
            "last_tested_at": "ALTER TABLE delivery_targets ADD COLUMN last_tested_at TEXT",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)

    def _ensure_telegram_account_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(telegram_accounts)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        if "deleted_at" not in existing_columns:
            conn.execute("ALTER TABLE telegram_accounts ADD COLUMN deleted_at TEXT")

    def _ensure_message_template_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(message_templates)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "name": "ALTER TABLE message_templates ADD COLUMN name TEXT NOT NULL DEFAULT ''",
            "config_json": "ALTER TABLE message_templates ADD COLUMN config_json TEXT NOT NULL DEFAULT '{}'",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)

    def _ensure_subscription_launch_columns(self, conn: sqlite3.Connection) -> None:
        columns = {row['name'] for row in conn.execute('PRAGMA table_info(user_subscriptions)')}
        for name, ddl in {
            'launch_mode': "ALTER TABLE user_subscriptions ADD COLUMN launch_mode TEXT NOT NULL DEFAULT 'legacy'",
            'direct_after_signal_id': 'ALTER TABLE user_subscriptions ADD COLUMN direct_after_signal_id INTEGER NOT NULL DEFAULT 0',
        }.items():
            if name not in columns:
                conn.execute(ddl)

    def _ensure_user_subscription_columns(self, conn: sqlite3.Connection) -> None:
        try:
            columns = {
                str(row["name"])
                for row in conn.execute("PRAGMA table_info(user_subscriptions)").fetchall()
            }
            if "name" not in columns:
                conn.execute("ALTER TABLE user_subscriptions ADD COLUMN name TEXT NOT NULL DEFAULT ''")
        except sqlite3.OperationalError as exc:
            # 并发初始化时另一进程可能已补列，忽略重复列错误
            if "duplicate column name" not in str(exc):
                raise

    def _rebuild_user_subscriptions_without_source_unique(self, conn: sqlite3.Connection) -> None:
        """同一个来源现在允许建多个不同玩法的跟单方案（如普通跟单 + 过关滚仓），
        因此去掉老表的 UNIQUE(user_id, source_id) 表约束；老库通过整表重建迁移。

        整个重建包在 BEGIN IMMEDIATE 里：多进程同时初始化时串行执行，
        拿到锁后重新检测，避免「A 删旧表的瞬间 B 建空表顶替」导致数据被清空。
        """
        conn.execute("BEGIN IMMEDIATE")
        try:
            unique_constraints = [
                index
                for index in conn.execute("PRAGMA index_list(user_subscriptions)").fetchall()
                if str(index["origin"] or "") == "u"
            ]
            if not unique_constraints:
                conn.execute("COMMIT")
                return
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute(
                """
                CREATE TABLE user_subscriptions_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    source_id INTEGER NOT NULL,
                    name TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'active',
                    strategy_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
                    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
                    FOREIGN KEY(user_id) REFERENCES users(id),
                    FOREIGN KEY(source_id) REFERENCES signal_sources(id)
                )
                """
            )
            source_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(user_subscriptions)").fetchall()}
            target_columns = [str(row["name"]) for row in conn.execute("PRAGMA table_info(user_subscriptions_new)").fetchall()]
            selected_columns = [column for column in target_columns if column in source_columns]
            if selected_columns:
                columns_sql = ", ".join(selected_columns)
                conn.execute(
                    "INSERT INTO user_subscriptions_new(%s) SELECT %s FROM user_subscriptions"
                    % (columns_sql, columns_sql)
                )
            conn.execute("DROP TABLE user_subscriptions")
            conn.execute("ALTER TABLE user_subscriptions_new RENAME TO user_subscriptions")
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.execute("PRAGMA foreign_keys = ON")

    def _ensure_execution_job_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(execution_jobs)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "subscription_id": "ALTER TABLE execution_jobs ADD COLUMN subscription_id INTEGER",
            "progression_event_id": "ALTER TABLE execution_jobs ADD COLUMN progression_event_id INTEGER",
            "auto_trigger_route_id": "ALTER TABLE execution_jobs ADD COLUMN auto_trigger_route_id INTEGER",
            "leg_key": "ALTER TABLE execution_jobs ADD COLUMN leg_key TEXT NOT NULL DEFAULT ''",
            "send_with_job_id": "ALTER TABLE execution_jobs ADD COLUMN send_with_job_id INTEGER REFERENCES execution_jobs(id)",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)

        conn.execute("""CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_jobs_send_with
                        ON execution_jobs(send_with_job_id) WHERE send_with_job_id IS NOT NULL""")

    def _ensure_progression_event_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(subscription_progression_events)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "prediction_hit": "ALTER TABLE subscription_progression_events ADD COLUMN prediction_hit INTEGER",
            "settlement_rule_id": "ALTER TABLE subscription_progression_events ADD COLUMN settlement_rule_id TEXT NOT NULL DEFAULT ''",
            "profit_delta": "ALTER TABLE subscription_progression_events ADD COLUMN profit_delta REAL NOT NULL DEFAULT 0",
            "loss_delta": "ALTER TABLE subscription_progression_events ADD COLUMN loss_delta REAL NOT NULL DEFAULT 0",
            "net_delta": "ALTER TABLE subscription_progression_events ADD COLUMN net_delta REAL NOT NULL DEFAULT 0",
            "settlement_snapshot_json": "ALTER TABLE subscription_progression_events ADD COLUMN settlement_snapshot_json TEXT NOT NULL DEFAULT '{}'",
            "result_context_json": "ALTER TABLE subscription_progression_events ADD COLUMN result_context_json TEXT NOT NULL DEFAULT '{}'",
            "auto_trigger_rule_id": "ALTER TABLE subscription_progression_events ADD COLUMN auto_trigger_rule_id INTEGER",
            "auto_trigger_rule_run_id": "ALTER TABLE subscription_progression_events ADD COLUMN auto_trigger_rule_run_id INTEGER",
            "auto_trigger_route_id": "ALTER TABLE subscription_progression_events ADD COLUMN auto_trigger_route_id INTEGER",
            "auto_trigger_runtime_run_id": "ALTER TABLE subscription_progression_events ADD COLUMN auto_trigger_runtime_run_id INTEGER",
            "auto_trigger_stat_date": "ALTER TABLE subscription_progression_events ADD COLUMN auto_trigger_stat_date TEXT NOT NULL DEFAULT ''",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)

    def _ensure_progression_event_route_indexes(self, conn: sqlite3.Connection) -> None:
        indexes = conn.execute("PRAGMA index_list(subscription_progression_events)").fetchall()
        for index in indexes:
            index_name = str(index["name"])
            if index_name.startswith("sqlite_autoindex_subscription_progression_events_"):
                self._rebuild_progression_events_without_table_unique(conn)
                break
        # 过关滚仓玩法同一期同信号会有两条事件（主注/辅助各一条，leg_key 区分），
        # 因此唯一索引必须带上 leg_key；老库里的旧索引先删再建。
        conn.execute(
            "DROP INDEX IF EXISTS idx_progression_events_subscription_signal_legacy"
        )
        conn.execute(
            "DROP INDEX IF EXISTS idx_progression_events_subscription_signal_route"
        )
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_progression_events_subscription_signal_legacy
            ON subscription_progression_events(subscription_id, signal_id, leg_key)
            WHERE auto_trigger_route_id IS NULL
            """
        )
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_progression_events_subscription_signal_route
            ON subscription_progression_events(subscription_id, signal_id, auto_trigger_route_id, leg_key)
            WHERE auto_trigger_route_id IS NOT NULL
            """
        )

    def _rebuild_progression_events_without_table_unique(self, conn: sqlite3.Connection) -> None:
        conn.commit()
        conn.execute("PRAGMA foreign_keys = OFF")
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS subscription_progression_events_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    subscription_id INTEGER NOT NULL,
                    user_id INTEGER NOT NULL,
                    signal_id INTEGER NOT NULL,
                    issue_no TEXT NOT NULL DEFAULT '',
                    progression_step INTEGER NOT NULL DEFAULT 1,
                    stake_amount REAL NOT NULL DEFAULT 0,
                    base_stake REAL NOT NULL DEFAULT 0,
                    multiplier REAL NOT NULL DEFAULT 2,
                    max_steps INTEGER NOT NULL DEFAULT 1,
                    refund_action TEXT NOT NULL DEFAULT 'hold',
                    cap_action TEXT NOT NULL DEFAULT 'reset',
                    status TEXT NOT NULL DEFAULT 'pending',
                    resolved_result_type TEXT NOT NULL DEFAULT '',
                    prediction_hit INTEGER,
                    settlement_rule_id TEXT NOT NULL DEFAULT '',
                    profit_delta REAL NOT NULL DEFAULT 0,
                    loss_delta REAL NOT NULL DEFAULT 0,
                    net_delta REAL NOT NULL DEFAULT 0,
                    settlement_snapshot_json TEXT NOT NULL DEFAULT '{}',
                    result_context_json TEXT NOT NULL DEFAULT '{}',
                    auto_trigger_rule_id INTEGER,
                    auto_trigger_rule_run_id INTEGER,
                    auto_trigger_route_id INTEGER,
                    auto_trigger_runtime_run_id INTEGER,
                    auto_trigger_stat_date TEXT NOT NULL DEFAULT '',
                    settled_at TEXT,
                    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
                    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
                    FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
                    FOREIGN KEY(user_id) REFERENCES users(id),
                    FOREIGN KEY(signal_id) REFERENCES normalized_signals(id),
                    FOREIGN KEY(auto_trigger_route_id) REFERENCES auto_trigger_rule_routes(id)
                )
                """
            )
            source_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(subscription_progression_events)").fetchall()}
            target_columns = [str(row["name"]) for row in conn.execute("PRAGMA table_info(subscription_progression_events_new)").fetchall()]
            selected_columns = [column for column in target_columns if column in source_columns]
            if selected_columns:
                columns_sql = ", ".join(selected_columns)
                conn.execute(
                    "INSERT OR IGNORE INTO subscription_progression_events_new(%s) SELECT %s FROM subscription_progression_events"
                    % (columns_sql, columns_sql)
                )
            conn.execute("DROP TABLE subscription_progression_events")
            conn.execute("ALTER TABLE subscription_progression_events_new RENAME TO subscription_progression_events")
        finally:
            conn.execute("PRAGMA foreign_keys = ON")

    def _ensure_subscription_runtime_run_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(subscription_runtime_runs)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "play_filter_json": "ALTER TABLE subscription_runtime_runs ADD COLUMN play_filter_json TEXT NOT NULL DEFAULT '{}'",
            "auto_trigger_rule_run_id": "ALTER TABLE subscription_runtime_runs ADD COLUMN auto_trigger_rule_run_id INTEGER",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_progression_events_auto_trigger_rule
            ON subscription_progression_events(auto_trigger_rule_id, user_id, auto_trigger_stat_date)
            """
        )

    def _ensure_auto_trigger_rule_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(auto_trigger_rules)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "guard_groups_json": "ALTER TABLE auto_trigger_rules ADD COLUMN guard_groups_json TEXT NOT NULL DEFAULT '[]'",
            "daily_risk_control_json": "ALTER TABLE auto_trigger_rules ADD COLUMN daily_risk_control_json TEXT NOT NULL DEFAULT '{}'",
            "trigger_mode": "ALTER TABLE auto_trigger_rules ADD COLUMN trigger_mode TEXT NOT NULL DEFAULT 'condition'",
            "schedule_json": "ALTER TABLE auto_trigger_rules ADD COLUMN schedule_json TEXT NOT NULL DEFAULT '{}'",
            "cycle_policy_json": "ALTER TABLE auto_trigger_rules ADD COLUMN cycle_policy_json TEXT NOT NULL DEFAULT '{}'",
        }
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)

    def _ensure_auto_trigger_rule_run_columns(self, conn: sqlite3.Connection) -> None:
        columns = {
            str(row["name"])
            for row in conn.execute("PRAGMA table_info(auto_trigger_rule_runs)").fetchall()
        }
        if "window_id" not in columns:
            conn.execute("ALTER TABLE auto_trigger_rule_runs ADD COLUMN window_id TEXT NOT NULL DEFAULT ''")
        self._rebuild_auto_trigger_rule_runs_with_window_unique(conn)
        columns = {str(row['name']) for row in conn.execute('PRAGMA table_info(auto_trigger_rule_runs)')}
        if 'capital_audit_json' not in columns:
            conn.execute("ALTER TABLE auto_trigger_rule_runs ADD COLUMN capital_audit_json TEXT NOT NULL DEFAULT '{}'")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_auto_trigger_rule_runs_subscription "
            "ON auto_trigger_rule_runs(subscription_id, user_id, id)"
        )

    def _rebuild_auto_trigger_rule_runs_with_window_unique(self, conn: sqlite3.Connection) -> None:
        """旧表唯一键为 (rule_id, subscription_id, stat_date)，只允许一天一轮。

        多窗口定时任务要求同一天可以按窗口各开一轮，这里检测到旧的三列唯一
        自动索引时重建表，把唯一键扩成 (rule_id, subscription_id, stat_date, window_id)。
        """
        needs_rebuild = False
        for index in conn.execute("PRAGMA index_list(auto_trigger_rule_runs)").fetchall():
            if int(index["unique"] or 0) != 1:
                continue
            index_columns = [
                str(row["name"])
                for row in conn.execute("PRAGMA index_info(%s)" % str(index["name"])).fetchall()
            ]
            if index_columns == ["rule_id", "subscription_id", "stat_date"]:
                needs_rebuild = True
                break
        if not needs_rebuild:
            return
        conn.commit()
        conn.execute("PRAGMA foreign_keys = OFF")
        try:
            conn.execute(
                """
                CREATE TABLE auto_trigger_rule_runs_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    rule_id INTEGER NOT NULL,
                    user_id INTEGER NOT NULL,
                    subscription_id INTEGER NOT NULL,
                    stat_date TEXT NOT NULL,
                    window_id TEXT NOT NULL DEFAULT '',
                    started_issue_no TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'active',
                    stop_reason TEXT NOT NULL DEFAULT '',
                    started_at TEXT NOT NULL,
                    stopped_at TEXT,
                    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
                    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
                    FOREIGN KEY(rule_id) REFERENCES auto_trigger_rules(id),
                    FOREIGN KEY(user_id) REFERENCES users(id),
                    FOREIGN KEY(subscription_id) REFERENCES user_subscriptions(id),
                    UNIQUE(rule_id, subscription_id, stat_date, window_id)
                )
                """
            )
            source_columns = {
                str(row["name"])
                for row in conn.execute("PRAGMA table_info(auto_trigger_rule_runs)").fetchall()
            }
            target_columns = [
                str(row["name"])
                for row in conn.execute("PRAGMA table_info(auto_trigger_rule_runs_new)").fetchall()
            ]
            selected_columns = [column for column in target_columns if column in source_columns]
            if selected_columns:
                columns_sql = ", ".join(selected_columns)
                conn.execute(
                    "INSERT INTO auto_trigger_rule_runs_new(%s) SELECT %s FROM auto_trigger_rule_runs"
                    % (columns_sql, columns_sql)
                )
            conn.execute("DROP TABLE auto_trigger_rule_runs")
            conn.execute("ALTER TABLE auto_trigger_rule_runs_new RENAME TO auto_trigger_rule_runs")
            conn.commit()
        finally:
            conn.execute("PRAGMA foreign_keys = ON")

    def _ensure_auto_trigger_rule_route_columns(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("PRAGMA table_info(auto_trigger_rule_routes)").fetchall()
        existing_columns = {str(row["name"]) for row in rows}
        column_definitions = {
            "route_risk_mode": "ALTER TABLE auto_trigger_rule_routes ADD COLUMN route_risk_mode TEXT NOT NULL DEFAULT 'inherit_rule'",
            "route_risk_control_json": "ALTER TABLE auto_trigger_rule_routes ADD COLUMN route_risk_control_json TEXT NOT NULL DEFAULT '{}'",
            "subscription_risk_mode": "ALTER TABLE auto_trigger_rule_routes ADD COLUMN subscription_risk_mode TEXT NOT NULL DEFAULT 'inherit_rule'",
            "subscription_risk_control_json": "ALTER TABLE auto_trigger_rule_routes ADD COLUMN subscription_risk_control_json TEXT NOT NULL DEFAULT '{}'",
        }
        added_columns: set[str] = set()
        for column_name, ddl in column_definitions.items():
            if column_name not in existing_columns:
                conn.execute(ddl)
                added_columns.add(column_name)
        if added_columns:
            conn.execute(
                """
                UPDATE auto_trigger_rule_routes
                SET route_risk_mode = CASE
                        WHEN risk_mode = 'override' THEN 'override'
                        WHEN risk_mode = 'disabled' THEN 'disabled'
                        ELSE 'inherit_rule'
                    END,
                    route_risk_control_json = CASE
                        WHEN risk_mode = 'override' THEN risk_control_json
                        ELSE '{}'
                    END,
                    subscription_risk_mode = CASE
                        WHEN risk_mode = 'disabled' THEN 'disabled'
                        ELSE 'inherit_subscription'
                    END,
                    subscription_risk_control_json = '{}'
                """
            )

    def _fetch_one(self, query: str, params: tuple) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute(query, params).fetchone()
        return dict(row) if row else None

    def _fetch_all(self, query: str, params: tuple = ()) -> list[Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def _serialize_source_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "owner_user_id": int(row["owner_user_id"]) if row["owner_user_id"] is not None else None,
            "source_type": str(row["source_type"]),
            "name": str(row["name"]),
            "status": str(row["status"]),
            "visibility": str(row["visibility"]),
            "config": _safe_json_loads(row.get("config_json")),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_user_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "username": str(row["username"]),
            "email": str(row["email"]) if row["email"] is not None else "",
            "role": str(row["role"]),
            "status": str(row["status"]),
            "session_version": int(row["session_version"]) if row.get("session_version") is not None else 1,
            "last_login_at": row.get("last_login_at"),
            "password_changed_at": row.get("password_changed_at"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_user_row_with_secret(self, row: Dict[str, Any]) -> Dict[str, Any]:
        data = self._serialize_user_row(row)
        data["password_hash"] = str(row.get("password_hash") or "")
        return data

    def _serialize_user_telegram_binding(self, row: Dict[str, Any]) -> Dict[str, Any]:
        bind_token = str(row.get("telegram_bind_token") or "").strip()
        return {
            "user_id": int(row["id"]),
            "is_bound": row.get("telegram_user_id") is not None and str(row.get("telegram_chat_id") or "").strip() != "",
            "telegram_user_id": int(row["telegram_user_id"]) if row.get("telegram_user_id") is not None else None,
            "telegram_chat_id": str(row.get("telegram_chat_id") or ""),
            "telegram_username": str(row.get("telegram_username") or ""),
            "telegram_bound_at": row.get("telegram_bound_at"),
            "bind_token": bind_token,
            "bind_token_expire_at": row.get("telegram_bind_token_expire_at"),
            "has_active_bind_token": bool(bind_token),
        }

    def _serialize_target_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            'betting_protocol': normalize_protocol(_safe_json_loads(row.get('betting_protocol_json'))),
            "dispatch_mode": str(row.get("dispatch_mode") or "shared"),
            "id": int(row["id"]),
            "user_id": int(row["user_id"]),
            "telegram_account_id": int(row["telegram_account_id"]) if row["telegram_account_id"] is not None else None,
            "executor_type": str(row["executor_type"]),
            "target_key": str(row["target_key"]),
            "target_name": str(row.get("target_name") or ""),
            "template_id": int(row["template_id"]) if row["template_id"] is not None else None,
            "status": str(row["status"]),
            "last_test_status": str(row.get("last_test_status") or ""),
            "last_test_error_code": str(row.get("last_test_error_code") or ""),
            "last_test_message": str(row.get("last_test_message") or ""),
            "last_tested_at": row.get("last_tested_at"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_telegram_account_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "user_id": int(row["user_id"]),
            "label": str(row["label"]),
            "phone": str(row["phone"]) if row["phone"] is not None else "",
            "session_path": str(row["session_path"]),
            "status": str(row["status"]),
            "meta": _safe_json_loads(row.get("meta_json")),
            "deleted_at": row.get("deleted_at"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_subscription_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        data = present_subscription_item(
            {
            "id": int(row["id"]),
            "user_id": int(row["user_id"]),
            "source_id": int(row["source_id"]),
            "name": str(row.get("name") or ""),
            "status": str(row["status"]),
            "launch_mode": str(row.get('launch_mode') or 'legacy'),
            "direct_after_signal_id": int(row.get('direct_after_signal_id') or 0),
            "strategy": _safe_json_loads(row.get("strategy_json")),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            }
        )
        if row.get("progression_current_step") is not None or row.get("pending_event_id") is not None:
            data["progression"] = {
                "current_step": int(row["progression_current_step"]) if row.get("progression_current_step") is not None else 1,
                "last_signal_id": int(row["progression_last_signal_id"]) if row.get("progression_last_signal_id") is not None else None,
                "last_issue_no": str(row.get("progression_last_issue_no") or ""),
                "last_result_type": str(row.get("progression_last_result_type") or ""),
                "pending_event_id": int(row["pending_event_id"]) if row.get("pending_event_id") is not None else None,
                "pending_issue_no": str(row.get("pending_issue_no") or ""),
                "pending_status": str(row.get("pending_status") or ""),
                "pending_group": _safe_json_loads(row.get("pending_snapshot_json")).get("group"),
            }
        if "financial_realized_profit" in row:
            data["financial"] = {
                "subscription_id": int(row["id"]),
                "user_id": int(row["financial_user_id"]) if row.get("financial_user_id") is not None else None,
                "realized_profit": _round_money(row.get("financial_realized_profit")),
                "realized_loss": _round_money(row.get("financial_realized_loss")),
                "net_profit": _round_money(row.get("financial_net_profit")),
                "threshold_status": str(row.get("financial_threshold_status") or ""),
                "threshold_scope": str(row.get("financial_threshold_scope") or "subscription"),
                "stopped_reason": str(row.get("financial_stopped_reason") or ""),
                "baseline_reset_at": row.get("financial_baseline_reset_at"),
                "baseline_reset_note": str(row.get("financial_baseline_reset_note") or ""),
                "last_settled_event_id": (
                    int(row["financial_last_settled_event_id"])
                    if row.get("financial_last_settled_event_id") is not None
                    else None
                ),
                "last_settled_at": row.get("financial_last_settled_at"),
                "updated_at": row.get("financial_updated_at"),
            }
        return data

    def _default_subscription_financial_state(self, subscription_id: int) -> Dict[str, Any]:
        return {
            "subscription_id": int(subscription_id),
            "user_id": None,
            "realized_profit": 0.0,
            "realized_loss": 0.0,
            "net_profit": 0.0,
            "threshold_status": "",
            "threshold_scope": "subscription",
            "stopped_reason": "",
            "baseline_reset_at": None,
            "baseline_reset_note": "",
            "last_settled_event_id": None,
            "last_settled_at": None,
            "updated_at": None,
        }

    def _default_route_subscription_financial_state(self, *, route_id: int, rule_id: int, subscription_id: int, user_id: int) -> Dict[str, Any]:
        return {
            "id": None,
            "route_id": int(route_id),
            "rule_id": int(rule_id),
            "subscription_id": int(subscription_id),
            "user_id": int(user_id),
            "realized_profit": 0.0,
            "realized_loss": 0.0,
            "net_profit": 0.0,
            "threshold_status": "",
            "stopped_reason": "",
            "baseline_reset_at": None,
            "baseline_reset_note": "",
            "last_settled_event_id": None,
            "last_settled_at": None,
            "updated_at": None,
        }

    def _serialize_subscription_financial_state_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "subscription_id": int(row["subscription_id"]),
            "user_id": int(row["user_id"]) if row.get("user_id") is not None else None,
            "realized_profit": _round_money(row.get("realized_profit")),
            "realized_loss": _round_money(row.get("realized_loss")),
            "net_profit": _round_money(row.get("net_profit")),
            "threshold_status": str(row.get("threshold_status") or ""),
            "threshold_scope": str(row.get("threshold_scope") or "subscription"),
            "stopped_reason": str(row.get("stopped_reason") or ""),
            "baseline_reset_at": row.get("baseline_reset_at"),
            "baseline_reset_note": str(row.get("baseline_reset_note") or ""),
            "last_settled_event_id": int(row["last_settled_event_id"]) if row.get("last_settled_event_id") is not None else None,
            "last_settled_at": row.get("last_settled_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_route_subscription_financial_state_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]) if row.get("id") is not None else None,
            "route_id": int(row["route_id"]),
            "rule_id": int(row["rule_id"]),
            "subscription_id": int(row["subscription_id"]),
            "user_id": int(row["user_id"]),
            "realized_profit": _round_money(row.get("realized_profit")),
            "realized_loss": _round_money(row.get("realized_loss")),
            "net_profit": _round_money(row.get("net_profit")),
            "threshold_status": str(row.get("threshold_status") or ""),
            "stopped_reason": str(row.get("stopped_reason") or ""),
            "baseline_reset_at": row.get("baseline_reset_at"),
            "baseline_reset_note": str(row.get("baseline_reset_note") or ""),
            "last_settled_event_id": int(row["last_settled_event_id"]) if row.get("last_settled_event_id") is not None else None,
            "last_settled_at": row.get("last_settled_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_message_template_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "user_id": int(row["user_id"]),
            "name": str(row.get("name") or ""),
            "lottery_type": str(row["lottery_type"]),
            "bet_type": str(row["bet_type"]),
            "template_text": str(row.get("template_text") or ""),
            "config": _safe_json_loads(row.get("config_json")),
            "status": str(row.get("status") or "active"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_progression_event_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "subscription_id": int(row["subscription_id"]),
            "user_id": int(row["user_id"]),
            "signal_id": int(row["signal_id"]),
            "issue_no": str(row.get("issue_no") or ""),
            "progression_step": int(row.get("progression_step") or 1),
            "stake_amount": float(row.get("stake_amount") or 0),
            "base_stake": float(row.get("base_stake") or 0),
            "multiplier": float(row.get("multiplier") or 2),
            "max_steps": int(row.get("max_steps") or 1),
            "refund_action": str(row.get("refund_action") or "hold"),
            "cap_action": str(row.get("cap_action") or "reset"),
            "status": str(row.get("status") or "pending"),
            "resolved_result_type": str(row.get("resolved_result_type") or ""),
            "prediction_hit": bool(row["prediction_hit"]) if row.get("prediction_hit") is not None else None,
            "settlement_rule_id": str(row.get("settlement_rule_id") or ""),
            "profit_delta": _round_money(row.get("profit_delta")),
            "loss_delta": _round_money(row.get("loss_delta")),
            "net_delta": _round_money(row.get("net_delta")),
            "settlement_snapshot": _safe_json_loads(row.get("settlement_snapshot_json")),
            "result_context": _safe_json_loads(row.get("result_context_json")),
            "auto_trigger_rule_id": int(row["auto_trigger_rule_id"]) if row.get("auto_trigger_rule_id") is not None else None,
            "auto_trigger_rule_run_id": int(row["auto_trigger_rule_run_id"]) if row.get("auto_trigger_rule_run_id") is not None else None,
            "auto_trigger_route_id": int(row["auto_trigger_route_id"]) if row.get("auto_trigger_route_id") is not None else None,
            "auto_trigger_runtime_run_id": int(row["auto_trigger_runtime_run_id"]) if row.get("auto_trigger_runtime_run_id") is not None else None,
            "auto_trigger_stat_date": str(row.get("auto_trigger_stat_date") or ""),
            "execution_contract_version": int(row.get("execution_contract_version") or 1),
            "admission_stat_date": str(row.get("admission_stat_date") or ""),
            "accounting_stat_date": str(row.get("accounting_stat_date") or ""),
            "draw_open_at": row.get("draw_open_at"),
            "result_available_at": row.get("result_available_at"),
            "execution_snapshot": _safe_json_loads(row.get("execution_snapshot_json")),
            "risk_accounted_version": int(row.get("risk_accounted_version") or 0),
            "risk_group_id": row.get("risk_group_id"),
            "execution_permission": _safe_json_loads(row.get("execution_permission_json")),
            "settled_at": row.get("settled_at"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_subscription_runtime_run_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "auto_trigger_route_id": int(row["route_id"]) if row.get("route_id") is not None else None,
            "auto_trigger_rule_id": int(row["rule_id"]) if row.get("rule_id") is not None else None,
            "auto_trigger_rule_run_id": int(row["auto_trigger_rule_run_id"]) if row.get("auto_trigger_rule_run_id") is not None else None,
            "subscription_id": int(row["subscription_id"]),
            "user_id": int(row["user_id"]),
            "status": str(row.get("status") or "active"),
            "play_filter": _safe_json_loads(row.get("play_filter_json")),
            "started_signal_id": int(row["started_signal_id"]) if row.get("started_signal_id") is not None else None,
            "started_issue_no": str(row.get("started_issue_no") or ""),
            "started_at": row.get("started_at"),
            "start_reason": str(row.get("start_reason") or ""),
            "ended_at": row.get("ended_at"),
            "end_reason": str(row.get("end_reason") or ""),
            "last_issue_no": str(row.get("last_issue_no") or ""),
            "last_result_type": str(row.get("last_result_type") or ""),
            "realized_profit": _round_money(row.get("realized_profit")),
            "realized_loss": _round_money(row.get("realized_loss")),
            "net_profit": _round_money(row.get("net_profit")),
            "settled_event_count": int(row.get("settled_event_count") or 0),
            "hit_count": int(row.get("hit_count") or 0),
            "miss_count": int(row.get("miss_count") or 0),
            "refund_count": int(row.get("refund_count") or 0),
            "baseline_reset_at": row.get("baseline_reset_at"),
            "baseline_reset_note": str(row.get("baseline_reset_note") or ""),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_auto_trigger_rule_daily_stat_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "rule_id": int(row["rule_id"]),
            "user_id": int(row["user_id"]),
            "stat_date": str(row.get("stat_date") or ""),
            "profit_amount": _round_money(row.get("profit_amount")),
            "loss_amount": _round_money(row.get("loss_amount")),
            "net_profit": _round_money(row.get("net_profit")),
            "settled_event_count": int(row.get("settled_event_count") or 0),
            "hit_count": int(row.get("hit_count") or 0),
            "miss_count": int(row.get("miss_count") or 0),
            "refund_count": int(row.get("refund_count") or 0),
            "status": str(row.get("status") or "active"),
            "stopped_reason": str(row.get("stopped_reason") or ""),
            "stopped_at": row.get("stopped_at"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_auto_trigger_rule_run_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "rule_id": int(row["rule_id"]),
            "user_id": int(row["user_id"]),
            "subscription_id": int(row["subscription_id"]),
            "stat_date": str(row.get("stat_date") or ""),
            "window_id": str(row.get("window_id") or ""),
            "started_issue_no": str(row.get("started_issue_no") or ""),
            "status": str(row.get("status") or "active"),
            "stop_reason": str(row.get("stop_reason") or ""),
            "blocked_stat_date": str(row.get("blocked_stat_date") or ""),
            "stop_scope": str(row.get("stop_scope") or ""),
            "cause_event_id": row.get("cause_event_id"),
            "started_at": row.get("started_at"),
            "stopped_at": row.get("stopped_at"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            "capital_audit": _safe_json_loads(row.get('capital_audit_json')),
        }

    def _serialize_auto_trigger_rule_route_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        legacy_risk_mode = str(row.get("risk_mode") or "inherit")
        route_risk_mode = str(row.get("route_risk_mode") or "").strip()
        route_risk_control = _safe_json_loads(row.get("route_risk_control_json"))
        subscription_risk_mode = str(row.get("subscription_risk_mode") or "").strip()
        subscription_risk_control = _safe_json_loads(row.get("subscription_risk_control_json"))
        legacy_risk_control = _safe_json_loads(row.get("risk_control_json"))
        if not route_risk_mode:
            route_risk_mode = {"inherit": "inherit_rule", "override": "override", "disabled": "disabled"}.get(
                legacy_risk_mode,
                "inherit_rule",
            )
        if not route_risk_control and route_risk_mode == "override":
            route_risk_control = legacy_risk_control
        if not subscription_risk_mode:
            subscription_risk_mode = {
                "inherit": "inherit_subscription",
                "override": "inherit_subscription",
                "disabled": "disabled",
            }.get(legacy_risk_mode, "inherit_rule")
        return {
            "id": int(row["id"]),
            "is_implicit": bool(row.get("is_implicit")),
            "rule_id": int(row["rule_id"]),
            "user_id": int(row["user_id"]),
            "delivery_target_id": int(row["delivery_target_id"]),
            "name": str(row.get("name") or ""),
            "status": str(row.get("status") or "active"),
            "sort_order": int(row.get("sort_order") or 0),
            "risk_mode": legacy_risk_mode,
            "risk_control": legacy_risk_control,
            "route_risk_mode": route_risk_mode,
            "route_risk_control": route_risk_control,
            "subscription_risk_mode": subscription_risk_mode,
            "subscription_risk_control": subscription_risk_control,
            "settlement_mode": str(row.get("settlement_mode") or "inherit"),
            "settlement_policy": _safe_json_loads(row.get("settlement_policy_json")),
            "staking_mode": str(row.get("staking_mode") or "inherit"),
            "staking_policy": _safe_json_loads(row.get("staking_policy_json")),
            "play_filter_mode": str(row.get("play_filter_mode") or "inherit"),
            "play_filter": _safe_json_loads(row.get("play_filter_json")),
            "template_mode": str(row.get("template_mode") or "target_default"),
            "template_id": int(row["template_id"]) if row.get("template_id") is not None else None,
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            "target_key": str(row.get("target_key") or ""),
            "target_name": str(row.get("target_name") or ""),
            "target_status": str(row.get("target_status") or ""),
            "executor_type": str(row.get("executor_type") or "telegram_group"),
            "target_template_id": int(row["target_template_id"]) if row.get("target_template_id") is not None else None,
            "telegram_account_id": int(row["telegram_account_id"]) if row.get("telegram_account_id") is not None else None,
            "telegram_account_label": str(row.get("telegram_account_label") or ""),
            "telegram_account_status": str(row.get("telegram_account_status") or ""),
        }

    def _serialize_auto_trigger_route_daily_stat_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]) if row.get("id") is not None else None,
            "route_id": int(row["route_id"]),
            "rule_id": int(row["rule_id"]),
            "user_id": int(row["user_id"]),
            "stat_date": str(row.get("stat_date") or ""),
            "profit_amount": _round_money(row.get("profit_amount")),
            "loss_amount": _round_money(row.get("loss_amount")),
            "net_profit": _round_money(row.get("net_profit")),
            "settled_event_count": int(row.get("settled_event_count") or 0),
            "hit_count": int(row.get("hit_count") or 0),
            "miss_count": int(row.get("miss_count") or 0),
            "refund_count": int(row.get("refund_count") or 0),
            "status": str(row.get("status") or "active"),
            "stopped_reason": str(row.get("stopped_reason") or ""),
            "stopped_at": row.get("stopped_at"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_auto_trigger_route_progression_state_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]) if row.get("id") is not None else None,
            "route_id": int(row["route_id"]),
            "rule_id": int(row["rule_id"]),
            "subscription_id": int(row["subscription_id"]),
            "user_id": int(row["user_id"]),
            "current_step": int(row.get("current_step") or 1),
            "last_signal_id": int(row["last_signal_id"]) if row.get("last_signal_id") is not None else None,
            "last_issue_no": str(row.get("last_issue_no") or ""),
            "last_result_type": str(row.get("last_result_type") or ""),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_auto_trigger_rule_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "user_id": int(row["user_id"]),
            "name": str(row.get("name") or ""),
            "status": str(row.get("status") or "active"),
            "scope_mode": str(row.get("scope_mode") or "selected_subscriptions"),
            "subscription_ids": [
                int(item) for item in _safe_json_loads_list(row.get("subscription_ids_json"))
                if str(item).strip().isdigit()
            ],
            "condition_mode": str(row.get("condition_mode") or "any"),
            "conditions": _safe_json_loads_list(row.get("conditions_json")),
            "guard_groups": _safe_json_loads_list(row.get("guard_groups_json")),
            "action": _safe_json_loads(row.get("action_json")),
            "daily_risk_control": _safe_json_loads(row.get("daily_risk_control_json")),
            "cooldown_issues": int(row.get("cooldown_issues") or 0),
            "trigger_mode": str(row.get("trigger_mode") or "condition"),
            "schedule": _safe_json_loads(row.get("schedule_json")),
            "cycle_policy": _safe_json_loads(row.get("cycle_policy_json")) or {"mode": "legacy"},
            "last_triggered_issue_no": str(row.get("last_triggered_issue_no") or ""),
            "last_triggered_at": row.get("last_triggered_at"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            "routes": [],
        }

    def _serialize_auto_trigger_event_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "rule_id": int(row["rule_id"]),
            "user_id": int(row["user_id"]),
            "subscription_id": int(row["subscription_id"]) if row.get("subscription_id") is not None else None,
            "source_id": int(row["source_id"]) if row.get("source_id") is not None else None,
            "predictor_id": int(row["predictor_id"]) if row.get("predictor_id") is not None else None,
            "latest_issue_no": str(row.get("latest_issue_no") or ""),
            "status": str(row.get("status") or ""),
            "reason": str(row.get("reason") or ""),
            "matched_conditions": _safe_json_loads_list(row.get("matched_conditions_json")),
            "snapshot": _safe_json_loads(row.get("snapshot_json")),
            "created_at": row.get("created_at"),
            "rule_name": str(row.get("rule_name") or "") if "rule_name" in row else "",
            "source_name": str(row.get("source_name") or "") if "source_name" in row else "",
        }

    def _serialize_signal_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "source_id": int(row["source_id"]),
            "source_raw_item_id": int(row["source_raw_item_id"]) if row["source_raw_item_id"] is not None else None,
            "lottery_type": str(row["lottery_type"]),
            "issue_no": str(row["issue_no"]),
            "bet_type": str(row["bet_type"]),
            "bet_value": str(row["bet_value"]),
            "confidence": float(row["confidence"]) if row["confidence"] is not None else None,
            "normalized_payload": _safe_json_loads(row.get("normalized_payload")),
            "status": str(row["status"]),
            "published_at": row.get("published_at"),
            "created_at": row.get("created_at"),
            "dispatch_blocked_at": row.get("dispatch_blocked_at"),
            "dispatch_block_reason": row.get("dispatch_block_reason"),
            "dispatch_block_verdict_json": row.get("dispatch_block_verdict_json"),
        }

    def _serialize_raw_item_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "source_id": int(row["source_id"]),
            "external_item_id": str(row["external_item_id"]) if row["external_item_id"] is not None else None,
            "issue_no": str(row["issue_no"]) if row["issue_no"] is not None else "",
            "published_at": row.get("published_at"),
            "raw_payload": _safe_json_loads(row.get("raw_payload")),
            "parse_status": str(row["parse_status"]),
            "parse_error": row.get("parse_error"),
            "created_at": row.get("created_at"),
        }

    def _serialize_execution_job_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            'retry_eligible': bool(row.get('retry_eligible')),
            'retry_policy_version': int(row.get('retry_policy_version') or 0),
            'acceptance_status': str(row.get('acceptance_status') or ''),
            'delivery_evidence': _safe_json_loads(row.get('delivery_evidence_json')),
            "id": int(row["id"]),
            "user_id": int(row["user_id"]),
            "signal_id": int(row["signal_id"]),
            "source_id": int(row["source_id"]) if row.get("source_id") is not None else None,
            "subscription_id": int(row["subscription_id"]) if row.get("subscription_id") is not None else None,
            "progression_event_id": int(row["progression_event_id"]) if row.get("progression_event_id") is not None else None,
            "auto_trigger_route_id": int(row["auto_trigger_route_id"]) if row.get("auto_trigger_route_id") is not None else None,
            "delivery_target_id": int(row["delivery_target_id"]),
            "telegram_account_id": int(row["telegram_account_id"]) if row["telegram_account_id"] is not None else None,
            "executor_type": str(row["executor_type"]),
            "idempotency_key": str(row["idempotency_key"]),
            "send_with_job_id": int(row["send_with_job_id"]) if row.get("send_with_job_id") is not None else None,
            "planned_message_text": str(row.get("planned_message_text") or ""),
            "stake_plan": _safe_json_loads(row.get("stake_plan_json")),
            "progression_status": str(row.get("progression_status") or ""),
            "prediction_hit": bool(row["prediction_hit"]) if row.get("prediction_hit") is not None else None,
            "financial_result": str(row.get("financial_result") or ""),
            "net_delta": _round_money(row.get("net_delta")),
            "group_settlement": _safe_json_loads(row.get("progression_result_context_json")).get("group_settlement"),
            "execute_after": row.get("execute_after"),
            "expire_at": row.get("expire_at"),
            "status": str(row["status"]),
            "error_message": row.get("error_message"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            "lottery_type": str(row["lottery_type"]) if row.get("lottery_type") is not None else "",
            "issue_no": str(row["issue_no"]) if row.get("issue_no") is not None else "",
            "bet_type": str(row["bet_type"]) if row.get("bet_type") is not None else "",
            "bet_value": str(row["bet_value"]) if row.get("bet_value") is not None else "",
            "target_key": str(row["target_key"]) if row.get("target_key") is not None else "",
            "target_name": str(row["target_name"]) if row.get("target_name") is not None else "",
            "telegram_account_label": (
                str(row["telegram_account_label"]) if row.get("telegram_account_label") is not None else ""
            ),
            "attempt_count": int(row["attempt_count"]) if row.get("attempt_count") is not None else 0,
            "last_attempt_no": int(row["last_attempt_no"]) if row.get("last_attempt_no") is not None else None,
            "last_delivery_status": (
                str(row["last_delivery_status"]) if row.get("last_delivery_status") is not None else None
            ),
            "last_remote_message_id": (
                str(row["last_remote_message_id"]) if row.get("last_remote_message_id") is not None else None
            ),
            "last_error_message": row.get("last_error_message"),
            "last_executed_at": row.get("last_executed_at"),
            "last_executor_instance_id": row.get("last_executor_instance_id"),
        }

    def _serialize_executor_instance_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "executor_id": str(row["executor_id"]),
            "version": str(row.get("version") or ""),
            "capabilities": _safe_json_loads(row.get("capabilities")),
            "status": str(row.get("status") or "online"),
            "last_seen_at": row.get("last_seen_at"),
            "updated_at": row.get("updated_at"),
            "total_attempt_count": int(row["total_attempt_count"]) if row.get("total_attempt_count") is not None else 0,
            "delivered_attempt_count": (
                int(row["delivered_attempt_count"]) if row.get("delivered_attempt_count") is not None else 0
            ),
            "failed_attempt_count": (
                int(row["failed_attempt_count"]) if row.get("failed_attempt_count") is not None else 0
            ),
            "last_executed_at": row.get("last_executed_at"),
            "last_failure_at": row.get("last_failure_at"),
            "last_failure_status": str(row["last_failure_status"]) if row.get("last_failure_status") is not None else None,
            "last_failure_error_message": row.get("last_failure_error_message"),
        }

    def _serialize_execution_failure_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "job_id": int(row["job_id"]),
            "user_id": int(row["user_id"]),
            "signal_id": int(row["signal_id"]),
            "delivery_target_id": int(row["delivery_target_id"]),
            "telegram_account_id": int(row["telegram_account_id"]) if row["telegram_account_id"] is not None else None,
            "job_status": str(row["job_status"]),
            "retry_policy_version": int(row.get('retry_policy_version') or 0),
            "retry_eligible": bool(row.get('retry_eligible')),
            "progression_status": str(row.get("progression_status") or ""),
            "expire_at": row.get("expire_at"),
            "planned_message_text": str(row.get("planned_message_text") or ""),
            "lottery_type": str(row.get("lottery_type") or ""),
            "issue_no": str(row.get("issue_no") or ""),
            "bet_type": str(row.get("bet_type") or ""),
            "bet_value": str(row.get("bet_value") or ""),
            "target_key": str(row.get("target_key") or ""),
            "target_name": str(row.get("target_name") or ""),
            "telegram_account_label": str(row.get("telegram_account_label") or ""),
            "executor_instance_id": str(row.get("executor_instance_id") or ""),
            "attempt_no": int(row["attempt_no"]) if row.get("attempt_no") is not None else 0,
            "delivery_status": str(row.get("delivery_status") or ""),
            "remote_message_id": str(row["remote_message_id"]) if row.get("remote_message_id") is not None else None,
            "error_message": row.get("error_message"),
            "executed_at": row.get("executed_at"),
            "attempt_count": int(row["attempt_count"]) if row.get("attempt_count") is not None else 0,
            "raw_result": _safe_json_loads(row.get("raw_result")),
        }

    def _serialize_execution_attempt_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "job_id": int(row["job_id"]),
            "executor_instance_id": str(row["executor_instance_id"]),
            "attempt_no": int(row["attempt_no"]),
            "delivery_status": str(row["delivery_status"]),
            "remote_message_id": str(row["remote_message_id"]) if row.get("remote_message_id") is not None else None,
            "raw_result": _safe_json_loads(row.get("raw_result")),
            "error_message": row.get("error_message"),
            "executed_at": row.get("executed_at"),
            "created_at": row.get("created_at"),
        }

    def _serialize_platform_alert_record_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "alert_key": str(row["alert_key"]),
            "alert_type": str(row["alert_type"]),
            "severity": str(row["severity"]),
            "title": str(row["title"]),
            "message": str(row["message"]),
            "metadata": _safe_json_loads(row.get("metadata_json")),
            "status": str(row["status"]),
            "first_seen_at": row.get("first_seen_at"),
            "last_seen_at": row.get("last_seen_at"),
            "resolved_at": row.get("resolved_at"),
            "last_sent_at": row.get("last_sent_at"),
            "send_count": int(row["send_count"]) if row.get("send_count") is not None else 0,
            "occurrence_count": int(row["occurrence_count"]) if row.get("occurrence_count") is not None else 0,
            "last_error": row.get("last_error"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_subscription_daily_stat_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]) if row.get("id") is not None else None,
            "stat_date": str(row.get("stat_date") or ""),
            "user_id": int(row["user_id"]),
            "subscription_id": int(row["subscription_id"]),
            "source_id": int(row["source_id"]),
            "source_name": str(row.get("source_name") or ""),
            "status": str(row.get("status") or ""),
            "is_deleted": bool(row.get("is_deleted")),
            "profit_amount": _round_money(row.get("profit_amount")),
            "loss_amount": _round_money(row.get("loss_amount")),
            "net_profit": _round_money(row.get("net_profit")),
            "settled_event_count": int(row.get("settled_event_count") or 0),
            "hit_count": int(row.get("hit_count") or 0),
            "miss_count": int(row.get("miss_count") or 0),
            "refund_count": int(row.get("refund_count") or 0),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_telegram_daily_report_record_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "report_key": str(row.get("report_key") or ""),
            "stat_date": str(row.get("stat_date") or ""),
            "target_chat_id": str(row.get("target_chat_id") or ""),
            "report_type": str(row.get("report_type") or ""),
            "status": str(row.get("status") or ""),
            "send_count": int(row.get("send_count") or 0),
            "last_sent_at": row.get("last_sent_at"),
            "last_error": row.get("last_error"),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }

    def _serialize_platform_runtime_setting_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "setting_key": str(row.get("setting_key") or ""),
            "value": _safe_json_loads(row.get("value_json")),
            "updated_at": row.get("updated_at"),
        }

    # ====== Seed helpers (tests / scripts) ======

    def create_user(self, username: str, *, email: str = "", password_hash: str = "") -> int:
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO users(username, email, password_hash) VALUES (?, ?, ?)",
                (username, email, password_hash),
            )
            return int(cur.lastrowid)

    def create_user_record(
        self,
        *,
        username: str,
        email: str = "",
        password_hash: str = "",
        role: str = "user",
        status: str = "active",
        session_version: int = 1,
        last_login_at: str | None = None,
        password_changed_at: str | None = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO users(
                    username, email, password_hash, role, status, session_version, last_login_at, password_changed_at, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    username,
                    email or None,
                    password_hash,
                    role,
                    status,
                    max(1, int(session_version or 1)),
                    last_login_at,
                    password_changed_at,
                    now,
                    now,
                ),
            )
            user_id = int(cur.lastrowid)
        return self.get_user(user_id) or {}

    def get_user(self, user_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM users WHERE id = ?", (int(user_id),))
        return self._serialize_user_row(row) if row else None

    def get_user_by_username(self, username: str) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM users WHERE username = ? LIMIT 1", (str(username),))
        return self._serialize_user_row_with_secret(row) if row else None

    def update_user_password(
        self,
        user_id: int,
        password_hash: str,
        *,
        email: str | None = None,
        bump_session_version: bool = True,
    ) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            current = conn.execute("SELECT session_version FROM users WHERE id = ? LIMIT 1", (int(user_id),)).fetchone()
            if current is None:
                return None
            next_session_version = int(current["session_version"] or 1)
            if bump_session_version:
                next_session_version += 1
            if email is None:
                conn.execute(
                    """
                    UPDATE users
                    SET password_hash = ?, session_version = ?, password_changed_at = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (password_hash, next_session_version, now, now, int(user_id)),
                )
            else:
                conn.execute(
                    """
                    UPDATE users
                    SET password_hash = ?, email = ?, session_version = ?, password_changed_at = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (password_hash, email or None, next_session_version, now, now, int(user_id)),
                )
        return self.get_user(user_id)

    def touch_user_login(self, user_id: int) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                "UPDATE users SET last_login_at = ?, updated_at = ? WHERE id = ?",
                (now, now, int(user_id)),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_user(user_id)

    def list_users(self) -> list[Dict[str, Any]]:
        rows = self._fetch_all("SELECT * FROM users ORDER BY id ASC")
        return [self._serialize_user_row(row) for row in rows]

    def get_user_telegram_binding(self, user_id: int) -> Dict[str, Any]:
        row = self._fetch_one("SELECT * FROM users WHERE id = ? LIMIT 1", (int(user_id),))
        if not row:
            raise ValueError("user_id 对应的用户不存在")
        return self._serialize_user_telegram_binding(row)

    def get_user_by_telegram_user_id(self, telegram_user_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM users WHERE telegram_user_id = ? LIMIT 1", (int(telegram_user_id),))
        return self._serialize_user_row(row) if row else None

    def get_user_by_telegram_bind_token(self, bind_token: str) -> Optional[Dict[str, Any]]:
        normalized_token = str(bind_token or "").strip()
        if not normalized_token:
            return None
        row = self._fetch_one("SELECT * FROM users WHERE telegram_bind_token = ? LIMIT 1", (normalized_token,))
        return self._serialize_user_row(row) if row else None

    def set_user_telegram_bind_token(self, *, user_id: int, bind_token: str, expire_at: str) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE users
                SET telegram_bind_token = ?, telegram_bind_token_expire_at = ?, updated_at = ?
                WHERE id = ?
                """,
                (str(bind_token or "").strip(), expire_at, now, int(user_id)),
            )
            if cursor.rowcount <= 0:
                raise ValueError("user_id 对应的用户不存在")
        return self.get_user_telegram_binding(int(user_id))

    def clear_user_telegram_bind_token(self, *, user_id: int) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE users
                SET telegram_bind_token = NULL, telegram_bind_token_expire_at = NULL, updated_at = ?
                WHERE id = ?
                """,
                (now, int(user_id)),
            )
            if cursor.rowcount <= 0:
                raise ValueError("user_id 对应的用户不存在")
        return self.get_user_telegram_binding(int(user_id))

    def update_user_telegram_binding(
        self,
        *,
        user_id: int,
        telegram_user_id: int,
        telegram_chat_id: str,
        telegram_username: str = "",
        telegram_bound_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        normalized_bound_at = telegram_bound_at or _utc_now_iso()
        now = _utc_now_iso()
        with self._connect() as conn:
            current = conn.execute("SELECT id FROM users WHERE id = ? LIMIT 1", (int(user_id),)).fetchone()
            if not current:
                raise ValueError("user_id 对应的用户不存在")
            conflict = conn.execute(
                "SELECT id FROM users WHERE telegram_user_id = ? AND id <> ? LIMIT 1",
                (int(telegram_user_id), int(user_id)),
            ).fetchone()
            if conflict:
                raise ValueError("该 Telegram 账号已绑定其他平台用户")
            conn.execute(
                """
                UPDATE users
                SET telegram_user_id = ?,
                    telegram_chat_id = ?,
                    telegram_username = ?,
                    telegram_bound_at = ?,
                    telegram_bind_token = NULL,
                    telegram_bind_token_expire_at = NULL,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    int(telegram_user_id),
                    str(telegram_chat_id or "").strip(),
                    str(telegram_username or "").strip(),
                    normalized_bound_at,
                    now,
                    int(user_id),
                ),
            )
        return self.get_user_telegram_binding(int(user_id))

    def clear_user_telegram_binding(self, *, user_id: int) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE users
                SET telegram_user_id = NULL,
                    telegram_chat_id = NULL,
                    telegram_username = NULL,
                    telegram_bound_at = NULL,
                    telegram_bind_token = NULL,
                    telegram_bind_token_expire_at = NULL,
                    updated_at = ?
                WHERE id = ?
                """,
                (now, int(user_id)),
            )
            if cursor.rowcount <= 0:
                raise ValueError("user_id 对应的用户不存在")
        return self.get_user_telegram_binding(int(user_id))

    def create_source(self, source_type: str, name: str, *, owner_user_id: Optional[int] = None) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO signal_sources(owner_user_id, source_type, name) VALUES (?, ?, ?)",
                (owner_user_id, source_type, name),
            )
            return int(cur.lastrowid)

    def create_telegram_account_record(
        self,
        *,
        user_id: int,
        label: str,
        session_path: str,
        phone: str = "",
        status: str = "active",
        meta: Optional[dict] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO telegram_accounts(
                    user_id, label, phone, session_path, status, meta_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (int(user_id), label, phone or None, session_path, status, _safe_json_dumps(meta or {}), now, now),
            )
            account_id = int(cur.lastrowid)
        return self.get_telegram_account(account_id) or {}

    def get_telegram_account(self, telegram_account_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM telegram_accounts WHERE id = ?", (int(telegram_account_id),))
        return self._serialize_telegram_account_row(row) if row else None

    def telegram_account_belongs_to_user(self, telegram_account_id: int, user_id: int) -> bool:
        row = self._fetch_one(
            "SELECT id FROM telegram_accounts WHERE id = ? AND user_id = ? LIMIT 1",
            (int(telegram_account_id), int(user_id)),
        )
        return row is not None

    def list_telegram_accounts(self, user_id: int) -> list[Dict[str, Any]]:
        rows = self._fetch_all(
            "SELECT * FROM telegram_accounts WHERE user_id = ? AND deleted_at IS NULL ORDER BY id ASC",
            (int(user_id),),
        )
        return [self._serialize_telegram_account_row(row) for row in rows]

    def update_telegram_account_status(self, *, telegram_account_id: int, user_id: int, status: str) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE telegram_accounts
                SET status = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (status, now, int(telegram_account_id), int(user_id)),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_telegram_account(telegram_account_id)

    def update_telegram_account_record(
        self,
        *,
        telegram_account_id: int,
        user_id: int,
        label: str,
        session_path: str,
        phone: str = "",
        meta: Optional[dict] = None,
    ) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE telegram_accounts
                SET label = ?, phone = ?, session_path = ?, meta_json = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (
                    label,
                    phone or None,
                    session_path,
                    _safe_json_dumps(meta or {}),
                    now,
                    int(telegram_account_id),
                    int(user_id),
                ),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_telegram_account(telegram_account_id)

    def count_delivery_targets_by_telegram_account(self, telegram_account_id: int, *, user_id: Optional[int] = None) -> int:
        if user_id is None:
            row = self._fetch_one(
                "SELECT COUNT(1) AS total FROM delivery_targets WHERE telegram_account_id = ?",
                (int(telegram_account_id),),
            )
        else:
            row = self._fetch_one(
                """
                SELECT COUNT(1) AS total
                FROM delivery_targets
                WHERE telegram_account_id = ? AND user_id = ?
                """,
                (int(telegram_account_id), int(user_id)),
            )
        return int((row or {}).get("total") or 0)

    def count_execution_jobs_by_telegram_account(self, telegram_account_id: int, *, user_id: Optional[int] = None) -> int:
        if user_id is None:
            row = self._fetch_one(
                "SELECT COUNT(1) AS total FROM execution_jobs WHERE telegram_account_id = ?",
                (int(telegram_account_id),),
            )
        else:
            row = self._fetch_one(
                """
                SELECT COUNT(1) AS total
                FROM execution_jobs
                WHERE telegram_account_id = ? AND user_id = ?
                """,
                (int(telegram_account_id), int(user_id)),
            )
        return int((row or {}).get("total") or 0)

    def count_pending_execution_jobs_by_telegram_account(self, telegram_account_id: int, *, user_id: Optional[int] = None) -> int:
        self.expire_due_jobs()
        if user_id is None:
            row = self._fetch_one(
                """
                SELECT COUNT(1) AS total
                FROM execution_jobs
                WHERE telegram_account_id = ? AND status = 'pending'
                """,
                (int(telegram_account_id),),
            )
        else:
            row = self._fetch_one(
                """
                SELECT COUNT(1) AS total
                FROM execution_jobs
                WHERE telegram_account_id = ? AND user_id = ? AND status = 'pending'
                """,
                (int(telegram_account_id), int(user_id)),
            )
        return int((row or {}).get("total") or 0)

    def get_telegram_account_dependency_summary(self, *, telegram_account_id: int, user_id: int) -> Dict[str, int]:
        self.expire_due_jobs()
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT
                    (SELECT COUNT(1) FROM delivery_targets
                     WHERE telegram_account_id = ? AND user_id = ?) AS target_count,
                    (SELECT COUNT(1) FROM delivery_targets
                     WHERE telegram_account_id = ? AND user_id = ? AND status = 'active') AS active_target_count,
                    (SELECT COUNT(1) FROM execution_jobs
                     WHERE telegram_account_id = ? AND user_id = ?) AS execution_job_count,
                    (SELECT COUNT(1) FROM execution_jobs
                     WHERE telegram_account_id = ? AND user_id = ? AND status = 'pending') AS pending_job_count
                """,
                (
                    int(telegram_account_id), int(user_id),
                    int(telegram_account_id), int(user_id),
                    int(telegram_account_id), int(user_id),
                    int(telegram_account_id), int(user_id),
                ),
            ).fetchone()
        return {
            "target_count": int(row["target_count"] or 0),
            "active_target_count": int(row["active_target_count"] or 0),
            "execution_job_count": int(row["execution_job_count"] or 0),
            "pending_job_count": int(row["pending_job_count"] or 0),
        }

    def redact_telegram_account_record(self, *, telegram_account_id: int, user_id: int) -> Dict[str, Any]:
        """保留历史墓碑，同时清除账号凭据。"""
        now = _utc_now_iso()
        redacted_label = "已删除账号 #%s" % int(telegram_account_id)
        redacted_meta = _safe_json_dumps({"auth_state": "deleted", "deleted_at": now})
        with self._connect() as conn:
            account_cursor = conn.execute(
                """
                UPDATE telegram_accounts
                SET label = ?, phone = NULL, session_path = '', status = 'archived',
                    meta_json = ?, deleted_at = ?, updated_at = ?
                WHERE id = ? AND user_id = ? AND deleted_at IS NULL
                """,
                (
                    redacted_label,
                    redacted_meta,
                    now,
                    now,
                    int(telegram_account_id),
                    int(user_id),
                ),
            )
            if account_cursor.rowcount <= 0:
                return {"item": None, "detached_target_count": 0}
            target_cursor = conn.execute(
                """
                UPDATE delivery_targets
                SET telegram_account_id = NULL, updated_at = ?
                WHERE telegram_account_id = ? AND user_id = ?
                """,
                (now, int(telegram_account_id), int(user_id)),
            )
            row = conn.execute(
                "SELECT * FROM telegram_accounts WHERE id = ?",
                (int(telegram_account_id),),
            ).fetchone()
            item = self._serialize_telegram_account_row(dict(row))
        return {"item": item, "detached_target_count": int(target_cursor.rowcount or 0)}

    def delete_telegram_account_record(self, *, telegram_account_id: int, user_id: int) -> bool:
        with self._connect() as conn:
            cursor = conn.execute(
                "DELETE FROM telegram_accounts WHERE id = ? AND user_id = ?",
                (int(telegram_account_id), int(user_id)),
            )
            return cursor.rowcount > 0

    def create_raw_item_record(
        self,
        *,
        source_id: int,
        external_item_id: Optional[str] = None,
        issue_no: str = "",
        published_at: Optional[str] = None,
        raw_payload: Optional[dict] = None,
        parse_status: str = "pending",
        parse_error: Optional[str] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO source_raw_items(
                    source_id, external_item_id, issue_no, published_at, raw_payload, parse_status, parse_error, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(source_id),
                    external_item_id,
                    issue_no or None,
                    published_at or now,
                    _safe_json_dumps(raw_payload or {}),
                    parse_status,
                    parse_error,
                    now,
                ),
            )
            raw_item_id = int(cur.lastrowid)
        return self.get_raw_item(raw_item_id) or {}

    def get_raw_item(self, raw_item_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM source_raw_items WHERE id = ?", (int(raw_item_id),))
        return self._serialize_raw_item_row(row) if row else None

    def raw_item_belongs_to_user(self, raw_item_id: int, user_id: int) -> bool:
        row = self._fetch_one(
            """
            SELECT r.id
            FROM source_raw_items r
            JOIN signal_sources s ON s.id = r.source_id
            WHERE r.id = ? AND s.owner_user_id = ?
            LIMIT 1
            """,
            (int(raw_item_id), int(user_id)),
        )
        return row is not None

    def find_raw_item_by_identity(
        self,
        *,
        source_id: int,
        external_item_id: Optional[str] = None,
        issue_no: str = "",
        published_at: str = "",
    ) -> Optional[Dict[str, Any]]:
        """按来源内的业务身份定位已存在的 raw_item，避免全表扫描。"""
        normalized_external_item_id = str(external_item_id or "").strip()
        if normalized_external_item_id:
            row = self._fetch_one(
                """
                SELECT * FROM source_raw_items
                WHERE source_id = ? AND TRIM(COALESCE(external_item_id, '')) = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(source_id), normalized_external_item_id),
            )
            if row:
                return self._serialize_raw_item_row(row)

        normalized_issue_no = str(issue_no or "").strip()
        normalized_published_at = str(published_at or "").strip()
        if normalized_issue_no and normalized_published_at:
            row = self._fetch_one(
                """
                SELECT * FROM source_raw_items
                WHERE source_id = ?
                  AND TRIM(COALESCE(issue_no, '')) = ?
                  AND TRIM(COALESCE(published_at, '')) = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(source_id), normalized_issue_no, normalized_published_at),
            )
            if row:
                return self._serialize_raw_item_row(row)

        return None

    def list_raw_items(
        self,
        source_id: Optional[int] = None,
        owner_user_id: Optional[int] = None,
        limit: Optional[int] = None,
        before_id: Optional[int] = None,
    ) -> list[Dict[str, Any]]:
        limit_clause = ""
        limit_params: list[Any] = []
        if limit is not None:
            limit_clause = " LIMIT ?"
            limit_params.append(max(1, min(int(limit or 1), 500)))
        cursor_clause = ""
        cursor_params: list[Any] = []
        if before_id is not None:
            cursor_clause = " AND r.id < ?"
            cursor_params.append(int(before_id))
        if source_id is not None and owner_user_id is not None:
            rows = self._fetch_all(
                """
                SELECT r.*
                FROM source_raw_items r
                JOIN signal_sources s ON s.id = r.source_id
                WHERE r.source_id = ? AND s.owner_user_id = ?
                """ + cursor_clause + """
                ORDER BY r.id DESC
                """ + limit_clause,
                tuple([int(source_id), int(owner_user_id)] + cursor_params + limit_params),
            )
        elif source_id is not None:
            rows = self._fetch_all(
                "SELECT * FROM source_raw_items r WHERE r.source_id = ?" + cursor_clause + " ORDER BY r.id DESC" + limit_clause,
                tuple([int(source_id)] + cursor_params + limit_params),
            )
        elif owner_user_id is not None:
            rows = self._fetch_all(
                """
                SELECT *
                FROM source_raw_items r
                WHERE EXISTS (
                    SELECT 1
                    FROM signal_sources s
                    WHERE s.id = r.source_id
                      AND s.owner_user_id = ?
                )
                """ + cursor_clause + """
                ORDER BY r.id DESC
                """ + limit_clause,
                tuple([int(owner_user_id)] + cursor_params + limit_params),
            )
        else:
            rows = self._fetch_all(
                "SELECT * FROM source_raw_items r WHERE 1 = 1" + cursor_clause + " ORDER BY r.id DESC" + limit_clause,
                tuple(cursor_params + limit_params),
            )
        return [self._serialize_raw_item_row(row) for row in rows]

    def update_raw_item_parse_result(
        self,
        raw_item_id: int,
        *,
        parse_status: str,
        parse_error: Optional[str] = None,
    ) -> Dict[str, Any]:
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE source_raw_items
                SET parse_status = ?, parse_error = ?
                WHERE id = ?
                """,
                (parse_status, parse_error, int(raw_item_id)),
            )
        return self.get_raw_item(raw_item_id) or {}

    def create_source_record(
        self,
        *,
        owner_user_id: Optional[int],
        source_type: str,
        name: str,
        status: str = "active",
        visibility: str = "private",
        config: Optional[dict] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO signal_sources(
                    owner_user_id, source_type, name, status, visibility, config_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    owner_user_id,
                    source_type,
                    name,
                    status,
                    visibility,
                    _safe_json_dumps(config or {}),
                    now,
                    now,
                ),
            )
            source_id = int(cur.lastrowid)
        return self.get_source(source_id) or {}

    def get_source(self, source_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM signal_sources WHERE id = ?", (int(source_id),))
        return self._serialize_source_row(row) if row else None

    def source_belongs_to_user(self, source_id: int, user_id: int) -> bool:
        row = self._fetch_one(
            "SELECT id FROM signal_sources WHERE id = ? AND owner_user_id = ? LIMIT 1",
            (int(source_id), int(user_id)),
        )
        return row is not None

    def list_sources(self, owner_user_id: Optional[int] = None) -> list[Dict[str, Any]]:
        if owner_user_id is None:
            rows = self._fetch_all("SELECT * FROM signal_sources ORDER BY id ASC")
        else:
            rows = self._fetch_all(
                "SELECT * FROM signal_sources WHERE owner_user_id = ? ORDER BY id ASC",
                (int(owner_user_id),),
            )
        return [self._serialize_source_row(row) for row in rows]

    def list_source_summaries(self, owner_user_id: Optional[int] = None) -> list[Dict[str, Any]]:
        conditions = []
        params: list[Any] = []
        if owner_user_id is not None:
            conditions.append("ss.owner_user_id = ?")
            params.append(int(owner_user_id))
        where_clause = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        rows = self._fetch_all(
            """
            SELECT
                ss.*,
                COALESCE(raw_stats.raw_item_count, 0) AS raw_item_count,
                COALESCE(raw_stats.pending_raw_count, 0) AS pending_raw_count,
                COALESCE(raw_stats.failed_raw_count, 0) AS failed_raw_count,
                latest_raw.id AS latest_raw_id,
                latest_raw.issue_no AS latest_raw_issue_no,
                latest_raw.published_at AS latest_raw_published_at,
                latest_raw.parse_status AS latest_raw_parse_status,
                latest_raw.parse_error AS latest_raw_parse_error,
                latest_raw.created_at AS latest_raw_created_at,
                COALESCE(signal_stats.signal_count, 0) AS signal_count,
                COALESCE(signal_stats.ready_signal_count, 0) AS ready_signal_count,
                latest_signal.id AS latest_signal_id,
                latest_signal.issue_no AS latest_signal_issue_no,
                latest_signal.bet_type AS latest_signal_bet_type,
                latest_signal.bet_value AS latest_signal_bet_value,
                latest_signal.status AS latest_signal_status,
                latest_signal.published_at AS latest_signal_published_at,
                latest_signal.created_at AS latest_signal_created_at
            FROM signal_sources ss
            LEFT JOIN (
                SELECT
                    source_id,
                    COUNT(1) AS raw_item_count,
                    SUM(CASE WHEN parse_status = 'pending' THEN 1 ELSE 0 END) AS pending_raw_count,
                    SUM(CASE WHEN parse_status = 'failed' THEN 1 ELSE 0 END) AS failed_raw_count
                FROM source_raw_items
                GROUP BY source_id
            ) raw_stats ON raw_stats.source_id = ss.id
            LEFT JOIN source_raw_items latest_raw ON latest_raw.id = (
                SELECT r.id
                FROM source_raw_items r
                WHERE r.source_id = ss.id
                ORDER BY r.id DESC
                LIMIT 1
            )
            LEFT JOIN (
                SELECT
                    source_id,
                    COUNT(1) AS signal_count,
                    SUM(CASE WHEN status = 'ready' THEN 1 ELSE 0 END) AS ready_signal_count
                FROM normalized_signals
                GROUP BY source_id
            ) signal_stats ON signal_stats.source_id = ss.id
            LEFT JOIN normalized_signals latest_signal ON latest_signal.id = (
                SELECT n.id
                FROM normalized_signals n
                WHERE n.source_id = ss.id
                ORDER BY n.id DESC
                LIMIT 1
            )
            %s
            ORDER BY ss.id ASC
            """ % where_clause,
            tuple(params),
        )
        items: list[Dict[str, Any]] = []
        for row in rows:
            item = self._serialize_source_row(row)
            item["pipeline_summary"] = {
                "raw_item_count": int(row.get("raw_item_count") or 0),
                "pending_raw_count": int(row.get("pending_raw_count") or 0),
                "failed_raw_count": int(row.get("failed_raw_count") or 0),
                "signal_count": int(row.get("signal_count") or 0),
                "ready_signal_count": int(row.get("ready_signal_count") or 0),
            }
            item["latest_raw_item"] = (
                {
                    "id": int(row["latest_raw_id"]),
                    "source_id": int(row["id"]),
                    "issue_no": str(row.get("latest_raw_issue_no") or ""),
                    "published_at": row.get("latest_raw_published_at"),
                    "parse_status": str(row.get("latest_raw_parse_status") or "pending"),
                    "parse_error": row.get("latest_raw_parse_error"),
                    "created_at": row.get("latest_raw_created_at"),
                }
                if row.get("latest_raw_id") is not None
                else None
            )
            item["latest_signal"] = (
                {
                    "id": int(row["latest_signal_id"]),
                    "source_id": int(row["id"]),
                    "issue_no": str(row.get("latest_signal_issue_no") or ""),
                    "bet_type": str(row.get("latest_signal_bet_type") or ""),
                    "bet_value": str(row.get("latest_signal_bet_value") or ""),
                    "status": str(row.get("latest_signal_status") or "ready"),
                    "published_at": row.get("latest_signal_published_at"),
                    "created_at": row.get("latest_signal_created_at"),
                }
                if row.get("latest_signal_id") is not None
                else None
            )
            items.append(item)
        return items

    def update_source_record(
        self,
        *,
        source_id: int,
        owner_user_id: int,
        name: str,
        visibility: str,
        status: str,
        config: Optional[dict] = None,
    ) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE signal_sources
                SET name = ?, visibility = ?, status = ?, config_json = ?, updated_at = ?
                WHERE id = ? AND owner_user_id = ?
                """,
                (
                    name,
                    visibility,
                    status,
                    _safe_json_dumps(config or {}),
                    now,
                    int(source_id),
                    int(owner_user_id),
                ),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_source(source_id)

    def update_source_status(self, *, source_id: int, owner_user_id: int, status: str) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE signal_sources
                SET status = ?, updated_at = ?
                WHERE id = ? AND owner_user_id = ?
                """,
                (
                    status,
                    now,
                    int(source_id),
                    int(owner_user_id),
                ),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_source(source_id)

    def count_raw_items_by_source(self, source_id: int) -> int:
        row = self._fetch_one(
            "SELECT COUNT(1) AS total FROM source_raw_items WHERE source_id = ?",
            (int(source_id),),
        )
        return int((row or {}).get("total") or 0)

    def count_signals_by_source(self, source_id: int) -> int:
        row = self._fetch_one(
            "SELECT COUNT(1) AS total FROM normalized_signals WHERE source_id = ?",
            (int(source_id),),
        )
        return int((row or {}).get("total") or 0)

    def count_subscriptions_by_source(self, source_id: int, *, user_id: Optional[int] = None) -> int:
        if user_id is None:
            row = self._fetch_one(
                "SELECT COUNT(1) AS total FROM user_subscriptions WHERE source_id = ?",
                (int(source_id),),
            )
        else:
            row = self._fetch_one(
                """
                SELECT COUNT(1) AS total
                FROM user_subscriptions
                WHERE source_id = ? AND user_id = ?
                """,
                (int(source_id), int(user_id)),
            )
        return int((row or {}).get("total") or 0)

    def delete_source_record(self, *, source_id: int, owner_user_id: int) -> bool:
        with self._connect() as conn:
            cursor = conn.execute(
                "DELETE FROM signal_sources WHERE id = ? AND owner_user_id = ?",
                (int(source_id), int(owner_user_id)),
            )
            return cursor.rowcount > 0

    def create_signal(
        self,
        *,
        source_id: int,
        lottery_type: str,
        issue_no: str,
        bet_type: str,
        bet_value: str,
        source_raw_item_id: Optional[int] = None,
        confidence: Optional[float] = None,
        normalized_payload: Optional[dict] = None,
        published_at: Optional[str] = None,
        status: str = "ready",
    ) -> int:
        if bet_type in GROUP_PLAY_TYPES:
            if lottery_type != "pc28":
                raise ValueError("双组、杀组仅支持 PC28")
            group = normalize_group_selection(bet_type, bet_value, normalized_payload)
            bet_value = group["bet_value"]
            normalized_payload = {**(normalized_payload or {}), **group}
        with self._connect() as conn:
            if bet_type in GROUP_PLAY_TYPES:
                if not conn.in_transaction:
                    conn.execute("BEGIN IMMEDIATE")
                previous = conn.execute(
                    "SELECT id, bet_value FROM normalized_signals WHERE source_id = ? AND lottery_type = ? AND issue_no = ? AND bet_type = ? ORDER BY id LIMIT 1",
                    (int(source_id), lottery_type, issue_no, bet_type),
                ).fetchone()
                if previous:
                    if previous["bet_value"] != bet_value:
                        raise ValueError("同源同一期的组玩法方向已冻结，不能用冲突信号覆盖或追加下注")
                    return int(previous["id"])
            signal_published_at=published_at or _utc_now_iso()
            cur = conn.execute(
                """
                INSERT INTO normalized_signals(
                    source_id, source_raw_item_id, lottery_type, issue_no, bet_type, bet_value,
                    confidence, normalized_payload, status, published_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(source_id),
                    int(source_raw_item_id) if source_raw_item_id is not None else None,
                    lottery_type,
                    issue_no,
                    bet_type,
                    bet_value,
                    confidence,
                    _safe_json_dumps(normalized_payload or {}),
                    status,
                    signal_published_at,
                ),
            )
            from pc28touzhu.services.execution_observation import record_source
            record_source(conn,source_id=int(source_id),signal_id=int(cur.lastrowid),issue_no=issue_no,
                metric=bet_type,bet_value=bet_value,published_at=signal_published_at,observed_at=_utc_now_iso())
            return int(cur.lastrowid)

    def create_signal_record(
        self,
        *,
        source_id: int,
        lottery_type: str,
        issue_no: str,
        bet_type: str,
        bet_value: str,
        source_raw_item_id: Optional[int] = None,
        confidence: Optional[float] = None,
        normalized_payload: Optional[dict] = None,
        published_at: Optional[str] = None,
        status: str = "ready",
    ) -> Dict[str, Any]:
        signal_id = self.create_signal(
            source_id=source_id,
            lottery_type=lottery_type,
            issue_no=issue_no,
            bet_type=bet_type,
            bet_value=bet_value,
            source_raw_item_id=source_raw_item_id,
            confidence=confidence,
            normalized_payload=normalized_payload,
            published_at=published_at,
            status=status,
        )
        return self.get_signal(signal_id) or {}

    def get_signal(self, signal_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM normalized_signals WHERE id = ?", (int(signal_id),))
        return self._serialize_signal_row(row) if row else None

    def signal_belongs_to_user(self, signal_id: int, user_id: int) -> bool:
        row = self._fetch_one(
            """
            SELECT n.id
            FROM normalized_signals n
            JOIN signal_sources s ON s.id = n.source_id
            WHERE n.id = ? AND s.owner_user_id = ?
            LIMIT 1
            """,
            (int(signal_id), int(user_id)),
        )
        return row is not None

    def list_signals_by_raw_item(self, raw_item_id: int) -> list[Dict[str, Any]]:
        """按 raw_item 直接取已标准化的信号，避免拉取来源全量信号后再过滤。"""
        rows = self._fetch_all(
            "SELECT * FROM normalized_signals WHERE source_raw_item_id = ? ORDER BY id ASC",
            (int(raw_item_id),),
        )
        return [self._serialize_signal_row(row) for row in rows]

    def list_signals(
        self,
        source_id: Optional[int] = None,
        owner_user_id: Optional[int] = None,
        limit: Optional[int] = None,
        before_id: Optional[int] = None,
    ) -> list[Dict[str, Any]]:
        limit_clause = ""
        limit_params: list[Any] = []
        if limit is not None:
            limit_clause = " LIMIT ?"
            limit_params.append(max(1, min(int(limit or 1), 500)))
        cursor_clause = ""
        cursor_params: list[Any] = []
        if before_id is not None:
            cursor_clause = " AND n.id < ?"
            cursor_params.append(int(before_id))
        if source_id is not None and owner_user_id is not None:
            rows = self._fetch_all(
                """
                SELECT n.*
                FROM normalized_signals n
                JOIN signal_sources s ON s.id = n.source_id
                WHERE n.source_id = ? AND s.owner_user_id = ?
                """ + cursor_clause + """
                ORDER BY n.id DESC
                """ + limit_clause,
                tuple([int(source_id), int(owner_user_id)] + cursor_params + limit_params),
            )
        elif source_id is not None:
            rows = self._fetch_all(
                "SELECT * FROM normalized_signals n WHERE n.source_id = ?" + cursor_clause + " ORDER BY n.id DESC" + limit_clause,
                tuple([int(source_id)] + cursor_params + limit_params),
            )
        elif owner_user_id is not None:
            rows = self._fetch_all(
                """
                SELECT *
                FROM normalized_signals n
                WHERE EXISTS (
                    SELECT 1
                    FROM signal_sources s
                    WHERE s.id = n.source_id
                      AND s.owner_user_id = ?
                )
                """ + cursor_clause + """
                ORDER BY n.id DESC
                """ + limit_clause,
                tuple([int(owner_user_id)] + cursor_params + limit_params),
            )
        else:
            rows = self._fetch_all(
                "SELECT * FROM normalized_signals n WHERE 1 = 1" + cursor_clause + " ORDER BY n.id DESC" + limit_clause,
                tuple(cursor_params + limit_params),
            )
        return [self._serialize_signal_row(row) for row in rows]

    def list_source_prediction_streak_signals(self, *, source_id: int, latest_issue_no: str, periods: int) -> list[dict]:
        """读取已结算连续段内的原始预测方向，包含重复项以检测同期冲突。"""
        latest = int(latest_issue_no)
        return self._fetch_all(
            """
            SELECT issue_no, bet_type, bet_value
            FROM normalized_signals
            WHERE source_id = ? AND lottery_type = 'pc28'
              AND CAST(issue_no AS INTEGER) BETWEEN ? AND ?
              AND bet_type IN ('big_small', 'odd_even', 'combo', 'double_group', 'kill_group')
            """,
            (int(source_id), max(0, latest - max(1, int(periods)) + 1), latest),
        )

    def create_delivery_target(
        self,
        *,
        user_id: int,
        telegram_account_id: Optional[int] = None,
        executor_type: str,
        target_key: str,
        target_name: str = "",
        template_id: Optional[int] = None,
    ) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO delivery_targets(user_id, telegram_account_id, executor_type, target_key, target_name, template_id, status)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (int(user_id), telegram_account_id, executor_type, target_key, target_name, template_id, "inactive"),
            )
            return int(cur.lastrowid)

    def create_delivery_target_record(
        self,
        *,
        user_id: int,
        telegram_account_id: Optional[int] = None,
        executor_type: str,
        target_key: str,
        target_name: str = "",
        template_id: Optional[int] = None,
        status: str = "inactive",
        dispatch_mode: str = "shared",
        last_test_status: str = "",
        last_test_error_code: str = "",
        last_test_message: str = "",
        last_tested_at: Optional[str] = None,
        betting_protocol: Optional[dict] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO delivery_targets(
                    user_id, telegram_account_id, executor_type, target_key, target_name, template_id,
                    status, dispatch_mode, last_test_status, last_test_error_code, last_test_message, last_tested_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(user_id),
                    telegram_account_id,
                    executor_type,
                    target_key,
                    target_name,
                    template_id,
                    status,
                    dispatch_mode,
                    last_test_status,
                    last_test_error_code,
                    last_test_message,
                    last_tested_at,
                    now,
                    now,
                ),
            )
            target_id = int(cur.lastrowid)
            conn.execute('UPDATE delivery_targets SET betting_protocol_json=? WHERE id=?',
                         (_safe_json_dumps(normalize_protocol(betting_protocol)), target_id))
        return self.get_delivery_target(target_id) or {}

    def get_delivery_target(self, delivery_target_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM delivery_targets WHERE id = ?", (int(delivery_target_id),))
        return self._serialize_target_row(row) if row else None

    def list_delivery_targets(self, user_id: int) -> list[Dict[str, Any]]:
        rows = self._fetch_all(
            "SELECT * FROM delivery_targets WHERE user_id = ? ORDER BY id ASC",
            (int(user_id),),
        )
        return [self._serialize_target_row(row) for row in rows]

    def list_delivery_target_summaries(self, user_id: int) -> list[Dict[str, Any]]:
        rows = self._fetch_all(
            """
            SELECT
                dt.*,
                latest_job.id AS recent_execution_job_id,
                latest_job.status AS recent_execution_job_status,
                latest_job.updated_at AS recent_execution_updated_at,
                COALESCE((
                    SELECT COUNT(*)
                    FROM execution_attempts a
                    WHERE a.job_id = latest_job.id
                ), 0) AS recent_execution_attempt_count,
                (
                    SELECT a.delivery_status
                    FROM execution_attempts a
                    WHERE a.job_id = latest_job.id
                    ORDER BY a.id DESC
                    LIMIT 1
                ) AS recent_execution_delivery_status,
                (
                    SELECT a.executed_at
                    FROM execution_attempts a
                    WHERE a.job_id = latest_job.id
                    ORDER BY a.id DESC
                    LIMIT 1
                ) AS recent_execution_attempted_at,
                COALESCE((
                    SELECT COUNT(*)
                    FROM (
                        SELECT fa.id
                        FROM execution_jobs fj
                        JOIN execution_attempts fa ON fa.job_id = fj.id
                        WHERE fj.delivery_target_id = dt.id
                          AND fj.user_id = dt.user_id
                          AND (
                            fj.status IN ('failed', 'expired', 'skipped')
                            OR fa.delivery_status IN ('failed', 'expired', 'skipped')
                          )
                        ORDER BY fa.id DESC
                        LIMIT 50
                    ) recent_failures
                ), 0) AS recent_failure_count,
                (
                    SELECT fa.delivery_status
                    FROM execution_jobs fj
                    JOIN execution_attempts fa ON fa.job_id = fj.id
                    WHERE fj.delivery_target_id = dt.id
                      AND fj.user_id = dt.user_id
                      AND (
                        fj.status IN ('failed', 'expired', 'skipped')
                        OR fa.delivery_status IN ('failed', 'expired', 'skipped')
                      )
                    ORDER BY fa.id DESC
                    LIMIT 1
                ) AS recent_failure_delivery_status,
                (
                    SELECT fa.error_message
                    FROM execution_jobs fj
                    JOIN execution_attempts fa ON fa.job_id = fj.id
                    WHERE fj.delivery_target_id = dt.id
                      AND fj.user_id = dt.user_id
                      AND (
                        fj.status IN ('failed', 'expired', 'skipped')
                        OR fa.delivery_status IN ('failed', 'expired', 'skipped')
                      )
                    ORDER BY fa.id DESC
                    LIMIT 1
                ) AS recent_failure_error_message,
                (
                    SELECT fa.executed_at
                    FROM execution_jobs fj
                    JOIN execution_attempts fa ON fa.job_id = fj.id
                    WHERE fj.delivery_target_id = dt.id
                      AND fj.user_id = dt.user_id
                      AND (
                        fj.status IN ('failed', 'expired', 'skipped')
                        OR fa.delivery_status IN ('failed', 'expired', 'skipped')
                      )
                    ORDER BY fa.id DESC
                    LIMIT 1
                ) AS recent_failure_at
            FROM delivery_targets dt
            LEFT JOIN execution_jobs latest_job ON latest_job.id = (
                SELECT j.id
                FROM execution_jobs j
                WHERE j.delivery_target_id = dt.id
                  AND j.user_id = dt.user_id
                ORDER BY j.id DESC
                LIMIT 1
            )
            WHERE dt.user_id = ?
            ORDER BY dt.id ASC
            """,
            (int(user_id),),
        )
        items = []
        for row in rows:
            item = self._serialize_target_row(row)
            recent_status = str(row.get("recent_execution_delivery_status") or row.get("recent_execution_job_status") or "")
            if row.get("recent_execution_job_id") is not None:
                item["recent_execution_at"] = row.get("recent_execution_attempted_at") or row.get("recent_execution_updated_at")
                item["recent_execution_status"] = recent_status
                item["recent_execution_attempt_count"] = int(row.get("recent_execution_attempt_count") or 0)
            failure_count = int(row.get("recent_failure_count") or 0)
            if failure_count > 0:
                reason = str(row.get("recent_failure_error_message") or row.get("recent_failure_delivery_status") or "执行失败").strip() or "执行失败"
                item["recent_failure_summary"] = {
                    "count": failure_count,
                    "top_reason": "%s %s次" % (reason, failure_count),
                    "details": ["%s %s次" % (reason, failure_count)],
                    "last_failure_at": row.get("recent_failure_at"),
                }
            else:
                item["recent_failure_summary"] = {}
            items.append(item)
        return items

    def update_delivery_target_status(self, *, delivery_target_id: int, user_id: int, status: str) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE delivery_targets
                SET status = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (status, now, int(delivery_target_id), int(user_id)),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_delivery_target(delivery_target_id)

    def update_delivery_target_test_result(
        self,
        *,
        delivery_target_id: int,
        user_id: int,
        last_test_status: str,
        last_test_error_code: str = "",
        last_test_message: str = "",
        last_tested_at: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        tested_at = last_tested_at or now
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE delivery_targets
                SET last_test_status = ?, last_test_error_code = ?, last_test_message = ?, last_tested_at = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (
                    last_test_status,
                    last_test_error_code,
                    last_test_message,
                    tested_at,
                    now,
                    int(delivery_target_id),
                    int(user_id),
                ),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_delivery_target(delivery_target_id)

    def update_delivery_target_record(
        self,
        *,
        delivery_target_id: int,
        user_id: int,
        telegram_account_id: Optional[int],
        executor_type: str,
        target_key: str,
        target_name: str = "",
        template_id: Optional[int] = None,
        dispatch_mode: Optional[str] = None,
        betting_protocol: Optional[dict] = None,
    ) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE delivery_targets
                SET telegram_account_id = ?, executor_type = ?, target_key = ?, target_name = ?, template_id = ?,
                    dispatch_mode = COALESCE(?, dispatch_mode), updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (
                    telegram_account_id,
                    executor_type,
                    target_key,
                    target_name,
                    template_id,
                    dispatch_mode,
                    now,
                    int(delivery_target_id),
                    int(user_id),
                ),
            )
            if cursor.rowcount <= 0:
                return None
            if betting_protocol is not None:
                conn.execute('UPDATE delivery_targets SET betting_protocol_json=? WHERE id=?',
                             (_safe_json_dumps(normalize_protocol(betting_protocol)), int(delivery_target_id)))
        return self.get_delivery_target(delivery_target_id)

    def count_execution_jobs_by_delivery_target(self, delivery_target_id: int, *, user_id: Optional[int] = None) -> int:
        if user_id is None:
            row = self._fetch_one(
                "SELECT COUNT(1) AS total FROM execution_jobs WHERE delivery_target_id = ?",
                (int(delivery_target_id),),
            )
        else:
            row = self._fetch_one(
                """
                SELECT COUNT(1) AS total
                FROM execution_jobs
                WHERE delivery_target_id = ? AND user_id = ?
                """,
                (int(delivery_target_id), int(user_id)),
            )
        return int((row or {}).get("total") or 0)

    def delete_delivery_target_record(self, *, delivery_target_id: int, user_id: int) -> bool:
        with self._connect() as conn:
            cursor = conn.execute(
                "DELETE FROM delivery_targets WHERE id = ? AND user_id = ?",
                (int(delivery_target_id), int(user_id)),
            )
            return cursor.rowcount > 0

    def create_subscription_record(
        self,
        *,
        user_id: int,
        source_id: int,
        strategy: Optional[dict] = None,
        status: str = "active",
        name: str = "",
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO user_subscriptions(
                    user_id, source_id, name, status, strategy_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (int(user_id), int(source_id), str(name or ""), status, _safe_json_dumps(strategy or {}), now, now),
            )
            subscription_id = int(cur.lastrowid)
        return self.get_subscription(subscription_id) or {}

    def create_message_template_record(
        self,
        *,
        user_id: int,
        name: str,
        lottery_type: str,
        bet_type: str = "*",
        template_text: str,
        config: Optional[dict] = None,
        status: str = "active",
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO message_templates(
                    user_id, name, lottery_type, bet_type, template_text, config_json, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(user_id),
                    name,
                    lottery_type,
                    bet_type,
                    template_text,
                    _safe_json_dumps(config or {}),
                    status,
                    now,
                    now,
                ),
            )
            template_id = int(cur.lastrowid)
        return self.get_message_template(template_id) or {}

    def get_message_template(self, template_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM message_templates WHERE id = ?", (int(template_id),))
        return self._serialize_message_template_row(row) if row else None

    def list_message_templates(self, user_id: int) -> list[Dict[str, Any]]:
        rows = self._fetch_all(
            "SELECT * FROM message_templates WHERE user_id = ? ORDER BY id ASC",
            (int(user_id),),
        )
        return [self._serialize_message_template_row(row) for row in rows]

    def update_message_template_record(
        self,
        *,
        template_id: int,
        user_id: int,
        name: str,
        lottery_type: str,
        bet_type: str,
        template_text: str,
        config: Optional[dict] = None,
    ) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE message_templates
                SET name = ?, lottery_type = ?, bet_type = ?, template_text = ?, config_json = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (
                    name,
                    lottery_type,
                    bet_type,
                    template_text,
                    _safe_json_dumps(config or {}),
                    now,
                    int(template_id),
                    int(user_id),
                ),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_message_template(template_id)

    def update_message_template_status(self, *, template_id: int, user_id: int, status: str) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE message_templates
                SET status = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (status, now, int(template_id), int(user_id)),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_message_template(template_id)

    def get_subscription(self, subscription_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            """
            SELECT
                us.*,
                sps.current_step AS progression_current_step,
                sps.last_signal_id AS progression_last_signal_id,
                sps.last_issue_no AS progression_last_issue_no,
                sps.last_result_type AS progression_last_result_type,
                sfs.user_id AS financial_user_id,
                sfs.realized_profit AS financial_realized_profit,
                sfs.realized_loss AS financial_realized_loss,
                sfs.net_profit AS financial_net_profit,
                sfs.threshold_status AS financial_threshold_status,
                sfs.threshold_scope AS financial_threshold_scope,
                sfs.stopped_reason AS financial_stopped_reason,
                sfs.baseline_reset_at AS financial_baseline_reset_at,
                sfs.baseline_reset_note AS financial_baseline_reset_note,
                sfs.last_settled_event_id AS financial_last_settled_event_id,
                sfs.last_settled_at AS financial_last_settled_at,
                sfs.updated_at AS financial_updated_at,
                pending.id AS pending_event_id,
                pending.issue_no AS pending_issue_no,
                pending.status AS pending_status,
                pending.settlement_snapshot_json AS pending_snapshot_json
            FROM user_subscriptions us
            LEFT JOIN subscription_progression_state sps ON sps.subscription_id = us.id
            LEFT JOIN subscription_financial_state sfs ON sfs.subscription_id = us.id
            LEFT JOIN subscription_progression_events pending ON pending.id = (
                SELECT spe.id
                FROM subscription_progression_events spe
                WHERE spe.subscription_id = us.id
                  AND spe.status IN ('pending', 'placed')
                ORDER BY spe.id DESC
                LIMIT 1
            )
            WHERE us.id = ?
            LIMIT 1
            """,
            (int(subscription_id),),
        )
        return self._serialize_subscription_row(row) if row else None

    def list_subscriptions(self, user_id: int) -> list[Dict[str, Any]]:
        rows = self._fetch_all(
            """
            SELECT
                us.*,
                sps.current_step AS progression_current_step,
                sps.last_signal_id AS progression_last_signal_id,
                sps.last_issue_no AS progression_last_issue_no,
                sps.last_result_type AS progression_last_result_type,
                sfs.user_id AS financial_user_id,
                sfs.realized_profit AS financial_realized_profit,
                sfs.realized_loss AS financial_realized_loss,
                sfs.net_profit AS financial_net_profit,
                sfs.threshold_status AS financial_threshold_status,
                sfs.threshold_scope AS financial_threshold_scope,
                sfs.stopped_reason AS financial_stopped_reason,
                sfs.baseline_reset_at AS financial_baseline_reset_at,
                sfs.baseline_reset_note AS financial_baseline_reset_note,
                sfs.last_settled_event_id AS financial_last_settled_event_id,
                sfs.last_settled_at AS financial_last_settled_at,
                sfs.updated_at AS financial_updated_at,
                pending.id AS pending_event_id,
                pending.issue_no AS pending_issue_no,
                pending.status AS pending_status,
                pending.settlement_snapshot_json AS pending_snapshot_json
            FROM user_subscriptions us
            LEFT JOIN subscription_progression_state sps ON sps.subscription_id = us.id
            LEFT JOIN subscription_financial_state sfs ON sfs.subscription_id = us.id
            LEFT JOIN subscription_progression_events pending ON pending.id = (
                SELECT spe.id
                FROM subscription_progression_events spe
                WHERE spe.subscription_id = us.id
                  AND spe.status IN ('pending', 'placed')
                ORDER BY spe.id DESC
                LIMIT 1
            )
            WHERE us.user_id = ?
            ORDER BY us.id ASC
            """,
            (int(user_id),),
        )
        return [self._serialize_subscription_row(row) for row in rows]

    def list_auto_trigger_candidate_subscriptions(
        self,
        *,
        user_id: int,
        subscription_ids: Optional[list[int]] = None,
    ) -> list[Dict[str, Any]]:
        params: list[Any] = [int(user_id)]
        subscription_filter = ""
        normalized_ids = [int(item) for item in (subscription_ids or []) if int(item) > 0]
        if normalized_ids:
            subscription_filter = " AND us.id IN (%s)" % ",".join(["?"] * len(normalized_ids))
            params.extend(normalized_ids)
        rows = self._fetch_all(
            """
            SELECT
                us.*,
                ss.name AS source_name,
                ss.status AS source_status,
                ss.source_type AS source_type,
                ss.config_json AS source_config_json,
                sps.current_step AS progression_current_step,
                sps.last_signal_id AS progression_last_signal_id,
                sps.last_issue_no AS progression_last_issue_no,
                sps.last_result_type AS progression_last_result_type,
                sfs.user_id AS financial_user_id,
                sfs.realized_profit AS financial_realized_profit,
                sfs.realized_loss AS financial_realized_loss,
                sfs.net_profit AS financial_net_profit,
                sfs.threshold_status AS financial_threshold_status,
                sfs.threshold_scope AS financial_threshold_scope,
                sfs.stopped_reason AS financial_stopped_reason,
                sfs.baseline_reset_at AS financial_baseline_reset_at,
                sfs.baseline_reset_note AS financial_baseline_reset_note,
                sfs.last_settled_event_id AS financial_last_settled_event_id,
                sfs.last_settled_at AS financial_last_settled_at,
                sfs.updated_at AS financial_updated_at,
                pending.id AS pending_event_id,
                pending.issue_no AS pending_issue_no,
                pending.status AS pending_status,
                pending.settlement_snapshot_json AS pending_snapshot_json
            FROM user_subscriptions us
            JOIN signal_sources ss ON ss.id = us.source_id
            LEFT JOIN subscription_progression_state sps ON sps.subscription_id = us.id
            LEFT JOIN subscription_financial_state sfs ON sfs.subscription_id = us.id
            LEFT JOIN subscription_progression_events pending ON pending.id = (
                SELECT spe.id
                FROM subscription_progression_events spe
                WHERE spe.subscription_id = us.id
                  AND spe.status IN ('pending', 'placed')
                ORDER BY spe.id DESC
                LIMIT 1
            )
            WHERE us.user_id = ?
            """ + subscription_filter + """
            ORDER BY us.id ASC
            """,
            tuple(params),
        )
        items = []
        for row in rows:
            item = self._serialize_subscription_row(row)
            item["source"] = {
                "id": int(item["source_id"]),
                "name": str(row.get("source_name") or ""),
                "status": str(row.get("source_status") or ""),
                "source_type": str(row.get("source_type") or ""),
                "config": _safe_json_loads(row.get("source_config_json")),
            }
            items.append(item)
        return items

    def subscription_has_open_run(self, *, subscription_id: int, user_id: int) -> Dict[str, Any]:
        self.expire_due_jobs()
        row = self._fetch_one(
            """
            SELECT
                (SELECT COUNT(1)
                 FROM subscription_progression_events
                 WHERE subscription_id = ? AND user_id = ? AND status IN ('pending', 'placed')) AS open_event_count,
                (SELECT COUNT(1)
                 FROM execution_jobs
                 WHERE subscription_id = ? AND user_id = ? AND status = 'pending') AS pending_job_count,
                (SELECT COUNT(1)
                 FROM subscription_runtime_runs
                 WHERE subscription_id = ? AND user_id = ? AND status = 'active') AS active_run_count
            """,
            (
                int(subscription_id), int(user_id),
                int(subscription_id), int(user_id),
                int(subscription_id), int(user_id),
            ),
        ) or {}
        open_event_count = int(row.get("open_event_count") or 0)
        pending_job_count = int(row.get("pending_job_count") or 0)
        active_run_count = int(row.get("active_run_count") or 0)
        return {
            "has_open_run": open_event_count > 0 or pending_job_count > 0 or active_run_count > 0,
            "open_event_count": open_event_count,
            "pending_job_count": pending_job_count,
            "active_run_count": active_run_count,
        }

    def create_auto_trigger_rule_record(
        self,
        *,
        user_id: int,
        name: str,
        status: str = "active",
        scope_mode: str = "selected_subscriptions",
        subscription_ids: Optional[list[int]] = None,
        condition_mode: str = "any",
        conditions: Optional[list[dict]] = None,
        guard_groups: Optional[list[dict]] = None,
        action: Optional[dict] = None,
        daily_risk_control: Optional[dict] = None,
        cooldown_issues: int = 10,
        routes: Optional[list[dict]] = None,
        trigger_mode: str = "condition",
        schedule: Optional[dict] = None,
        cycle_policy: Optional[dict] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO auto_trigger_rules(
                    user_id, name, status, scope_mode, subscription_ids_json, condition_mode,
                    conditions_json, guard_groups_json, action_json, daily_risk_control_json,
                    cooldown_issues, trigger_mode, schedule_json, cycle_policy_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(user_id),
                    name,
                    status,
                    scope_mode,
                    _safe_json_dumps(subscription_ids or []),
                    condition_mode,
                    _safe_json_dumps(conditions or []),
                    _safe_json_dumps(guard_groups or []),
                    _safe_json_dumps(action or {}),
                    _safe_json_dumps(daily_risk_control or {}),
                    int(cooldown_issues),
                    str(trigger_mode or "condition"),
                    _safe_json_dumps(schedule or {}),
                    _safe_json_dumps(cycle_policy or {}),
                    now,
                    now,
                ),
            )
            rule_id = int(cur.lastrowid)
            self._sync_auto_trigger_rule_routes(
                conn,
                rule_id=rule_id,
                user_id=int(user_id),
                routes=routes or [],
                updated_at=now,
            )
        return self.get_auto_trigger_rule(rule_id) or {}

    def get_auto_trigger_rule(self, rule_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM auto_trigger_rules WHERE id = ?", (int(rule_id),))
        if not row:
            return None
        item = self._serialize_auto_trigger_rule_row(row)
        item["routes"] = self.list_auto_trigger_rule_routes(rule_id=int(rule_id), user_id=int(item["user_id"]))
        return item

    def list_auto_trigger_rules(self, *, user_id: Optional[int] = None, status: Optional[str] = None) -> list[Dict[str, Any]]:
        clauses = []
        params: list[Any] = []
        if user_id is not None:
            clauses.append("user_id = ?")
            params.append(int(user_id))
        if status:
            clauses.append("status = ?")
            params.append(str(status))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        rows = self._fetch_all(
            "SELECT * FROM auto_trigger_rules" + where + " ORDER BY id DESC",
            tuple(params),
        )
        items = [self._serialize_auto_trigger_rule_row(row) for row in rows]
        route_map: dict[int, list[Dict[str, Any]]] = {}
        rule_ids = [int(item["id"]) for item in items]
        if rule_ids:
            placeholders = ",".join(["?"] * len(rule_ids))
            route_params: list[Any] = list(rule_ids)
            route_where = "r.is_implicit = 0 AND r.rule_id IN (%s)" % placeholders
            if user_id is not None:
                route_where += " AND r.user_id = ?"
                route_params.append(int(user_id))
            route_rows = self._fetch_all(
                """
                SELECT
                    r.*,
                    dt.target_key,
                    dt.target_name,
                    dt.status AS target_status,
                    dt.executor_type,
                    dt.template_id AS target_template_id,
                    dt.telegram_account_id,
                    ta.label AS telegram_account_label,
                    ta.status AS telegram_account_status
                FROM auto_trigger_rule_routes r
                JOIN delivery_targets dt ON dt.id = r.delivery_target_id
                LEFT JOIN telegram_accounts ta ON ta.id = dt.telegram_account_id
                WHERE """ + route_where + """
                ORDER BY r.rule_id ASC, r.sort_order ASC, r.id ASC
                """,
                tuple(route_params),
            )
            for row in route_rows:
                route = self._serialize_auto_trigger_rule_route_row(row)
                route_map.setdefault(int(route["rule_id"]), []).append(route)
        for item in items:
            item["routes"] = route_map.get(int(item["id"]), [])
        return items

    def get_auto_trigger_rule_route(self, route_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            """
            SELECT
                r.*,
                dt.target_key,
                dt.target_name,
                dt.status AS target_status,
                dt.executor_type,
                dt.template_id AS target_template_id,
                dt.telegram_account_id,
                ta.label AS telegram_account_label,
                ta.status AS telegram_account_status
            FROM auto_trigger_rule_routes r
            JOIN delivery_targets dt ON dt.id = r.delivery_target_id
            LEFT JOIN telegram_accounts ta ON ta.id = dt.telegram_account_id
            WHERE r.id = ?
            LIMIT 1
            """,
            (int(route_id),),
        )
        return self._serialize_auto_trigger_rule_route_row(row) if row else None

    def list_auto_trigger_rule_routes(
        self,
        *,
        rule_id: int,
        user_id: int,
        status: Optional[str] = None,
        include_implicit: bool = False,
    ) -> list[Dict[str, Any]]:
        clauses = ["r.rule_id = ?", "r.user_id = ?"]
        if not include_implicit:
            clauses.append("r.is_implicit = 0")
        params: list[Any] = [int(rule_id), int(user_id)]
        if status:
            clauses.append("r.status = ?")
            params.append(str(status))
        rows = self._fetch_all(
            """
            SELECT
                r.*,
                dt.target_key,
                dt.target_name,
                dt.status AS target_status,
                dt.executor_type,
                dt.template_id AS target_template_id,
                dt.telegram_account_id,
                ta.label AS telegram_account_label,
                ta.status AS telegram_account_status
            FROM auto_trigger_rule_routes r
            JOIN delivery_targets dt ON dt.id = r.delivery_target_id
            LEFT JOIN telegram_accounts ta ON ta.id = dt.telegram_account_id
            WHERE """ + " AND ".join(clauses) + """
            ORDER BY r.sort_order ASC, r.id ASC
            """,
            tuple(params),
        )
        return [self._serialize_auto_trigger_rule_route_row(row) for row in rows]

    def _sync_auto_trigger_rule_routes(
        self,
        conn: sqlite3.Connection,
        *,
        rule_id: int,
        user_id: int,
        routes: list[dict],
        updated_at: str,
    ) -> None:
        rows = conn.execute(
            "SELECT id FROM auto_trigger_rule_routes WHERE rule_id = ? AND user_id = ? AND is_implicit = 0",
            (int(rule_id), int(user_id)),
        ).fetchall()
        existing_ids = {int(row["id"]) for row in rows}
        seen_ids: set[int] = set()
        for index, route in enumerate(routes or []):
            route_id = route.get("id")
            normalized_route_id = int(route_id) if route_id not in {None, ""} else None
            if normalized_route_id is not None and normalized_route_id not in existing_ids:
                raise ValueError("路由不存在或不能通过此入口修改")
            sort_order = int(route.get("sort_order") if route.get("sort_order") not in {None, ""} else index)
            route_risk_mode = str(route.get("route_risk_mode") or "inherit_rule")
            route_risk_control = route.get("route_risk_control") or {}
            subscription_risk_mode = str(route.get("subscription_risk_mode") or "inherit_rule")
            subscription_risk_control = route.get("subscription_risk_control") or {}
            legacy_risk_mode = {"inherit_rule": "inherit", "override": "override", "disabled": "disabled"}.get(
                route_risk_mode,
                "inherit",
            )
            route_values = (
                int(rule_id),
                int(user_id),
                int(route["delivery_target_id"]),
                str(route.get("name") or ""),
                str(route.get("status") or "active"),
                sort_order,
                legacy_risk_mode,
                _safe_json_dumps(route_risk_control),
                route_risk_mode,
                _safe_json_dumps(route_risk_control),
                subscription_risk_mode,
                _safe_json_dumps(subscription_risk_control),
                str(route.get("settlement_mode") or "inherit"),
                _safe_json_dumps(route.get("settlement_policy") or {}),
                str(route.get("staking_mode") or "inherit"),
                _safe_json_dumps(route.get("staking_policy") or {}),
                str(route.get("play_filter_mode") or "inherit"),
                _safe_json_dumps(route.get("play_filter") or {}),
                str(route.get("template_mode") or "target_default"),
                int(route["template_id"]) if route.get("template_id") is not None else None,
            )
            if normalized_route_id is not None and normalized_route_id in existing_ids:
                seen_ids.add(normalized_route_id)
                conn.execute(
                    """
                    UPDATE auto_trigger_rule_routes
                    SET delivery_target_id = ?,
                        name = ?,
                        status = ?,
                        sort_order = ?,
                        risk_mode = ?,
                        risk_control_json = ?,
                        route_risk_mode = ?,
                        route_risk_control_json = ?,
                        subscription_risk_mode = ?,
                        subscription_risk_control_json = ?,
                        settlement_mode = ?,
                        settlement_policy_json = ?,
                        staking_mode = ?,
                        staking_policy_json = ?,
                        play_filter_mode = ?,
                        play_filter_json = ?,
                        template_mode = ?,
                        template_id = ?,
                        updated_at = ?
                    WHERE id = ? AND rule_id = ? AND user_id = ?
                    """,
                    (
                        route_values[2],
                        route_values[3],
                        route_values[4],
                        route_values[5],
                        route_values[6],
                        route_values[7],
                        route_values[8],
                        route_values[9],
                        route_values[10],
                        route_values[11],
                        route_values[12],
                        route_values[13],
                        route_values[14],
                        route_values[15],
                        route_values[16],
                        route_values[17],
                        route_values[18],
                        route_values[19],
                        updated_at,
                        normalized_route_id,
                        int(rule_id),
                        int(user_id),
                    ),
                )
            else:
                cur = conn.execute(
                    """
                    INSERT INTO auto_trigger_rule_routes(
                        rule_id, user_id, delivery_target_id, name, status, sort_order,
                        risk_mode, risk_control_json,
                        route_risk_mode, route_risk_control_json,
                        subscription_risk_mode, subscription_risk_control_json,
                        settlement_mode, settlement_policy_json,
                        staking_mode, staking_policy_json, play_filter_mode, play_filter_json,
                        template_mode, template_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (*route_values, updated_at, updated_at),
                )
                seen_ids.add(int(cur.lastrowid))
        archived_ids = sorted(existing_ids - seen_ids)
        if archived_ids:
            placeholders = ",".join(["?"] * len(archived_ids))
            conn.execute(
                """
                UPDATE auto_trigger_rule_routes
                SET status = 'archived',
                    updated_at = ?
                WHERE rule_id = ?
                  AND user_id = ?
                  AND id IN (""" + placeholders + """)
                """,
                (updated_at, int(rule_id), int(user_id), *archived_ids),
            )

    def update_auto_trigger_rule_record(
        self,
        *,
        rule_id: int,
        user_id: int,
        name: str,
        status: str,
        scope_mode: str,
        subscription_ids: Optional[list[int]],
        condition_mode: str,
        conditions: Optional[list[dict]],
        guard_groups: Optional[list[dict]],
        action: Optional[dict],
        daily_risk_control: Optional[dict],
        cooldown_issues: int,
        routes: Optional[list[dict]] = None,
        trigger_mode: str = "condition",
        schedule: Optional[dict] = None,
        cycle_policy: Optional[dict] = None,
    ) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            self._guard_execution_contract_update(conn,user_id=int(user_id),rule_id=int(rule_id),
                control=daily_risk_control,routes=routes)
            cursor = conn.execute(
                """
                UPDATE auto_trigger_rules
                SET name = ?,
                    status = ?,
                    scope_mode = ?,
                    subscription_ids_json = ?,
                    condition_mode = ?,
                    conditions_json = ?,
                    guard_groups_json = ?,
                    action_json = ?,
                    daily_risk_control_json = ?,
                    cooldown_issues = ?,
                    trigger_mode = ?,
                    schedule_json = ?,
                    cycle_policy_json = COALESCE(?, cycle_policy_json),
                    updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (
                    name,
                    status,
                    scope_mode,
                    _safe_json_dumps(subscription_ids or []),
                    condition_mode,
                    _safe_json_dumps(conditions or []),
                    _safe_json_dumps(guard_groups or []),
                    _safe_json_dumps(action or {}),
                    _safe_json_dumps(daily_risk_control or {}),
                    int(cooldown_issues),
                    str(trigger_mode or "condition"),
                    _safe_json_dumps(schedule or {}),
                    _safe_json_dumps(cycle_policy) if cycle_policy is not None else None,
                    now,
                    int(rule_id),
                    int(user_id),
                ),
            )
            if cursor.rowcount <= 0:
                return None
            self._sync_auto_trigger_rule_routes(
                conn,
                rule_id=int(rule_id),
                user_id=int(user_id),
                routes=routes or [],
                updated_at=now,
            )
        return self.get_auto_trigger_rule(rule_id)

    def update_auto_trigger_rule_status(self, *, rule_id: int, user_id: int, status: str) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE auto_trigger_rules
                SET status = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (status, now, int(rule_id), int(user_id)),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_auto_trigger_rule(rule_id)

    def delete_auto_trigger_rule_record(self, *, rule_id: int, user_id: int) -> bool:
        with self._connect() as conn:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            params = {"rule_id": int(rule_id), "user_id": int(user_id)}
            current = conn.execute(
                "SELECT status FROM auto_trigger_rules WHERE id = :rule_id AND user_id = :user_id", params,
            ).fetchone()
            if not current:
                return False
            if current["status"] != "archived":
                raise ValueError("请先归档自动触发规则，再执行删除")
            if conn.execute('SELECT 1 FROM auto_trigger_cycle_archives WHERE rule_id=? AND user_id=? LIMIT 1',
                            (int(rule_id),int(user_id))).fetchone():
                raise ValueError('规则存在历史中断账本及资金归属，须保留归档记录')
            if conn.execute('''SELECT 1 FROM auto_trigger_risk_groups
                WHERE rule_id=? AND user_id=? AND completed_at IS NULL LIMIT 1''',
                (int(rule_id),int(user_id))).fetchone():
                raise ValueError('规则仍有未完成的整期风险组，请完成核对后再删除')
            route_ids_sql = "SELECT id FROM auto_trigger_rule_routes WHERE rule_id = :rule_id AND user_id = :user_id"
            event_filter = f"(auto_trigger_rule_id = :rule_id OR auto_trigger_route_id IN ({route_ids_sql}))"
            unfinished = conn.execute(
                f"""
                SELECT 1 FROM subscription_progression_events
                WHERE user_id = :user_id AND status IN ('pending', 'placed') AND {event_filter}
                UNION ALL
                SELECT 1 FROM execution_jobs WHERE user_id = :user_id AND status = 'pending'
                  AND (auto_trigger_route_id IN ({route_ids_sql}) OR progression_event_id IN (
                    SELECT id FROM subscription_progression_events WHERE user_id = :user_id AND {event_filter}
                  ))
                UNION ALL
                SELECT 1 FROM execution_jobs WHERE user_id = :user_id AND status IN ('sending','unconfirmed')
                  AND progression_event_id IN (
                    SELECT id FROM subscription_progression_events WHERE user_id = :user_id
                      AND execution_contract_version = 2 AND {event_filter}
                  )
                UNION ALL
                SELECT 1 FROM auto_trigger_rule_runs
                WHERE rule_id = :rule_id AND user_id = :user_id AND status = 'active'
                UNION ALL
                SELECT 1 FROM auto_trigger_route_subscription_runtime_runs
                WHERE rule_id = :rule_id AND user_id = :user_id AND status = 'active'
                LIMIT 1
                """, params,
            ).fetchone()
            if unfinished:
                raise ValueError("规则仍有运行中的轮次或待结算投注，请先停止轮次并完成结算后再删除")
            # Keep the rule ID on settled events after detaching disposable routes.
            conn.execute(
                f"""
                UPDATE subscription_progression_events
                SET auto_trigger_rule_id = COALESCE(auto_trigger_rule_id, :rule_id), auto_trigger_route_id = NULL,
                    risk_group_id = NULL
                WHERE user_id = :user_id AND {event_filter}
                """, params,
            )
            conn.execute(
                f"""
                UPDATE execution_jobs SET auto_trigger_route_id = NULL
                WHERE user_id = :user_id AND auto_trigger_route_id IN ({route_ids_sql})
                """, params,
            )
            for table_name in (
                "auto_trigger_cycle_states",
                "auto_trigger_cycle_sessions",
                "auto_trigger_cycle_daily_starts",
                "auto_trigger_route_subscription_financial_state",
                "auto_trigger_route_progression_state",
                "auto_trigger_route_subscription_runtime_runs",
                "auto_trigger_route_daily_stats",
                "auto_trigger_events",
                "auto_trigger_rule_runs",
                "auto_trigger_rule_daily_stats",
                "auto_trigger_rule_routes",
            ):
                conn.execute(
                    f"DELETE FROM {table_name} WHERE rule_id = :rule_id AND user_id = :user_id", params,
                )
            cursor = conn.execute(
                "DELETE FROM auto_trigger_rules WHERE id = :rule_id AND user_id = :user_id", params,
            )
            return cursor.rowcount > 0

    def mark_auto_trigger_rule_triggered(self, *, rule_id: int, user_id: int, issue_no: str) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE auto_trigger_rules
                SET last_triggered_issue_no = ?, last_triggered_at = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (str(issue_no or ""), now, now, int(rule_id), int(user_id)),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_auto_trigger_rule(rule_id)

    def record_auto_trigger_event(
        self,
        *,
        rule_id: int,
        user_id: int,
        subscription_id: Optional[int] = None,
        source_id: Optional[int] = None,
        predictor_id: Optional[int] = None,
        latest_issue_no: str = "",
        status: str = "triggered",
        reason: str = "",
        matched_conditions: Optional[list[dict]] = None,
        snapshot: Optional[dict] = None,
    ) -> Dict[str, Any]:
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO auto_trigger_events(
                    rule_id, user_id, subscription_id, source_id, predictor_id, latest_issue_no,
                    status, reason, matched_conditions_json, snapshot_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(rule_id),
                    int(user_id),
                    int(subscription_id) if subscription_id is not None else None,
                    int(source_id) if source_id is not None else None,
                    int(predictor_id) if predictor_id is not None else None,
                    str(latest_issue_no or ""),
                    status,
                    reason,
                    _safe_json_dumps(matched_conditions or []),
                    _safe_json_dumps(snapshot or {}),
                ),
            )
            event_id = int(cur.lastrowid)
        row = self._fetch_one("SELECT * FROM auto_trigger_events WHERE id = ?", (event_id,))
        return self._serialize_auto_trigger_event_row(row) if row else {}

    def list_auto_trigger_events(
        self,
        *,
        user_id: Optional[int] = None,
        rule_id: Optional[int] = None,
        status: Optional[str] = None,
        limit: int = 50,
    ) -> list[Dict[str, Any]]:
        clauses = []
        params: list[Any] = []
        if user_id is not None:
            clauses.append("e.user_id = ?")
            params.append(int(user_id))
        if rule_id is not None:
            clauses.append("e.rule_id = ?")
            params.append(int(rule_id))
        if status:
            clauses.append("e.status = ?")
            params.append(str(status))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        params.append(max(1, min(int(limit or 50), 200)))
        rows = self._fetch_all(
            """
            SELECT e.*, r.name AS rule_name, ss.name AS source_name
            FROM auto_trigger_events e
            LEFT JOIN auto_trigger_rules r ON r.id = e.rule_id
            LEFT JOIN signal_sources ss ON ss.id = e.source_id
            """ + where + """
            ORDER BY e.id DESC
            LIMIT ?
            """,
            tuple(params),
        )
        return [self._serialize_auto_trigger_event_row(row) for row in rows]

    def prune_auto_trigger_events(
        self,
        *,
        cutoffs_by_status: Dict[str, str],
        user_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        deleted_by_status: Dict[str, int] = {}
        with self._connect() as conn:
            for status, cutoff in cutoffs_by_status.items():
                if user_id is None:
                    cursor = conn.execute(
                        "DELETE FROM auto_trigger_events WHERE status = ? AND created_at < ?",
                        (str(status), str(cutoff)),
                    )
                else:
                    cursor = conn.execute(
                        """
                        DELETE FROM auto_trigger_events
                        WHERE user_id = ? AND status = ? AND created_at < ?
                        """,
                        (int(user_id), str(status), str(cutoff)),
                    )
                deleted_by_status[str(status)] = int(cursor.rowcount or 0)
        return {
            "deleted_count": sum(deleted_by_status.values()),
            "deleted_by_status": deleted_by_status,
        }

    def _execution_risk_connection(self) -> sqlite3.Connection:
        if self._transaction_connection is None or not self._transaction_connection.in_transaction:
            raise RuntimeError('执行风险写入必须与所属结算共用事务')
        return self._transaction_connection

    @staticmethod
    def _execution_risk_date(value: str) -> str:
        if not isinstance(value, str):
            raise ValueError('风险日期必须为 YYYY-MM-DD')
        try:
            parsed = datetime.strptime(value, '%Y-%m-%d').date().isoformat()
        except ValueError as exc:
            raise ValueError('风险日期必须为 YYYY-MM-DD') from exc
        if parsed != value:
            raise ValueError('风险日期必须为 YYYY-MM-DD')
        return value

    @staticmethod
    def _execution_risk_owner(conn, *, user_id, rule_id, route_id=0) -> dict:
        if (type(user_id) is not int or user_id <= 0 or type(rule_id) is not int or rule_id <= 0
                or type(route_id) is not int or route_id < 0):
            raise ValueError('执行风险归属编号无效')
        rule = conn.execute('SELECT * FROM auto_trigger_rules WHERE id=? AND user_id=?',
                            (rule_id, user_id)).fetchone()
        if rule is None:
            raise ValueError('规则不存在或无权读取执行风险')
        if route_id and not conn.execute('SELECT 1 FROM auto_trigger_rule_routes WHERE id=? AND rule_id=? AND user_id=?',
                                        (route_id, rule_id, user_id)).fetchone():
            raise ValueError('执行风险路由归属不匹配')
        return dict(rule)

    def _execution_risk_event(self, conn, *, user_id, progression_event_id) -> dict:
        if type(progression_event_id) is not int or progression_event_id <= 0:
            raise ValueError('执行风险事件编号无效')
        row = conn.execute('SELECT * FROM subscription_progression_events WHERE id=? AND user_id=?',
                           (progression_event_id, user_id)).fetchone()
        if row is None or row['execution_contract_version'] != 2:
            raise ValueError('事件不存在、无权访问或不是新版执行契约')
        event = dict(row)
        self._execution_risk_owner(conn, user_id=user_id, rule_id=event['auto_trigger_rule_id'],
                                   route_id=int(event['auto_trigger_route_id'] or 0))
        return event

    @staticmethod
    def _execution_risk_day_view(row: dict) -> dict:
        result = dict(row)
        result.update(execution_contract_version=2, stat_date_basis='draw', admission_date_basis='decision',
                      profit_amount=result['profit_cents']/100, loss_amount=result['loss_cents']/100,
                      net_profit=result['net_cents']/100)
        result['financial_settled_count'] = sum(result[key] for key in
            ('financial_hit_count', 'financial_miss_count', 'financial_refund_count'))
        return result

    def get_auto_trigger_risk_day(self, *, rule_id: int, user_id: int, stat_date: str,
                                  route_id: int = 0, contract_version: int = 2) -> dict:
        if type(contract_version) is not int or contract_version != 2:
            raise ValueError('独立风险账仅支持执行契约 2')
        day = self._execution_risk_date(stat_date)
        with self._connect() as conn:
            self._execution_risk_owner(conn, user_id=user_id, rule_id=rule_id, route_id=route_id)
            row = conn.execute('''SELECT * FROM auto_trigger_risk_days
                WHERE user_id=? AND rule_id=? AND route_id=? AND contract_version=2 AND stat_date=?''',
                (user_id, rule_id, route_id, day)).fetchone()
        value = dict(row) if row else dict(user_id=user_id, rule_id=rule_id, route_id=route_id,
            contract_version=2, stat_date=day, profit_cents=0, loss_cents=0, net_cents=0,
            settled_event_count=0, hit_count=0, miss_count=0, refund_count=0,
            financial_hit_count=0, financial_miss_count=0, financial_refund_count=0,
            financial_net_cents=0,status='active', stopped_reason='', stopped_at=None, cause_event_id=None,
            revision=0, created_at=None, updated_at=None)
        return self._execution_risk_day_view(value)

    @staticmethod
    def _risk_group_view(row) -> dict:
        value = dict(row)
        value['member_event_ids'] = _safe_json_loads_list(value.pop('member_event_ids_json'))
        value['group_complete'] = bool(value['completed_at'])
        return value

    def seal_auto_trigger_risk_group(self, *, user_id: int, event_ids: list[int]) -> dict:
        """Freeze one logical bet after all its legs exist in the same transaction."""
        conn = self._execution_risk_connection()
        if (not isinstance(event_ids, list) or not 1 <= len(event_ids) <= 16
                or any(type(value) is not int or value <= 0 for value in event_ids)
                or len(set(event_ids)) != len(event_ids)):
            raise ValueError('整期风险组必须包含 1 至 16 个不重复事件')
        ids = sorted(event_ids)
        events = [self._execution_risk_event(conn,user_id=user_id,progression_event_id=eid) for eid in ids]
        first = events[0]
        fields = ('user_id','auto_trigger_rule_id','auto_trigger_route_id','subscription_id',
                  'auto_trigger_rule_run_id','auto_trigger_runtime_run_id','signal_id','issue_no',
                  'execution_contract_version')
        if any(any(event[key] != first[key] for key in fields) for event in events):
            raise ValueError('整期风险组的归属、轮次、信号或期号不一致')
        if len({_safe_json_loads(event['execution_snapshot_json']).get('config_hash') for event in events})!=1:
            raise ValueError('整期风险组的冻结配置不一致')
        existing_members = [row['id'] for row in conn.execute('''SELECT id FROM subscription_progression_events
            WHERE user_id=? AND auto_trigger_rule_id=? AND auto_trigger_route_id IS ?
              AND subscription_id=? AND auto_trigger_rule_run_id IS ? AND auto_trigger_runtime_run_id IS ?
              AND signal_id=? AND issue_no=? AND execution_contract_version=2 ORDER BY id LIMIT 17''',
            (user_id,first['auto_trigger_rule_id'],first['auto_trigger_route_id'],first['subscription_id'],
             first['auto_trigger_rule_run_id'],first['auto_trigger_runtime_run_id'],first['signal_id'],first['issue_no']))]
        if existing_members != ids:
            raise ValueError('必须冻结同一逻辑投注的全部现存成员')
        if any(event['risk_accounted_version'] for event in events):
            existing_ids = {event['risk_group_id'] for event in events}
            if len(existing_ids) != 1 or None in existing_ids:
                raise ValueError('已入账事件不能重新分组')
        period_key = 'run:%s:runtime:%s:signal:%s:issue:%s' % (
            first['auto_trigger_rule_run_id'] or 0, first['auto_trigger_runtime_run_id'] or 0,
            first['signal_id'], first['issue_no'])
        key = (user_id,first['auto_trigger_rule_id'],int(first['auto_trigger_route_id'] or 0),
               first['subscription_id'],period_key)
        existing = conn.execute('''SELECT * FROM auto_trigger_risk_groups WHERE user_id=? AND rule_id=?
            AND route_id=? AND subscription_id=? AND contract_version=2 AND period_key=?''',key).fetchone()
        if existing:
            if _safe_json_loads_list(existing['member_event_ids_json']) != ids:
                raise ValueError('整期风险组成员已经冻结')
            if any(event['risk_group_id'] != existing['id'] for event in events):
                raise ValueError('整期风险组成员关系损坏')
            return self._risk_group_view(existing)
        if any(event['risk_group_id'] is not None or event['risk_accounted_version'] for event in events):
            raise ValueError('事件已属于其他风险组或已入账')
        now = _utc_now_iso()
        gid = conn.execute('''INSERT INTO auto_trigger_risk_groups(user_id,rule_id,route_id,subscription_id,
            contract_version,period_key,issue_no,member_event_ids_json,created_at,updated_at)
            VALUES(?,?,?,?,2,?,?,?,?,?)''',(*key[:4],period_key,first['issue_no'],_safe_json_dumps(ids),now,now)).lastrowid
        conn.executemany('UPDATE subscription_progression_events SET risk_group_id=? WHERE id=?',
                         [(gid,eid) for eid in ids])
        return self._risk_group_view(conn.execute('SELECT * FROM auto_trigger_risk_groups WHERE id=?',(gid,)).fetchone())

    def prepare_auto_trigger_risk_settlement(self, *, user_id: int, progression_event_id: int,
                                             draw_open_at, result_available_at, processed_at) -> dict:
        """Validate/freeze dates before economic writes, inside their outer transaction."""
        conn = self._execution_risk_connection()
        event = self._execution_risk_event(conn,user_id=user_id,progression_event_id=progression_event_id)
        snapshot = _safe_json_loads(event['execution_snapshot_json'])
        policy = snapshot.get('rule_daily_risk_control') or {}
        if contract_version(policy) != 2:
            raise ValueError('事件缺少冻结的新版风险配置')
        dates = resolve_execution_dates(policy, decision_at=snapshot.get('decision_at'),
            start_day=event['auto_trigger_stat_date'] or None, draw_open_at=draw_open_at,
            result_available_at=result_available_at, processed_at=processed_at)
        if dates['reason']:
            return dict(ready=False, reason=dates['reason'], dates=dates)
        if event['draw_open_at'] is not None:
            if (event['draw_open_at'] != dates['draw_open_at']
                    or event['accounting_stat_date'] != dates['accounting_day']
                    or event['result_available_at'] != dates['result_available_at']):
                raise ValueError('事件开奖及可见时间已经冻结，不能重解释')
        group = None
        if event['risk_group_id'] is not None:
            group = conn.execute('SELECT * FROM auto_trigger_risk_groups WHERE id=?',
                                 (event['risk_group_id'],)).fetchone()
            if group is None:
                raise ValueError('事件所属风险组不存在')
            if group['draw_open_at'] and group['draw_open_at'] != dates['draw_open_at']:
                raise ValueError('同一风险组的开奖时间冲突')
        conn.execute('''UPDATE subscription_progression_events SET accounting_stat_date=?,draw_open_at=?,
            result_available_at=? WHERE id=?''', (dates['accounting_day'],dates['draw_open_at'],
            dates['result_available_at'],progression_event_id))
        if group is not None:
            conn.execute('''UPDATE auto_trigger_risk_groups SET accounting_stat_date=?,draw_open_at=? WHERE id=?''',
                         (dates['accounting_day'],dates['draw_open_at'],group['id']))
        return dict(ready=True,reason='',dates=dates)

    @staticmethod
    def _risk_money_cents(value) -> int:
        if type(value) not in (int,float):
            raise ValueError('风险账金额必须为有限数字')
        number = Decimal(str(value))
        if not number.is_finite() or number*100 != (number*100).to_integral_value():
            raise ValueError('风险账金额必须精确到分')
        return int(number*100)

    @staticmethod
    def _add_execution_risk_day(conn, *, event: dict, day: str, changes: dict, now: str) -> None:
        allowed = {'profit_cents','loss_cents','net_cents','settled_event_count','hit_count','miss_count',
                   'refund_count','financial_hit_count','financial_miss_count','financial_refund_count','financial_net_cents'}
        if set(changes)-allowed or any(type(value) is not int for value in changes.values()):
            raise ValueError('执行风险账增量无效')
        routes = [0] + ([int(event['auto_trigger_route_id'])] if event['auto_trigger_route_id'] else [])
        columns = list(changes)
        for route_id in routes:
            conn.execute('''INSERT INTO auto_trigger_risk_days(user_id,rule_id,route_id,contract_version,
                stat_date,created_at,updated_at,revision,'''+','.join(columns)+') VALUES(?,?,?,2,?,?,?,1,'+
                ','.join('?' for _ in columns)+') ON CONFLICT(user_id,rule_id,route_id,contract_version,stat_date) '
                'DO UPDATE SET '+','.join(key+'=auto_trigger_risk_days.'+key+'+excluded.'+key for key in columns)+
                ',revision=auto_trigger_risk_days.revision+1,updated_at=excluded.updated_at',
                (event['user_id'],event['auto_trigger_rule_id'],route_id,day,now,now,*changes.values()))

    def record_auto_trigger_risk_settlement(self, *, user_id: int, progression_event_id: int) -> dict:
        """Post persisted economic facts once; the caller owns runtime-money updates."""
        conn = self._execution_risk_connection()
        event = self._execution_risk_event(conn,user_id=user_id,progression_event_id=progression_event_id)
        if event['status'] != 'settled':
            raise ValueError('只有已确认结算事件可以记入风险账')
        if not event['accounting_stat_date'] or not event['draw_open_at'] or not event['result_available_at']:
            raise ValueError('结算前必须先冻结可信开奖日期')
        self.prepare_auto_trigger_risk_settlement(user_id=user_id,progression_event_id=progression_event_id,
            draw_open_at=event['draw_open_at'],result_available_at=event['result_available_at'],
            processed_at=event['settled_at'])
        if event['risk_group_id'] is None:
            if event['leg_key']:
                raise ValueError('多腿事件必须先冻结完整风险组')
            group = self.seal_auto_trigger_risk_group(user_id=user_id,event_ids=[progression_event_id])
            event['risk_group_id'] = group['id']
            conn.execute('UPDATE auto_trigger_risk_groups SET accounting_stat_date=?,draw_open_at=? WHERE id=?',
                         (event['accounting_stat_date'],event['draw_open_at'],group['id']))
        posted = event['risk_accounted_version'] != 2
        if event['risk_accounted_version'] not in (0,2):
            raise ValueError('事件风险账版本冲突')
        if posted:
            profit,loss,net = (self._risk_money_cents(event[key]) for key in ('profit_delta','loss_delta','net_delta'))
            if profit < 0 or loss < 0 or profit-loss != net:
                raise ValueError('事件盈亏金额不平衡')
            result = event['resolved_result_type']
            if result not in ('hit','miss','refund'):
                raise ValueError('事件结算结果无效')
            prediction = ('hit' if event['prediction_hit'] else 'miss') if event['prediction_hit'] is not None else result
            changes = dict(profit_cents=profit,loss_cents=loss,net_cents=net,settled_event_count=1)
            changes[prediction+'_count'] = 1
            self._add_execution_risk_day(conn,event=event,day=event['accounting_stat_date'],
                                         changes=changes,now=event['settled_at'])
            conn.execute('UPDATE subscription_progression_events SET risk_accounted_version=2 WHERE id=?',
                         (progression_event_id,))
        final = self.finalize_auto_trigger_risk_group(user_id=user_id,group_id=event['risk_group_id'])
        return dict(final, posted=posted, progression_event_id=progression_event_id,
                    accounting_stat_date=event['accounting_stat_date'])

    def _reopen_execution_risk_group(self, conn, *, event, now):
        """A confirmed late receipt replaces an earlier no-send group result."""
        group = conn.execute('SELECT * FROM auto_trigger_risk_groups WHERE id=? AND user_id=?',
                             (event['risk_group_id'], event['user_id'])).fetchone()
        if not group or not group['completed_at']:
            return
        if group['settled_event_count']:
            self._add_execution_risk_day(conn, event=event, day=group['accounting_stat_date'],
                changes={'financial_'+group['financial_result']+'_count':-1,
                         'financial_net_cents':-group['net_cents']}, now=now)
        # Raw settled-leg money remains posted. Recompute the one logical result
        # after the newly accepted leg settles; protective day stops stay latched.
        conn.execute('''UPDATE auto_trigger_risk_groups SET completed_at=NULL, financial_result='',
            net_cents=0, settled_event_count=0, risk_evaluated_at=NULL, risk_outcome_json='{}', updated_at=?
            WHERE id=?''', (now, group['id']))

    def get_execution_runtime_for_event(self, *, user_id: int, progression_event_id: int) -> dict:
        """Read only the original financial runtime frozen on a v2 event."""
        with self._connect() as conn:
            event = self._execution_risk_event(conn, user_id=user_id, progression_event_id=progression_event_id)
            route = int(event['auto_trigger_route_id'] or 0)
            table = 'auto_trigger_route_subscription_runtime_runs' if route else 'subscription_runtime_runs'
            sql = 'SELECT * FROM '+table+' WHERE id=? AND user_id=? AND subscription_id=? AND auto_trigger_rule_run_id=?'
            params = [event['auto_trigger_runtime_run_id'], user_id, event['subscription_id'], event['auto_trigger_rule_run_id']]
            if route:
                sql += ' AND route_id=? AND rule_id=?'
                params.extend([route, event['auto_trigger_rule_id']])
            row = conn.execute(sql, params).fetchone()
            return dict(row) if row else {}

    def finalize_auto_trigger_risk_group(self, *, user_id: int, group_id: int) -> dict:
        """Finalize after settlement or confirmed no-send delivery transitions."""
        conn = self._execution_risk_connection()
        row = conn.execute('SELECT * FROM auto_trigger_risk_groups WHERE id=? AND user_id=?',
                           (group_id,user_id)).fetchone()
        if row is None:
            raise ValueError('整期风险组不存在或无权访问')
        self._execution_risk_owner(conn,user_id=user_id,rule_id=row['rule_id'],route_id=row['route_id'])
        if row['completed_at']:
            return dict(group_id=group_id,group_complete=True,financial_result=row['financial_result'],
                        financial_posted=False,net_cents=row['net_cents'])
        ids = _safe_json_loads_list(row['member_event_ids_json'])
        members = [dict(item) for item in conn.execute(
            'SELECT * FROM subscription_progression_events WHERE risk_group_id=? ORDER BY id',(group_id,))]
        if [event['id'] for event in members] != ids:
            raise ValueError('整期风险组成员关系损坏')
        if any(not self._cycle_event_terminal(conn,event) or
               event['status']=='settled' and event['risk_accounted_version']!=2 for event in members):
            return dict(group_id=group_id,group_complete=False,financial_result='',financial_posted=False)
        settled = [event for event in members if event['status']=='settled']
        net = sum(self._risk_money_cents(event['net_delta']) for event in settled)
        result = 'hit' if net>0 else 'miss' if net<0 else 'refund' if settled else 'void'
        now = _utc_now_iso()
        if settled:
            days = {event['accounting_stat_date'] for event in settled}
            if len(days)!=1 or row['accounting_stat_date'] not in days:
                raise ValueError('整期风险组结算日期不一致')
            self._add_execution_risk_day(conn,event=settled[0],day=row['accounting_stat_date'],
                changes={'financial_'+result+'_count':1,'financial_net_cents':net},now=now)
        conn.execute('''UPDATE auto_trigger_risk_groups SET net_cents=?,settled_event_count=?,financial_result=?,
            completed_at=?,updated_at=? WHERE id=?''',(net,len(settled),result,now,now,group_id))
        return dict(group_id=group_id,group_complete=True,financial_result=result,
                    financial_posted=bool(settled),net_cents=net)

    def get_auto_trigger_daily_stat_for_date(self, *, rule_id,user_id,stat_date,route_id=0):
        """Public history selector; low-level default getters retain the v1 ledger."""
        metadata=self.execution_contract_for_day(user_id=user_id,rule_id=rule_id,stat_date=stat_date,route_id=route_id)
        if route_id:
            stat=self.get_auto_trigger_route_daily_stat(route_id=route_id,user_id=user_id,stat_date=stat_date,
                contract_version=metadata['execution_contract_version'])
        else:
            stat=self.get_auto_trigger_rule_daily_stat(rule_id=rule_id,user_id=user_id,stat_date=stat_date,
                contract_version=metadata['execution_contract_version'])
        return dict(stat,**metadata)

    def get_auto_trigger_rule_daily_stat(self, *, rule_id: int, user_id: int, stat_date: str,
                                         contract_version: Optional[int] = None) -> Dict[str, Any]:
        if contract_version is not None:
            if type(contract_version) is not int or contract_version not in (1,2):
                raise ValueError('执行契约版本无效')
            if contract_version == 2:
                return self.get_auto_trigger_risk_day(rule_id=rule_id,user_id=user_id,stat_date=stat_date)
        row = self._fetch_one(
            """
            SELECT *
            FROM auto_trigger_rule_daily_stats
            WHERE rule_id = ? AND user_id = ? AND stat_date = ?
            LIMIT 1
            """,
            (int(rule_id), int(user_id), str(stat_date or "").strip()),
        )
        if row:
            return self._serialize_auto_trigger_rule_daily_stat_row(row)
        return {
            "id": None,
            "rule_id": int(rule_id),
            "user_id": int(user_id),
            "stat_date": str(stat_date or "").strip(),
            "profit_amount": 0.0,
            "loss_amount": 0.0,
            "net_profit": 0.0,
            "settled_event_count": 0,
            "hit_count": 0,
            "miss_count": 0,
            "refund_count": 0,
            "status": "active",
            "stopped_reason": "",
            "stopped_at": None,
            "created_at": None,
            "updated_at": None,
        }

    def get_auto_trigger_route_daily_stat(self, *, route_id: int, user_id: int, stat_date: str,
                                          contract_version: Optional[int] = None) -> Dict[str, Any]:
        route = self.get_auto_trigger_rule_route(int(route_id))
        rule_id = int(route["rule_id"]) if route else 0
        if contract_version is not None:
            if type(contract_version) is not int or contract_version not in (1,2):
                raise ValueError('执行契约版本无效')
            if contract_version == 2:
                return self.get_auto_trigger_risk_day(rule_id=rule_id,user_id=user_id,route_id=route_id,stat_date=stat_date)
        row = self._fetch_one(
            """
            SELECT *
            FROM auto_trigger_route_daily_stats
            WHERE route_id = ? AND user_id = ? AND stat_date = ?
            LIMIT 1
            """,
            (int(route_id), int(user_id), str(stat_date or "").strip()),
        )
        if row:
            return self._serialize_auto_trigger_route_daily_stat_row(row)
        return {
            "id": None,
            "route_id": int(route_id),
            "rule_id": rule_id,
            "user_id": int(user_id),
            "stat_date": str(stat_date or "").strip(),
            "profit_amount": 0.0,
            "loss_amount": 0.0,
            "net_profit": 0.0,
            "settled_event_count": 0,
            "hit_count": 0,
            "miss_count": 0,
            "refund_count": 0,
            "status": "active",
            "stopped_reason": "",
            "stopped_at": None,
            "created_at": None,
            "updated_at": None,
        }

    def get_auto_trigger_route_progression_state(self, *, route_id: int, subscription_id: int, user_id: int) -> Dict[str, Any]:
        route = self.get_auto_trigger_rule_route(int(route_id))
        rule_id = int(route["rule_id"]) if route else 0
        row = self._fetch_one(
            """
            SELECT *
            FROM auto_trigger_route_progression_state
            WHERE route_id = ? AND subscription_id = ? AND user_id = ?
            LIMIT 1
            """,
            (int(route_id), int(subscription_id), int(user_id)),
        )
        if row:
            return self._serialize_auto_trigger_route_progression_state_row(row)
        return {
            "id": None,
            "route_id": int(route_id),
            "rule_id": rule_id,
            "subscription_id": int(subscription_id),
            "user_id": int(user_id),
            "current_step": 1,
            "last_signal_id": None,
            "last_issue_no": "",
            "last_result_type": "",
            "updated_at": None,
        }

    def auto_trigger_route_has_open_run(self, *, route_id: int, subscription_id: int, user_id: int) -> Dict[str, Any]:
        self.expire_due_jobs()
        row = self._fetch_one(
            """
            SELECT
                (SELECT COUNT(1)
                 FROM subscription_progression_events
                 WHERE subscription_id = ?
                   AND user_id = ?
                   AND auto_trigger_route_id = ?
                   AND status IN ('pending', 'placed')
                   AND NOT EXISTS (SELECT 1 FROM auto_trigger_cycle_archives a
                     WHERE a.rule_run_id=subscription_progression_events.auto_trigger_rule_run_id
                       AND a.route_id=COALESCE(subscription_progression_events.auto_trigger_route_id,0)
                       AND a.user_id=subscription_progression_events.user_id)) AS open_event_count,
                (SELECT COUNT(1)
                 FROM execution_jobs
                 WHERE subscription_id = ?
                   AND user_id = ?
                   AND auto_trigger_route_id = ?
                   AND status = 'pending') AS pending_job_count
            """,
            (
                int(subscription_id), int(user_id), int(route_id),
                int(subscription_id), int(user_id), int(route_id),
            ),
        ) or {}
        open_event_count = int(row.get("open_event_count") or 0)
        pending_job_count = int(row.get("pending_job_count") or 0)
        return {
            "has_open_run": open_event_count > 0 or pending_job_count > 0,
            "open_event_count": open_event_count,
            "pending_job_count": pending_job_count,
        }

    def get_auto_trigger_rule_run(self, rule_run_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            "SELECT * FROM auto_trigger_rule_runs WHERE id = ? LIMIT 1",
            (int(rule_run_id),),
        )
        return self._serialize_auto_trigger_rule_run_row(row) if row else None

    def get_auto_trigger_rule_run_for_subscription_date(
        self, *, rule_id: int, subscription_id: int, stat_date: str, window_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """按日取规则轮次；window_id 为 None 时返回当日最新一条（不区分窗口）。"""
        sql = """
            SELECT * FROM auto_trigger_rule_runs
            WHERE rule_id = ? AND subscription_id = ? AND stat_date = ?
        """
        params: list[Any] = [int(rule_id), int(subscription_id), str(stat_date or "").strip()]
        if window_id is not None:
            sql += " AND window_id = ?"
            params.append(str(window_id))
        sql += " ORDER BY id DESC LIMIT 1"
        row = self._fetch_one(sql, tuple(params))
        return self._serialize_auto_trigger_rule_run_row(row) if row else None

    def list_auto_trigger_rule_runs_for_subscription_date(
        self, *, rule_id: int, subscription_id: int, stat_date: str
    ) -> list[Dict[str, Any]]:
        rows = self._fetch_all(
            """
            SELECT * FROM auto_trigger_rule_runs
            WHERE rule_id = ? AND subscription_id = ? AND stat_date = ?
            ORDER BY id ASC
            """,
            (int(rule_id), int(subscription_id), str(stat_date or "").strip()),
        )
        return [self._serialize_auto_trigger_rule_run_row(dict(row)) for row in rows]

    def reopen_manual_stopped_rule_runs_for_subscription_date(
        self, *, subscription_id: int, user_id: int, stat_date: str
    ) -> list[int]:
        """把当天因手动停轮而停止的轮次移出窗口槽位，返回涉及的规则 id。

        定时窗口对（规则 + 订阅 + 日期 + 窗口 id）当天只开一轮；而领取今日开轮的 SQL 只允许
        复用「没有任何历史」的 blocked 空占位（有投注事件或运行轮的轮次永远不可能被复用）。
        所以这里把旧轮次的 window_id 改成唯一的历史标记：既保留它的流水与审计，又把当期
        窗口槽位空出来，让「开始新一轮」后窗口评估能插入一条全新的轮次。
        风控停轮（止盈/止损/命中率熔断）与玩法收工（cycle_*）都不在这里处理。
        """
        normalized_stat_date = str(stat_date or "").strip()
        if not normalized_stat_date:
            return []
        now = _utc_now_iso()
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT id, rule_id, window_id FROM auto_trigger_rule_runs
                WHERE subscription_id = ? AND user_id = ? AND stat_date = ?
                  AND status = 'stopped'
                  AND (stop_reason = '' OR stop_reason = 'manual_stop')
                """,
                (int(subscription_id), int(user_id), normalized_stat_date),
            ).fetchall()
            if not rows:
                return []
            for row in rows:
                run_id = int(row["id"])
                conn.execute(
                    "UPDATE auto_trigger_rule_runs SET window_id = ?, updated_at = ? WHERE id = ?",
                    ("%s#reopened-%d" % (str(row["window_id"] or "nowindow"), run_id), now, run_id),
                )
            return sorted({int(row["rule_id"]) for row in rows})

    def list_auto_trigger_rule_runs_stopped_for_subscription(
        self, *, subscription_id: int, user_id: int, stat_date: str
    ) -> list[Dict[str, Any]]:
        """当日该订阅下被停掉的规则轮次（去重到规则），供手动开始新一轮时判断解封哪些规则日。"""
        rows = self._fetch_all(
            """
            SELECT rule_id, stop_reason, MAX(id) AS run_id
            FROM auto_trigger_rule_runs
            WHERE subscription_id = ? AND user_id = ? AND stat_date = ? AND status = 'stopped'
            GROUP BY rule_id, stop_reason
            ORDER BY rule_id ASC
            """,
            (int(subscription_id), int(user_id), str(stat_date or "").strip()),
        )
        return [
            {"rule_id": int(row["rule_id"]), "stop_reason": str(row["stop_reason"] or ""), "run_id": int(row["run_id"])}
            for row in rows
        ]

    def get_latest_auto_trigger_rule_run_for_subscription(self, *, subscription_id: int, user_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            """
            SELECT *
            FROM auto_trigger_rule_runs
            WHERE subscription_id = ? AND user_id = ?
            ORDER BY CASE WHEN status = 'active' THEN 0 WHEN status = 'stopped' THEN 1 ELSE 2 END, id DESC
            LIMIT 1
            """,
            (int(subscription_id), int(user_id)),
        )
        return self._serialize_auto_trigger_rule_run_row(row) if row else None

    def get_subscription_runtime_rule_run(self, *, subscription_id: int, user_id: int) -> Optional[Dict[str, Any]]:
        """保留当前旧直派轮的明确规则归属，停用/增添路由也不能变成手动单。

        是否允许继续派单由业务层按规则及run状态判断；这里不能隐藏已有owner，
        否则调用者会将“规则已停用”误判成“没有自动归属”。
        """
        row = self._fetch_one(
            """
            SELECT rr.* FROM subscription_runtime_runs runtime
            JOIN auto_trigger_rule_runs rr ON rr.id = runtime.auto_trigger_rule_run_id
            JOIN auto_trigger_rules rule ON rule.id = rr.rule_id AND rule.user_id = runtime.user_id
            WHERE runtime.subscription_id = ? AND runtime.user_id = ? AND runtime.status = 'active'
              AND rr.subscription_id = runtime.subscription_id AND rr.user_id = runtime.user_id
            ORDER BY runtime.id DESC LIMIT 1
            """,
            (int(subscription_id), int(user_id)),
        )
        return self._serialize_auto_trigger_rule_run_row(row) if row else None

    def get_latest_auto_trigger_rule_run_for_rule_subscription(
        self, *, rule_id: int, subscription_id: int, user_id: int
    ) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            """
            SELECT * FROM auto_trigger_rule_runs
            WHERE rule_id = ? AND subscription_id = ? AND user_id = ? AND status <> 'blocked'
            ORDER BY CASE WHEN status = 'active' THEN 0 ELSE 1 END, stat_date DESC, id DESC
            LIMIT 1
            """,
            (int(rule_id), int(subscription_id), int(user_id)),
        )
        return self._serialize_auto_trigger_rule_run_row(row) if row else None

    def get_active_auto_trigger_route_subscription_runtime_run(
        self,
        *,
        route_id: int,
        subscription_id: int,
        user_id: int,
    ) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            self._reconcile_route_subscription_runtime_run_closure(
                conn,
                route_id=int(route_id),
                subscription_id=int(subscription_id),
                user_id=int(user_id),
            )
            row = conn.execute(
                """
                SELECT *
                FROM auto_trigger_route_subscription_runtime_runs
                WHERE route_id = ? AND subscription_id = ? AND user_id = ? AND status = 'active'
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(route_id), int(subscription_id), int(user_id)),
            ).fetchone()
        return self._serialize_subscription_runtime_run_row(dict(row)) if row else None

    def get_latest_chase_round(self, *, route_id: int, subscription_id: int, user_id: int) -> dict:
        return self._fetch_one("""
            SELECT r.id,r.status,r.started_issue_no,r.last_issue_no,r.end_reason
            FROM auto_trigger_route_subscription_runtime_runs r
            JOIN subscription_progression_events e ON e.id=(
                SELECT first.id FROM subscription_progression_events first
                WHERE first.auto_trigger_route_id=r.route_id AND first.subscription_id=r.subscription_id
                  AND first.auto_trigger_runtime_run_id=r.id ORDER BY first.id LIMIT 1)
            WHERE r.route_id=? AND r.subscription_id=? AND r.user_id=?
              AND json_type(e.execution_snapshot_json,'$.chase')='object'
            ORDER BY r.id DESC LIMIT 1
            """, (route_id, subscription_id, user_id)) or {}

    def stop_chase_for_execution_limit(self, *, user_id, rule_id, subscription_id, route_id,
                                       rule_run_id, issue_no, reason):
        result = self.stop_auto_trigger_route_round_runtime(
            user_id=user_id, rule_id=rule_id, subscription_id=subscription_id, route_id=route_id,
            rule_run_id=rule_run_id, end_reason=reason)
        conn = self._execution_risk_connection()
        if result['closed']:
            conn.execute('UPDATE auto_trigger_route_subscription_runtime_runs SET last_issue_no=? WHERE id=?',
                         (issue_no, result['runtime_run_id']))
        if reason in ('insufficient_base','insufficient_next_stake'):
            conn.execute("""UPDATE auto_trigger_route_subscription_financial_state
                SET threshold_status='chase_exhausted', stopped_reason=?, updated_at=?
                WHERE route_id=? AND subscription_id=? AND user_id=?""",
                (reason,_utc_now_iso(),route_id,subscription_id,user_id))
        self._close_orphaned_auto_trigger_rule_runs(conn,rule_id=rule_id,user_id=user_id,
                                                  subscription_id=subscription_id)

    def ensure_auto_trigger_rule_run(
        self,
        *,
        rule_id: int,
        user_id: int,
        subscription_id: int,
        stat_date: str,
        started_issue_no: str = "",
        window_id: str = "",
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        normalized_window_id = str(window_id or "").strip()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO auto_trigger_rule_runs(
                    rule_id, user_id, subscription_id, stat_date, window_id, started_issue_no,
                    status, started_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'active', ?, ?, ?)
                ON CONFLICT(rule_id, subscription_id, stat_date, window_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    started_issue_no = CASE
                        WHEN auto_trigger_rule_runs.started_issue_no = '' THEN excluded.started_issue_no
                        ELSE auto_trigger_rule_runs.started_issue_no
                    END,
                    status = CASE
                        WHEN auto_trigger_rule_runs.status = 'closed' THEN 'active'
                        ELSE auto_trigger_rule_runs.status
                    END,
                    stopped_at = CASE WHEN auto_trigger_rule_runs.status = 'closed' THEN NULL ELSE auto_trigger_rule_runs.stopped_at END,
                    stop_reason = CASE WHEN auto_trigger_rule_runs.status = 'closed' THEN '' ELSE auto_trigger_rule_runs.stop_reason END,
                    updated_at = excluded.updated_at
                """,
                (
                    int(rule_id),
                    int(user_id),
                    int(subscription_id),
                    str(stat_date or "").strip(),
                    normalized_window_id,
                    str(started_issue_no or ""),
                    now,
                    now,
                    now,
                ),
            )
        row = self._fetch_one(
            """
            SELECT *
            FROM auto_trigger_rule_runs
            WHERE rule_id = ? AND subscription_id = ? AND stat_date = ? AND window_id = ?
            LIMIT 1
            """,
            (int(rule_id), int(subscription_id), str(stat_date or "").strip(), normalized_window_id),
        )
        return self._serialize_auto_trigger_rule_run_row(row) if row else {}

    def claim_auto_trigger_daily_start(
        self,
        *,
        rule_id: int,
        user_id: int,
        subscription_id: int,
        stat_date: str,
        started_issue_no: str = "",
        window_id: str = "",
    ) -> Dict[str, Any]:
        """原子领取“当日该窗口”的开轮额度；旧版跨日空占位仅在无关联轮次/投注事件时转换复用。"""
        now = _utc_now_iso()
        normalized_date = str(stat_date or "").strip()
        normalized_window_id = str(window_id or "").strip()
        with self._connect() as conn:
            if normalized_window_id:
                # 旧版本留下的 blocked 空占位（window_id=''）不代表已启动；把它转换成
                # 当前窗口的认领行，避免迁移后残留一条永远不会被复用的占位。
                converted = conn.execute(
                    """
                    UPDATE auto_trigger_rule_runs
                    SET window_id = ?,
                        started_issue_no = ?,
                        status = 'active',
                        stop_reason = '',
                        started_at = ?,
                        stopped_at = NULL,
                        updated_at = ?
                    WHERE rule_id = ? AND user_id = ? AND subscription_id = ? AND stat_date = ?
                      AND window_id = ''
                      AND status = 'blocked'
                      AND started_issue_no = ''
                      AND NOT EXISTS (
                          SELECT 1 FROM auto_trigger_rule_runs claimed
                          WHERE claimed.rule_id = auto_trigger_rule_runs.rule_id
                            AND claimed.subscription_id = auto_trigger_rule_runs.subscription_id
                            AND claimed.stat_date = auto_trigger_rule_runs.stat_date
                            AND claimed.window_id = ?
                            AND claimed.status <> 'blocked'
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM subscription_progression_events
                          WHERE auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM subscription_runtime_runs
                          WHERE auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM auto_trigger_route_subscription_runtime_runs
                          WHERE auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                      )
                    """,
                    (
                        normalized_window_id, str(started_issue_no or ""), now, now,
                        int(rule_id), int(user_id), int(subscription_id), normalized_date,
                        normalized_window_id,
                    ),
                )
                claimed = converted.rowcount == 1
            else:
                claimed = False
            if not claimed:
                cursor = conn.execute(
                    """
                    INSERT INTO auto_trigger_rule_runs(
                        rule_id, user_id, subscription_id, stat_date, window_id, started_issue_no,
                        status, started_at, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 'active', ?, ?, ?)
                    ON CONFLICT(rule_id, subscription_id, stat_date, window_id) DO UPDATE SET
                        started_issue_no = excluded.started_issue_no,
                        status = 'active',
                        stop_reason = '',
                        started_at = excluded.started_at,
                        stopped_at = NULL,
                        updated_at = excluded.updated_at
                    WHERE auto_trigger_rule_runs.user_id = excluded.user_id
                      AND auto_trigger_rule_runs.status = 'blocked'
                      AND auto_trigger_rule_runs.started_issue_no = ''
                      AND NOT EXISTS (
                          SELECT 1 FROM subscription_progression_events
                          WHERE auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM subscription_runtime_runs
                          WHERE auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM auto_trigger_route_subscription_runtime_runs
                          WHERE auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                      )
                    """,
                    (
                        int(rule_id), int(user_id), int(subscription_id), normalized_date,
                        normalized_window_id, str(started_issue_no or ""), now, now, now,
                    ),
                )
                claimed = cursor.rowcount == 1
        row = self._fetch_one(
            """
            SELECT * FROM auto_trigger_rule_runs
            WHERE rule_id = ? AND subscription_id = ? AND stat_date = ? AND window_id = ?
            LIMIT 1
            """,
            (int(rule_id), int(subscription_id), normalized_date, normalized_window_id),
        )
        return {
            "claimed": bool(claimed),
            "run": self._serialize_auto_trigger_rule_run_row(row) if row else {},
        }

    def release_auto_trigger_daily_start(
        self,
        *,
        rule_id: int,
        user_id: int,
        subscription_id: int,
        stat_date: str,
        window_id: str = "",
    ) -> bool:
        """Release a reservation when no dispatch was created, enabling same-window retry."""
        with self._connect() as conn:
            cursor = conn.execute(
                """
                DELETE FROM auto_trigger_rule_runs
                WHERE rule_id = ? AND user_id = ? AND subscription_id = ? AND stat_date = ?
                  AND window_id = ?
                  AND status = 'active'
                  AND NOT EXISTS (
                      SELECT 1 FROM subscription_progression_events
                      WHERE auto_trigger_rule_id = ? AND auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                  )
                """,
                (
                    int(rule_id), int(user_id), int(subscription_id), str(stat_date or "").strip(),
                    str(window_id or "").strip(),
                    int(rule_id),
                ),
            )
            return cursor.rowcount > 0

    def list_active_auto_trigger_rule_runs(
        self,
        *,
        rule_id: int,
        user_id: int,
        subscription_id: Optional[int] = None,
    ) -> list[Dict[str, Any]]:
        """列出规则当前在跑的轮次（含跨日延续到今天的那一轮）。"""
        sql = """
            SELECT *
            FROM auto_trigger_rule_runs
            WHERE rule_id = ? AND user_id = ? AND status = 'active'
        """
        params: list[Any] = [int(rule_id), int(user_id)]
        if subscription_id is not None:
            sql += " AND subscription_id = ?"
            params.append(int(subscription_id))
        sql += " ORDER BY stat_date ASC, id ASC"
        with self._connect() as conn:
            # 读之前先收口"route 轮已结束、规则轮还挂着 active"的脏轮次，避免展示与开轮额度被它们占着。
            self._close_orphaned_auto_trigger_rule_runs(
                conn,
                rule_id=int(rule_id),
                user_id=int(user_id),
                subscription_id=subscription_id,
            )
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [self._serialize_auto_trigger_rule_run_row(dict(row)) for row in rows]

    def reconcile_auto_trigger_rule_subscription_runs(
        self, *, rule_id: int, user_id: int, subscription_id: int
    ) -> None:
        """在自动触发判定前同步 route 风控收口，避免依赖页面访问触发惰性清理。"""
        with self._connect() as conn:
            route_rows = conn.execute(
                """
                SELECT id
                FROM auto_trigger_rule_routes
                WHERE rule_id = ? AND user_id = ?
                """,
                (int(rule_id), int(user_id)),
            ).fetchall()
            for row in route_rows:
                self._reconcile_route_subscription_runtime_run_closure(
                    conn,
                    route_id=int(row["id"]),
                    subscription_id=int(subscription_id),
                    user_id=int(user_id),
                )

    def stop_auto_trigger_rule_current_run(
        self,
        *,
        rule_id: int,
        user_id: int,
        subscription_id: Optional[int] = None,
        note: str = "",
    ) -> Dict[str, Any]:
        with self.transaction() as unit:
            return unit._stop_auto_trigger_rule_current_run(
                rule_id=rule_id, user_id=user_id, subscription_id=subscription_id, note=note,
            )

    def _stop_auto_trigger_rule_current_run(
        self, *, rule_id: int, user_id: int, subscription_id: Optional[int] = None, note: str = ""
    ) -> Dict[str, Any]:
        """手动结束规则在跑的轮次，但不改规则本身的启用状态。

        stop_reason 记为 manual_stop，后续定时窗口仍按“每个窗口每天最多新开一轮”判断。
        已下单待结算（placed）的单不动，留给结算流程自然收口。
        """
        rule = self.get_auto_trigger_rule(int(rule_id))
        if not rule or int(rule.get("user_id") or 0) != int(user_id):
            raise ValueError("rule_id 对应的自动触发规则不存在")
        runs = self.list_active_auto_trigger_rule_runs(
            rule_id=int(rule_id), user_id=int(user_id), subscription_id=subscription_id,
        )
        if not runs:
            return {"stopped": False, "runs": [], "cancelled_event_count": 0,
                    "expired_job_count": 0, "closed_route_run_count": 0,
                    "released_blocked_day_count": 0, "pending_settlement_count": 0}

        now = _utc_now_iso()
        stop_note = str(note or "").strip()
        cancelled_event_count = 0
        expired_job_count = 0
        closed_route_run_count = 0

        for run in runs:
            run_subscription_id = int(run["subscription_id"])
            # 停轮只关闭派单入口。余额与基线保留给旧单结算，在下一次实际开轮时重置。
            with self._connect() as conn:
                cursor = conn.execute(
                    """
                    UPDATE auto_trigger_route_subscription_runtime_runs
                    SET status = 'closed', ended_at = ?, end_reason = ?, updated_at = ?
                    WHERE rule_id = ? AND subscription_id = ? AND user_id = ? AND status = 'active'
                    """,
                    (now, MANUAL_STOP_REASON, now, int(rule_id), run_subscription_id, int(user_id)),
                )
                closed_route_run_count += max(0, cursor.rowcount)
            cancelled = self.cancel_pending_auto_trigger_rule_jobs(
                rule_id=int(rule_id),
                user_id=int(user_id),
                stat_date=str(run.get("stat_date") or ""),
                reason=MANUAL_STOP_REASON,
                subscription_id=run_subscription_id,
            )
            cancelled_event_count += int(cancelled.get("cancelled_event_count") or 0)
            expired_job_count += int(cancelled.get("expired_job_count") or 0)

        run_ids = [int(run["id"]) for run in runs]
        placeholders = ",".join(["?"] * len(run_ids))
        released_blocked_day_count = 0
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE auto_trigger_rule_runs
                SET status = 'stopped',
                    stop_reason = ?,
                    stopped_at = COALESCE(stopped_at, ?),
                    updated_at = ?
                WHERE id IN (""" + placeholders + """)
                """,
                (MANUAL_STOP_REASON, now, now, *run_ids),
            )
            for run in runs:
                # 兼容旧版跨日闸留下的空占位；只清理没有投注事件关联的 blocked 记录。
                cursor = conn.execute(
                    """
                    DELETE FROM auto_trigger_rule_runs
                    WHERE rule_id = ? AND user_id = ? AND subscription_id = ?
                      AND status = 'blocked'
                      AND stat_date > ?
                      AND NOT EXISTS (
                          SELECT 1 FROM subscription_progression_events
                          WHERE auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                      )
                    """,
                    (
                        int(rule_id), int(user_id), int(run["subscription_id"]),
                        str(run.get("stat_date") or ""),
                    ),
                )
                released_blocked_day_count += max(0, cursor.rowcount)
            pending_row = conn.execute(
                """
                SELECT COUNT(1) AS pending_settlement_count
                FROM subscription_progression_events
                WHERE auto_trigger_rule_id = ?
                  AND user_id = ?
                  AND (? IS NULL OR subscription_id = ?)
                  AND status IN ('pending', 'placed')
                """,
                (int(rule_id), int(user_id), subscription_id, subscription_id),
            ).fetchone()
        return {
            "stopped": True,
            "note": stop_note,
            "runs": self.list_active_auto_trigger_rule_runs(
                rule_id=int(rule_id), user_id=int(user_id), subscription_id=subscription_id,
            ),
            "stopped_runs": [{**run, "status": "stopped", "stop_reason": MANUAL_STOP_REASON} for run in runs],
            "cancelled_event_count": cancelled_event_count,
            "expired_job_count": expired_job_count,
            "closed_route_run_count": closed_route_run_count,
            "released_blocked_day_count": released_blocked_day_count,
            "pending_settlement_count": int(pending_row["pending_settlement_count"] or 0) if pending_row else 0,
        }

    def stop_auto_trigger_rule_day(
        self,
        *,
        rule_id: int,
        user_id: int,
        stat_date: str,
        reason: str,
    ) -> Dict[str, Any]:
        rule = self.get_auto_trigger_rule(rule_id) or {}
        if rule.get('daily_risk_control',{}).get('execution_contract_version')==2:
            with self.transaction() as unit:
                unit.stop_auto_trigger_execution_day(user_id=user_id,rule_id=rule_id,stat_date=stat_date,reason=reason)
            return self.get_auto_trigger_risk_day(user_id=user_id,rule_id=rule_id,stat_date=stat_date)
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO auto_trigger_rule_daily_stats(
                    rule_id, user_id, stat_date, status, stopped_reason, stopped_at, created_at, updated_at
                ) VALUES (?, ?, ?, 'stopped', ?, ?, ?, ?)
                ON CONFLICT(rule_id, stat_date) DO UPDATE SET
                    user_id = excluded.user_id,
                    status = 'stopped',
                    stopped_reason = CASE
                        WHEN auto_trigger_rule_daily_stats.stopped_reason = '' THEN excluded.stopped_reason
                        ELSE auto_trigger_rule_daily_stats.stopped_reason
                    END,
                    stopped_at = COALESCE(auto_trigger_rule_daily_stats.stopped_at, excluded.stopped_at),
                    updated_at = excluded.updated_at
                """,
                (int(rule_id), int(user_id), str(stat_date or "").strip(), str(reason or ""), now, now, now),
            )
            conn.execute(
                """
                UPDATE auto_trigger_rule_runs
                SET status = 'stopped',
                    stop_reason = CASE WHEN stop_reason = '' THEN ? ELSE stop_reason END,
                    stopped_at = COALESCE(stopped_at, ?),
                    updated_at = ?
                WHERE rule_id = ? AND user_id = ? AND stat_date = ? AND status = 'active'
                """,
                (str(reason or ""), now, now, int(rule_id), int(user_id), str(stat_date or "").strip()),
            )
        return self.get_auto_trigger_rule_daily_stat(rule_id=rule_id, user_id=user_id, stat_date=stat_date)

    def stop_auto_trigger_rule_day_for_cycle(
        self,
        *,
        rule_id: int,
        user_id: int,
        stat_date: str,
        reason: str,
    ) -> Dict[str, Any]:
        """过关玩法达标 / 爆仓收工：写规则当日 stopped，并复用日风控的收口逻辑关掉当日轮次。

        与 ``stop_auto_trigger_rule_day`` 的区别：原因来自玩法（cycle_target_hit /
        cycle_balance_depleted），并且要把当日规则轮次与路由运行轮一起收口，
        否则规则日虽然停了，页面上仍然是"在跑"状态。
        """
        rule = self.get_auto_trigger_rule(rule_id) or {}
        if rule.get('daily_risk_control',{}).get('execution_contract_version')==2:
            return self.stop_auto_trigger_rule_day(user_id=user_id,rule_id=rule_id,stat_date=stat_date,reason=reason)
        normalized_stat_date = str(stat_date or "").strip()
        if not normalized_stat_date:
            raise ValueError("stat_date 不能为空")
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO auto_trigger_rule_daily_stats(
                    rule_id, user_id, stat_date, status, stopped_reason, stopped_at, created_at, updated_at
                ) VALUES (?, ?, ?, 'stopped', ?, ?, ?, ?)
                ON CONFLICT(rule_id, stat_date) DO UPDATE SET
                    user_id = excluded.user_id,
                    status = 'stopped',
                    stopped_reason = CASE
                        WHEN auto_trigger_rule_daily_stats.stopped_reason = '' THEN excluded.stopped_reason
                        ELSE auto_trigger_rule_daily_stats.stopped_reason
                    END,
                    stopped_at = COALESCE(auto_trigger_rule_daily_stats.stopped_at, excluded.stopped_at),
                    updated_at = excluded.updated_at
                """,
                (int(rule_id), int(user_id), normalized_stat_date, str(reason or ""), now, now, now),
            )
            # 传一个已停止的账本快照给日风控收口：它走 stopped 分支，用玩法给的原因
            # 关闭当日规则轮次与路由运行轮（不做 pending job 取消，本周期单据都已结算）。
            rule_stat = {"status": "stopped", "stopped_reason": str(reason or "")}
            result = self._apply_auto_trigger_rule_daily_risk(
                conn,
                rule_id=int(rule_id),
                user_id=int(user_id),
                stat_date=normalized_stat_date,
                rule_stat=rule_stat,
                updated_at=now,
            )
        return result

    def resume_auto_trigger_cycle_day_scope(self, *, rule_id: int, user_id: int,
                                            subscription_id: int, stat_date: str) -> dict:
        """把旧整规则/路由的过关收工转为每方案收工，只恢复明确选中的方案。

        仅迁移 cycle_* 收工门禁，日风控/人工风控不会通过此方法解除。
        历史run、下注账本、启动次数保持原值；新轮由之后的条件触发新claim。
        """
        cycle_reasons = {'cycle_target_hit', 'cycle_balance_depleted'}
        with self.transaction() as unit:
            raw_rule, _ = unit._validate_auto_cycle_owner(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id)
            rule_policy = _safe_json_loads(raw_rule.get('cycle_policy_json'))
            if rule_policy.get('mode') != 'rule':
                raise ValueError('请先将过关轮次设置改为由本规则控制')
            v2=_safe_json_loads(raw_rule.get('daily_risk_control_json')).get('execution_contract_version')==2
            rule_table='auto_trigger_risk_days' if v2 else 'auto_trigger_rule_daily_stats'
            route_table='auto_trigger_risk_days' if v2 else 'auto_trigger_route_daily_stats'
            rule_filter=' AND contract_version=2 AND route_id=0' if v2 else ''
            route_filter=' AND contract_version=2 AND route_id>0' if v2 else ''
            rule_day = unit.get_auto_trigger_rule_daily_stat(rule_id=rule_id,user_id=user_id,stat_date=stat_date,
                **({'contract_version':2} if v2 else {}))
            rule_stopped = rule_day.get('status') == 'stopped'
            if rule_stopped and rule_day.get('stopped_reason') not in cycle_reasons:
                raise ValueError('规则当日风控尚未解除')
            selected_session = unit.get_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id) or {}
            route_ids = set(selected_session.get('participating_route_ids') or [])
            with unit._connect() as conn:
                route_days = [dict(row) for row in conn.execute('SELECT * FROM '+route_table+
                    " WHERE rule_id=? AND user_id=? AND stat_date=? AND status='stopped'"+route_filter,
                    (int(rule_id),int(user_id),str(stat_date)))]
                if any(row['route_id'] in route_ids and row['stopped_reason'] not in cycle_reasons for row in route_days):
                    raise ValueError('投递路由当日风控尚未解除')
                clearing_routes = {int(row['route_id']) for row in route_days
                    if row['stopped_reason'] in cycle_reasons and (rule_stopped or int(row['route_id']) in route_ids)}
                has_global_cycle_stop = rule_stopped or bool(clearing_routes)
                protected = []
                if has_global_cycle_stop:
                    # 旧route可被多个方案引用，先冻结所有同rule受影响的过关归属；
                    # 即使它尚未建session，也不能因为另一方案显式恢复而突然可启动。
                    subs = conn.execute('SELECT * FROM user_subscriptions WHERE user_id=?',(int(user_id),)).fetchall()
                    selected_ids = set(int(value) for value in _safe_json_loads_list(raw_rule.get('subscription_ids_json')))
                    for raw_sub in subs:
                        sub_id = int(raw_sub['id'])
                        if sub_id == int(subscription_id):
                            continue
                        other = unit.get_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=sub_id,user_id=user_id) or {}
                        if raw_rule.get('scope_mode') == 'selected_subscriptions' and sub_id not in selected_ids and not other:
                            continue
                        strategy = upgrade_subscription_strategy(_safe_json_loads(raw_sub['strategy_json']))
                        if (strategy.get('staking_policy') or {}).get('mode') != 'win_streak_roll' and not other:
                            continue
                        if other.get('status') == 'blocked':
                            continue
                        unit.upsert_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=sub_id,user_id=user_id,values={
                            'status':'day_closed','start_stat_date':str(stat_date),
                            'stop_reason':str(rule_day.get('stopped_reason') or 'cycle_day_closed'),
                            **({'blocked_stat_date':str(stat_date),'stop_scope':'rule'} if v2 else {}),
                        })
                        protected.append(sub_id)
                    if rule_stopped:
                        conn.execute('UPDATE '+rule_table+''' SET status='active',stopped_reason='',stopped_at=NULL,updated_at=?
                            WHERE rule_id=? AND user_id=? AND stat_date=? AND status='stopped'
                              AND stopped_reason IN ('cycle_target_hit','cycle_balance_depleted')'''+rule_filter,
                            (_utc_now_iso(),int(rule_id),int(user_id),str(stat_date)))
                    if clearing_routes:
                        placeholders = ','.join('?' for _ in clearing_routes)
                        conn.execute('UPDATE '+route_table+''' SET status='active',stopped_reason='',stopped_at=NULL,updated_at=?
                            WHERE rule_id=? AND user_id=? AND stat_date=? AND route_id IN (%s)
                              AND stopped_reason IN ('cycle_target_hit','cycle_balance_depleted')''' % placeholders+route_filter,
                            (_utc_now_iso(),int(rule_id),int(user_id),str(stat_date),*sorted(clearing_routes)))
                unit.upsert_auto_trigger_cycle_session(rule_id=rule_id,subscription_id=subscription_id,user_id=user_id,values={
                    'status':'waiting','active_run_id':None,'stop_reason':'',
                })
            return {'resumed': True, 'protected_subscription_ids': protected,
                    'cleared_route_ids': sorted(clearing_routes), 'rule_day_cleared': rule_stopped}

    def _resume_execution_days(self, *, user_id, rule_id, stat_date, route_id=None):
        with self.transaction() as unit:
            conn=unit._execution_risk_connection()
            raw=unit._execution_risk_owner(conn,user_id=user_id,rule_id=rule_id,route_id=int(route_id or 0))
            control=_safe_json_loads(raw['daily_risk_control_json'])
            day=unit._execution_risk_date(stat_date)
            where=' AND route_id=?' if route_id is not None else ''
            args=[user_id,rule_id,day]+([route_id] if route_id is not None else [])
            rows=conn.execute("SELECT * FROM auto_trigger_risk_days WHERE user_id=? AND rule_id=? AND stat_date=? AND contract_version=2 AND status='stopped'"+where,args).fetchall()
            for row in rows:
                limits=control
                if row['route_id']:
                    route=conn.execute('SELECT * FROM auto_trigger_rule_routes WHERE id=?',(row['route_id'],)).fetchone()
                    limits=(_safe_json_loads(route['route_risk_control_json']) if route['route_risk_mode']=='override'
                            else {'enabled':False} if route['route_risk_mode']=='disabled' else control)
                reason=daily_stop_reason(limits,net_cents=row['financial_net_cents'],hit_count=row['hit_count'],miss_count=row['miss_count'],
                    financial_hit_count=row['financial_hit_count'],financial_miss_count=row['financial_miss_count'],
                    settled_count=row['financial_hit_count']+row['financial_miss_count']+row['financial_refund_count'])
                if row['stopped_reason'].startswith('cycle_') or reason:
                    raise ValueError('当前当日风控条件仍触发，不能恢复')
            conn.execute("UPDATE auto_trigger_risk_days SET status='active',stopped_reason='',stopped_at=NULL,cause_event_id=NULL,revision=revision+1,updated_at=? WHERE user_id=? AND rule_id=? AND stat_date=? AND contract_version=2 AND status='stopped'"+where,[_utc_now_iso(),*args])
            return unit.get_auto_trigger_risk_day(user_id=user_id,rule_id=rule_id,route_id=int(route_id or 0),stat_date=day)

    def resume_auto_trigger_rule_day(
        self,
        *,
        rule_id: int,
        user_id: int,
        stat_date: str,
    ) -> Dict[str, Any]:
        """恢复规则当日触发：规则日统计、规则轮次与路由日统计一起解除停止。

        触发评估要求规则级和路由级当日统计都不处于 stopped 才会开新一轮，
        因此恢复必须覆盖两层，否则规则当天仍然无法继续。幂等：非 stopped 的行不动。
        """
        rule=self.get_auto_trigger_rule(rule_id) or {}
        if rule.get('daily_risk_control',{}).get('execution_contract_version')==2:
            return self._resume_execution_days(user_id=user_id,rule_id=rule_id,stat_date=stat_date)
        now = _utc_now_iso()
        normalized_stat_date = str(stat_date or "").strip()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE auto_trigger_rule_daily_stats
                SET status = 'active',
                    stopped_reason = '',
                    stopped_at = NULL,
                    updated_at = ?
                WHERE rule_id = ? AND user_id = ? AND stat_date = ? AND status = 'stopped'
                """,
                (now, int(rule_id), int(user_id), normalized_stat_date),
            )
            conn.execute(
                """
                UPDATE auto_trigger_rule_runs
                SET status = 'active',
                    stop_reason = '',
                    stopped_at = NULL,
                    updated_at = ?
                WHERE rule_id = ? AND user_id = ? AND stat_date = ? AND status = 'stopped'
                """,
                (now, int(rule_id), int(user_id), normalized_stat_date),
            )
            conn.execute(
                """
                UPDATE auto_trigger_route_daily_stats
                SET status = 'active',
                    stopped_reason = '',
                    stopped_at = NULL,
                    updated_at = ?
                WHERE rule_id = ? AND user_id = ? AND stat_date = ? AND status = 'stopped'
                """,
                (now, int(rule_id), int(user_id), normalized_stat_date),
            )
        return self.get_auto_trigger_rule_daily_stat(rule_id=rule_id, user_id=user_id, stat_date=normalized_stat_date)

    def upsert_auto_trigger_rule_daily_stat(
        self,
        conn: sqlite3.Connection,
        *,
        rule_id: int,
        user_id: int,
        stat_date: str,
        profit_delta: float,
        loss_delta: float,
        net_delta: float,
        result_type: str,
        updated_at: str,
    ) -> Dict[str, Any]:
        hit_count = 1 if result_type == "hit" else 0
        miss_count = 1 if result_type == "miss" else 0
        refund_count = 1 if result_type == "refund" else 0
        conn.execute(
            """
            INSERT INTO auto_trigger_rule_daily_stats(
                rule_id, user_id, stat_date,
                profit_amount, loss_amount, net_profit,
                settled_event_count, hit_count, miss_count, refund_count,
                status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?)
            ON CONFLICT(rule_id, stat_date) DO UPDATE SET
                user_id = excluded.user_id,
                profit_amount = ROUND(auto_trigger_rule_daily_stats.profit_amount + excluded.profit_amount, 2),
                loss_amount = ROUND(auto_trigger_rule_daily_stats.loss_amount + excluded.loss_amount, 2),
                net_profit = ROUND(auto_trigger_rule_daily_stats.net_profit + excluded.net_profit, 2),
                settled_event_count = auto_trigger_rule_daily_stats.settled_event_count + excluded.settled_event_count,
                hit_count = auto_trigger_rule_daily_stats.hit_count + excluded.hit_count,
                miss_count = auto_trigger_rule_daily_stats.miss_count + excluded.miss_count,
                refund_count = auto_trigger_rule_daily_stats.refund_count + excluded.refund_count,
                updated_at = excluded.updated_at
            """,
            (
                int(rule_id),
                int(user_id),
                str(stat_date or "").strip(),
                _round_money(profit_delta),
                _round_money(loss_delta),
                _round_money(net_delta),
                1,
                hit_count,
                miss_count,
                refund_count,
                updated_at,
                updated_at,
            ),
        )
        row = conn.execute(
            """
            SELECT *
            FROM auto_trigger_rule_daily_stats
            WHERE rule_id = ? AND user_id = ? AND stat_date = ?
            LIMIT 1
            """,
            (int(rule_id), int(user_id), str(stat_date or "").strip()),
        ).fetchone()
        return self._serialize_auto_trigger_rule_daily_stat_row(dict(row)) if row else {}

    def _apply_auto_trigger_rule_daily_risk(
        self,
        conn: sqlite3.Connection,
        *,
        rule_id: int,
        user_id: int,
        stat_date: str,
        rule_stat: Dict[str, Any],
        updated_at: str,
    ) -> Dict[str, Any]:
        rule_row = conn.execute(
            "SELECT daily_risk_control_json FROM auto_trigger_rules WHERE id = ? AND user_id = ? LIMIT 1",
            (int(rule_id), int(user_id)),
        ).fetchone()
        daily_risk_control = _safe_json_loads(rule_row["daily_risk_control_json"]) if rule_row else {}
        stop_reason = ""
        if str(rule_stat.get("status") or "") == "stopped":
            stop_reason = str(rule_stat.get("stopped_reason") or "daily_risk_stopped")
        elif bool(daily_risk_control.get("enabled")):
            profit_target = _round_money(daily_risk_control.get("profit_target"))
            loss_limit = _round_money(daily_risk_control.get("loss_limit"))
            current_rule_net = _round_money(rule_stat.get("net_profit"))
            if profit_target > 0 and current_rule_net >= profit_target:
                stop_reason = "profit_target_hit"
            elif loss_limit > 0 and current_rule_net <= -loss_limit:
                stop_reason = "loss_limit_hit"
            if not stop_reason:
                financial_counts = {}
                gate = daily_risk_control.get('hit_rate_gate') or {}
                if gate.get('basis') == 'financial':
                    financial_counts = self._auto_trigger_financial_counts(
                        conn, user_id=user_id, rule_id=rule_id, stat_date=stat_date,
                        stat_date_basis=daily_risk_control.get('stat_date_basis', 'trigger'))
                stop_reason = hit_rate_gate_stop_reason(
                    daily_risk_control,
                    hit_count=rule_stat.get("hit_count"),
                    miss_count=rule_stat.get("miss_count"),
                    financial_hit_count=financial_counts.get('financial_hit_count'),
                    financial_miss_count=financial_counts.get('financial_miss_count'),
                )
        if stop_reason:
            conn.execute(
                """
                UPDATE auto_trigger_rule_daily_stats
                SET status = 'stopped',
                    stopped_reason = ?,
                    stopped_at = COALESCE(stopped_at, ?),
                    updated_at = ?
                WHERE rule_id = ? AND user_id = ? AND stat_date = ?
                """,
                (stop_reason, updated_at, updated_at, int(rule_id), int(user_id), str(stat_date or "").strip()),
            )
            conn.execute(
                """
                UPDATE auto_trigger_route_subscription_runtime_runs AS runtime
                SET status = 'closed', ended_at = COALESCE(ended_at, ?),
                    end_reason = CASE WHEN end_reason = '' THEN ? ELSE end_reason END, updated_at = ?
                WHERE rule_id = ? AND user_id = ? AND status = 'active'
                  AND (
                    auto_trigger_rule_run_id IN (
                        SELECT id FROM auto_trigger_rule_runs
                        WHERE rule_id = ? AND user_id = ? AND stat_date = ?
                    )
                    OR EXISTS (
                        SELECT 1 FROM subscription_progression_events event
                        WHERE event.auto_trigger_rule_id = runtime.rule_id
                          AND event.auto_trigger_route_id = runtime.route_id
                          AND event.subscription_id = runtime.subscription_id
                          AND event.user_id = runtime.user_id AND event.auto_trigger_stat_date = ?
                          AND (event.auto_trigger_runtime_run_id = runtime.id OR (
                              event.auto_trigger_runtime_run_id IS NULL AND event.created_at >= runtime.started_at
                          ))
                    )
                  )
                """,
                (updated_at, stop_reason, updated_at, int(rule_id), int(user_id),
                 int(rule_id), int(user_id), str(stat_date or "").strip(), str(stat_date or "").strip()),
            )
            conn.execute(
                """
                UPDATE auto_trigger_rule_runs
                SET status = 'stopped',
                    stop_reason = CASE WHEN stop_reason = '' THEN ? ELSE stop_reason END,
                    stopped_at = COALESCE(stopped_at, ?),
                    updated_at = ?
                WHERE rule_id = ? AND user_id = ? AND stat_date = ? AND status = 'active'
                """,
                (stop_reason, updated_at, updated_at, int(rule_id), int(user_id), str(stat_date or "").strip()),
            )
            return {
                "scope": "rule",
                "stopped": True,
                "reason": stop_reason,
                "rule_id": int(rule_id),
                "stat_date": str(stat_date or "").strip(),
                "cancel_pending_jobs": bool(daily_risk_control.get("cancel_pending_jobs", True)),
            }
        return {
            "scope": "rule",
            "stopped": False,
            "rule_id": int(rule_id),
            "stat_date": str(stat_date or "").strip(),
            "net_profit": _round_money(rule_stat.get("net_profit")),
        }

    def mark_auto_trigger_rule_day_stopped_if_hit_rate_low(
        self,
        *,
        rule_id: int,
        user_id: int,
        stat_date: str,
    ) -> bool:
        """触发评估前的兜底：当日账本已跌破命中率熔断但结算钩子尚未落标记时，当场收口当日。

        典型场景：当天中途才启用熔断/调低阈值，账本已不达标——按“启动前先算”的语义，
        这一轮不应再开出，同时把 stopped 落库让页面与额度判断立刻可见。
        """
        rule=self.get_auto_trigger_rule(rule_id) or {}
        if rule.get('daily_risk_control',{}).get('execution_contract_version')==2:
            return False  # v2 admission and settlement use the versioned ledger.
        with self._connect() as conn:
            rule_row = conn.execute(
                "SELECT daily_risk_control_json FROM auto_trigger_rules WHERE id = ? AND user_id = ? LIMIT 1",
                (int(rule_id), int(user_id)),
            ).fetchone()
            if not rule_row:
                return False
            daily_risk_control = _safe_json_loads(rule_row["daily_risk_control_json"])
            if not bool(daily_risk_control.get("enabled")):
                return False
            stat = self.get_auto_trigger_rule_daily_stat(
                rule_id=int(rule_id), user_id=int(user_id), stat_date=str(stat_date or "").strip(),
            )
            if str(stat.get("status") or "") == "stopped":
                return False
            financial_counts = {}
            gate = daily_risk_control.get('hit_rate_gate') or {}
            if gate.get('basis') == 'financial':
                financial_counts = self._auto_trigger_financial_counts(
                    conn, user_id=user_id, rule_id=rule_id, stat_date=stat_date,
                    stat_date_basis=daily_risk_control.get('stat_date_basis', 'trigger'))
            if not hit_rate_gate_stop_reason(
                daily_risk_control,
                hit_count=stat.get("hit_count"),
                miss_count=stat.get("miss_count"),
                financial_hit_count=financial_counts.get('financial_hit_count'),
                financial_miss_count=financial_counts.get('financial_miss_count'),
            ):
                return False
            self._apply_auto_trigger_rule_daily_risk(
                conn,
                rule_id=int(rule_id),
                user_id=int(user_id),
                stat_date=str(stat_date or "").strip(),
                rule_stat=stat,
                updated_at=_utc_now_iso(),
            )
            return True

    def mark_auto_trigger_route_day_stopped_if_hit_rate_low(
        self,
        *,
        route_id: int,
        user_id: int,
        stat_date: str,
    ) -> bool:
        """路由版触发前兜底：路由当日账本跌破熔断且未落标记时，标记停止并收口该路由活动轮。"""
        route=self.get_auto_trigger_rule_route(route_id) or {}
        rule=self.get_auto_trigger_rule(int(route.get('rule_id') or 0)) or {}
        if rule.get('daily_risk_control',{}).get('execution_contract_version')==2:
            return False  # v2 admission and settlement use the versioned ledger.
        with self._connect() as conn:
            route_row = conn.execute(
                """
                SELECT r.*, ar.daily_risk_control_json AS rule_control_json
                FROM auto_trigger_rule_routes r
                LEFT JOIN auto_trigger_rules ar ON ar.id = r.rule_id
                WHERE r.id = ? AND r.user_id = ?
                LIMIT 1
                """,
                (int(route_id), int(user_id)),
            ).fetchone()
            if not route_row:
                return False
            route = dict(route_row)
            route_mode = str(route.get("route_risk_mode") or "").strip() or "inherit_rule"
            if route_mode == "disabled":
                return False
            if route_mode == "override" and route.get("route_risk_control_json"):
                risk_control = _safe_json_loads(route.get("route_risk_control_json"))
            else:
                risk_control = _safe_json_loads(route.get("rule_control_json"))
            rule_control = _safe_json_loads(route.get("rule_control_json"))
            risk_control.setdefault('stat_date_basis', rule_control.get('stat_date_basis', 'trigger'))
            if not bool(risk_control.get("enabled")):
                return False
            stat = self.get_auto_trigger_route_daily_stat(
                route_id=int(route_id), user_id=int(user_id), stat_date=str(stat_date or "").strip(),
            )
            if str(stat.get("status") or "") == "stopped":
                return False
            financial_counts = {}
            gate = risk_control.get('hit_rate_gate') or {}
            if gate.get('basis') == 'financial':
                financial_counts = self._auto_trigger_financial_counts(
                    conn, user_id=user_id, rule_id=int(route['rule_id']), stat_date=stat_date,
                    route_id=route_id, stat_date_basis=risk_control.get('stat_date_basis', 'trigger'))
            if not hit_rate_gate_stop_reason(
                risk_control,
                hit_count=stat.get("hit_count"),
                miss_count=stat.get("miss_count"),
                financial_hit_count=financial_counts.get('financial_hit_count'),
                financial_miss_count=financial_counts.get('financial_miss_count'),
            ):
                return False
            now = _utc_now_iso()
            conn.execute(
                """
                UPDATE auto_trigger_route_daily_stats
                SET status = 'stopped',
                    stopped_reason = 'daily_hit_rate_low',
                    stopped_at = COALESCE(stopped_at, ?),
                    updated_at = ?
                WHERE route_id = ? AND user_id = ? AND stat_date = ?
                """,
                (now, now, int(route_id), int(user_id), str(stat_date or "").strip()),
            )
            conn.execute(
                """
                UPDATE auto_trigger_route_subscription_runtime_runs
                SET status = 'closed',
                    ended_at = COALESCE(ended_at, ?),
                    end_reason = CASE WHEN end_reason = '' THEN 'daily_hit_rate_low' ELSE end_reason END,
                    updated_at = ?
                WHERE route_id = ? AND user_id = ? AND status = 'active'
                """,
                (now, now, int(route_id), int(user_id)),
            )
            return True

    def upsert_auto_trigger_route_daily_stat(
        self,
        conn: sqlite3.Connection,
        *,
        route_id: int,
        rule_id: int,
        user_id: int,
        stat_date: str,
        profit_delta: float,
        loss_delta: float,
        net_delta: float,
        result_type: str,
        updated_at: str,
    ) -> Dict[str, Any]:
        hit_count = 1 if result_type == "hit" else 0
        miss_count = 1 if result_type == "miss" else 0
        refund_count = 1 if result_type == "refund" else 0
        conn.execute(
            """
            INSERT INTO auto_trigger_route_daily_stats(
                route_id, rule_id, user_id, stat_date,
                profit_amount, loss_amount, net_profit,
                settled_event_count, hit_count, miss_count, refund_count,
                status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?)
            ON CONFLICT(route_id, stat_date) DO UPDATE SET
                rule_id = excluded.rule_id,
                user_id = excluded.user_id,
                profit_amount = ROUND(auto_trigger_route_daily_stats.profit_amount + excluded.profit_amount, 2),
                loss_amount = ROUND(auto_trigger_route_daily_stats.loss_amount + excluded.loss_amount, 2),
                net_profit = ROUND(auto_trigger_route_daily_stats.net_profit + excluded.net_profit, 2),
                settled_event_count = auto_trigger_route_daily_stats.settled_event_count + excluded.settled_event_count,
                hit_count = auto_trigger_route_daily_stats.hit_count + excluded.hit_count,
                miss_count = auto_trigger_route_daily_stats.miss_count + excluded.miss_count,
                refund_count = auto_trigger_route_daily_stats.refund_count + excluded.refund_count,
                updated_at = excluded.updated_at
            """,
            (
                int(route_id),
                int(rule_id),
                int(user_id),
                str(stat_date or "").strip(),
                _round_money(profit_delta),
                _round_money(loss_delta),
                _round_money(net_delta),
                1,
                hit_count,
                miss_count,
                refund_count,
                updated_at,
                updated_at,
            ),
        )
        row = conn.execute(
            """
            SELECT *
            FROM auto_trigger_route_daily_stats
            WHERE route_id = ? AND user_id = ? AND stat_date = ?
            LIMIT 1
            """,
            (int(route_id), int(user_id), str(stat_date or "").strip()),
        ).fetchone()
        return self._serialize_auto_trigger_route_daily_stat_row(dict(row)) if row else {}

    def upsert_auto_trigger_route_progression_state(
        self,
        conn: sqlite3.Connection,
        *,
        route_id: int,
        rule_id: int,
        subscription_id: int,
        user_id: int,
        current_step: int,
        last_signal_id: Optional[int],
        last_issue_no: str,
        last_result_type: str,
        updated_at: str,
    ) -> Dict[str, Any]:
        conn.execute(
            """
            INSERT INTO auto_trigger_route_progression_state(
                route_id, rule_id, subscription_id, user_id,
                current_step, last_signal_id, last_issue_no, last_result_type, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(route_id, subscription_id) DO UPDATE SET
                rule_id = excluded.rule_id,
                user_id = excluded.user_id,
                current_step = excluded.current_step,
                last_signal_id = excluded.last_signal_id,
                last_issue_no = excluded.last_issue_no,
                last_result_type = excluded.last_result_type,
                updated_at = excluded.updated_at
            """,
            (
                int(route_id),
                int(rule_id),
                int(subscription_id),
                int(user_id),
                max(1, int(current_step or 1)),
                int(last_signal_id) if last_signal_id is not None else None,
                str(last_issue_no or ""),
                str(last_result_type or ""),
                updated_at,
            ),
        )
        row = conn.execute(
            """
            SELECT *
            FROM auto_trigger_route_progression_state
            WHERE route_id = ? AND subscription_id = ? AND user_id = ?
            LIMIT 1
            """,
            (int(route_id), int(subscription_id), int(user_id)),
        ).fetchone()
        return self._serialize_auto_trigger_route_progression_state_row(dict(row)) if row else {}

    def stop_auto_trigger_route_day(
        self,
        *,
        route_id: int,
        user_id: int,
        stat_date: str,
        reason: str,
    ) -> Dict[str, Any]:
        route = self.get_auto_trigger_rule_route(int(route_id))
        if not route or int(route.get("user_id") or 0) != int(user_id):
            raise ValueError("route_id 对应的自动触发路由不存在")
        route = self.get_auto_trigger_rule_route(route_id) or {}
        rule = self.get_auto_trigger_rule(int(route.get('rule_id') or 0)) or {}
        if rule.get('daily_risk_control',{}).get('execution_contract_version')==2:
            with self.transaction() as unit:
                unit.stop_auto_trigger_execution_day(user_id=user_id,rule_id=rule['id'],route_id=route_id,stat_date=stat_date,reason=reason)
            return self.get_auto_trigger_risk_day(user_id=user_id,rule_id=rule['id'],route_id=route_id,stat_date=stat_date)
        now = _utc_now_iso()
        normalized_stat_date = str(stat_date or "").strip()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO auto_trigger_route_daily_stats(
                    route_id, rule_id, user_id, stat_date, status,
                    stopped_reason, stopped_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'stopped', ?, ?, ?, ?)
                ON CONFLICT(route_id, stat_date) DO UPDATE SET
                    rule_id = excluded.rule_id,
                    user_id = excluded.user_id,
                    status = 'stopped',
                    stopped_reason = CASE
                        WHEN auto_trigger_route_daily_stats.stopped_reason = '' THEN excluded.stopped_reason
                        ELSE auto_trigger_route_daily_stats.stopped_reason
                    END,
                    stopped_at = COALESCE(auto_trigger_route_daily_stats.stopped_at, excluded.stopped_at),
                    updated_at = excluded.updated_at
                """,
                (
                    int(route_id),
                    int(route["rule_id"]),
                    int(user_id),
                    normalized_stat_date,
                    str(reason or ""),
                    now,
                    now,
                    now,
                ),
            )
        return self.get_auto_trigger_route_daily_stat(route_id=route_id, user_id=user_id, stat_date=normalized_stat_date)

    def resume_auto_trigger_route_day(
        self,
        *,
        route_id: int,
        user_id: int,
        stat_date: str,
    ) -> Dict[str, Any]:
        route=self.get_auto_trigger_rule_route(route_id) or {}
        rule=self.get_auto_trigger_rule(int(route.get('rule_id') or 0)) or {}
        if rule.get('daily_risk_control',{}).get('execution_contract_version')==2:
            return self._resume_execution_days(user_id=user_id,rule_id=rule['id'],route_id=route_id,stat_date=stat_date)
        now = _utc_now_iso()
        normalized_stat_date = str(stat_date or "").strip()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE auto_trigger_route_daily_stats
                SET status = 'active',
                    stopped_reason = '',
                    stopped_at = NULL,
                    updated_at = ?
                WHERE route_id = ? AND user_id = ? AND stat_date = ? AND status = 'stopped'
                """,
                (now, int(route_id), int(user_id), normalized_stat_date),
            )
        return self.get_auto_trigger_route_daily_stat(route_id=route_id, user_id=user_id, stat_date=normalized_stat_date)

    def cancel_pending_auto_trigger_route_jobs(
        self,
        *,
        route_id: int,
        user_id: int,
        stat_date: str,
        reason: str,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        normalized_stat_date = str(stat_date or "").strip()
        with self._connect() as conn:
            job_cursor = conn.execute(
                """
                UPDATE execution_jobs
                SET status = 'expired',
                    error_message = ?,
                    updated_at = ?
                WHERE user_id = ?
                  AND auto_trigger_route_id = ?
                  AND status = 'pending'
                  AND progression_event_id IN (
                      SELECT id
                      FROM subscription_progression_events
                      WHERE auto_trigger_route_id = ?
                        AND user_id = ?
                        AND auto_trigger_stat_date = ?
                  )
                """,
                (
                    str(reason or "路由日风控已停止"),
                    now,
                    int(user_id),
                    int(route_id),
                    int(route_id),
                    int(user_id),
                    normalized_stat_date,
                ),
            )
            event_cursor = conn.execute(
                """
                UPDATE subscription_progression_events
                SET status = 'cancelled',
                    result_context_json = ?,
                    updated_at = ?
                WHERE auto_trigger_route_id = ?
                  AND user_id = ?
                  AND auto_trigger_stat_date = ?
                  AND status = 'pending'
                  AND id NOT IN (
                      SELECT progression_event_id
                      FROM execution_jobs
                      WHERE progression_event_id IS NOT NULL
                        AND status NOT IN ('pending', 'expired')
                  )
                """,
                (
                    _safe_json_dumps({"cancel_reason": str(reason or "路由日风控已停止")}),
                    now,
                    int(route_id),
                    int(user_id),
                    normalized_stat_date,
                ),
            )
        return {
            "expired_job_count": int(job_cursor.rowcount or 0),
            "cancelled_event_count": int(event_cursor.rowcount or 0),
        }

    def cancel_pending_auto_trigger_rule_jobs(
        self,
        *,
        rule_id: int,
        user_id: int,
        stat_date: str,
        reason: str,
        subscription_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        threshold_status = next(
            (value for value in ("profit_target_hit", "loss_limit_hit") if value in str(reason or "")), ""
        )
        stopped_reason_text = (
            "自动触发达到日止盈阈值，当前轮次已停止" if threshold_status == "profit_target_hit"
            else "自动触发达到日止损阈值，当前轮次已停止"
        )

        with self._connect() as conn:
            job_cursor = conn.execute(
                """
                UPDATE execution_jobs
                SET status = 'expired',
                    error_message = ?,
                    updated_at = ?
                WHERE user_id = ?
                  AND status = 'pending'
                  AND progression_event_id IN (
                      SELECT id
                      FROM subscription_progression_events
                      WHERE auto_trigger_rule_id = ?
                        AND user_id = ?
                        AND auto_trigger_stat_date = ?
                        AND (? IS NULL OR subscription_id = ?)
                  )
                """,
                (str(reason or "规则日风控已停止"), now, int(user_id), int(rule_id), int(user_id), str(stat_date or "").strip(), subscription_id, subscription_id),
            )
            event_cursor = conn.execute(
                """
                UPDATE subscription_progression_events
                SET status = 'cancelled',
                    result_context_json = ?,
                    updated_at = ?
                WHERE auto_trigger_rule_id = ?
                  AND user_id = ?
                  AND auto_trigger_stat_date = ?
                  AND (? IS NULL OR subscription_id = ?)
                  AND status = 'pending'
                  AND id NOT IN (
                      SELECT progression_event_id
                      FROM execution_jobs
                      WHERE progression_event_id IS NOT NULL
                        AND status NOT IN ('pending', 'expired')
                  )
                """,
                (
                    _safe_json_dumps({"cancel_reason": str(reason or "规则日风控已停止")}),
                    now,
                    int(rule_id),
                    int(user_id),
                    str(stat_date or "").strip(),
                    subscription_id,
                    subscription_id,
                ),
            )
            affected_subscription_rows = conn.execute(
                """
                SELECT DISTINCT subscription_id
                FROM auto_trigger_rule_runs
                WHERE rule_id = ?
                  AND user_id = ?
                  AND stat_date = ?
                  AND (? IS NULL OR subscription_id = ?)
                  AND NOT EXISTS (
                      SELECT 1 FROM auto_trigger_rule_routes routes
                      WHERE routes.rule_id = auto_trigger_rule_runs.rule_id
                  )
                """,
                (int(rule_id), int(user_id), str(stat_date or "").strip(), subscription_id, subscription_id),
            ).fetchall()
            subscription_ids = []
            for row in affected_subscription_rows:
                subscription_value = row["subscription_id"] if "subscription_id" in row.keys() else None
                if subscription_value is None:
                    continue
                subscription_ids.append(int(subscription_value))
            financial_cursor = None
            runtime_cursor = None
            if subscription_ids and threshold_status:
                placeholders = ",".join(["?"] * len(subscription_ids))
                conn.execute(
                    """
                    INSERT INTO subscription_financial_state(
                        subscription_id, user_id, realized_profit, realized_loss, net_profit,
                        threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                        last_settled_event_id, last_settled_at, updated_at
                    )
                    SELECT
                        us.id,
                        us.user_id,
                        0, 0, 0,
                        ?, ?, NULL, '',
                        NULL, NULL, ?
                    FROM user_subscriptions us
                    WHERE us.user_id = ?
                      AND us.id IN (""" + placeholders + """)
                      AND NOT EXISTS (
                          SELECT 1
                          FROM subscription_financial_state sfs
                          WHERE sfs.subscription_id = us.id
                      )
                    """,
                    (
                        threshold_status,
                        stopped_reason_text,
                        now,
                        int(user_id),
                        *subscription_ids,
                    ),
                )
                financial_cursor = conn.execute(
                    """
                    UPDATE subscription_financial_state
                    SET threshold_status = CASE
                            WHEN threshold_status = '' THEN ?
                            ELSE threshold_status
                        END,
                        stopped_reason = CASE
                            WHEN stopped_reason = '' THEN ?
                            ELSE stopped_reason
                        END,
                        updated_at = ?
                    WHERE user_id = ?
                      AND subscription_id IN (""" + placeholders + """)
                    """,
                    (
                        threshold_status,
                        stopped_reason_text,
                        now,
                        int(user_id),
                        *subscription_ids,
                    ),
                )
                runtime_cursor = conn.execute(
                    """
                    UPDATE subscription_runtime_runs
                    SET status = 'closed',
                        ended_at = COALESCE(ended_at, ?),
                        end_reason = CASE
                            WHEN end_reason = '' THEN ?
                            ELSE end_reason
                        END,
                        updated_at = ?
                    WHERE user_id = ?
                      AND status = 'active'
                      AND subscription_id IN (""" + placeholders + """)
                    """,
                    (
                        now,
                        threshold_status,
                        now,
                        int(user_id),
                        *subscription_ids,
                    ),
                )
        return {
            "expired_job_count": int(job_cursor.rowcount or 0),
            "cancelled_event_count": int(event_cursor.rowcount or 0),
            "stopped_subscription_count": len(subscription_ids) if threshold_status else 0,
            "updated_financial_count": int(financial_cursor.rowcount or 0) if financial_cursor is not None else 0,
            "closed_runtime_run_count": int(runtime_cursor.rowcount or 0) if runtime_cursor is not None else 0,
        }

    def prune_auto_trigger_rule_runtime_data(
        self,
        *,
        runs_cutoff: str,
        stats_cutoff: str,
        user_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        with self._connect() as conn:
            if user_id is None:
                runs_cursor = conn.execute(
                    """DELETE FROM auto_trigger_rule_runs WHERE stat_date < ?
                       AND NOT EXISTS (SELECT 1 FROM auto_trigger_cycle_archives a
                           WHERE a.rule_run_id=auto_trigger_rule_runs.id
                              OR a.credit_applied_run_id=auto_trigger_rule_runs.id)""",
                    (str(runs_cutoff or ""),),
                )
                stats_cursor = conn.execute(
                    """DELETE FROM auto_trigger_rule_daily_stats WHERE stat_date < ?
                       AND NOT EXISTS (SELECT 1 FROM auto_trigger_cycle_archives a
                           WHERE a.rule_id=auto_trigger_rule_daily_stats.rule_id
                             AND a.stat_date=auto_trigger_rule_daily_stats.stat_date)""",
                    (str(stats_cutoff or ""),),
                )
            else:
                runs_cursor = conn.execute(
                    """DELETE FROM auto_trigger_rule_runs WHERE user_id = ? AND stat_date < ?
                       AND NOT EXISTS (SELECT 1 FROM auto_trigger_cycle_archives a
                           WHERE a.rule_run_id=auto_trigger_rule_runs.id
                              OR a.credit_applied_run_id=auto_trigger_rule_runs.id)""",
                    (int(user_id), str(runs_cutoff or "")),
                )
                stats_cursor = conn.execute(
                    """DELETE FROM auto_trigger_rule_daily_stats WHERE user_id = ? AND stat_date < ?
                       AND NOT EXISTS (SELECT 1 FROM auto_trigger_cycle_archives a
                           WHERE a.rule_id=auto_trigger_rule_daily_stats.rule_id
                             AND a.stat_date=auto_trigger_rule_daily_stats.stat_date)""",
                    (int(user_id), str(stats_cutoff or "")),
                )
        return {
            "deleted_count": int(runs_cursor.rowcount or 0) + int(stats_cursor.rowcount or 0),
            "deleted_runs_count": int(runs_cursor.rowcount or 0),
            "deleted_stats_count": int(stats_cursor.rowcount or 0),
        }

    def get_latest_auto_trigger_event(
        self,
        *,
        rule_id: int,
        subscription_id: Optional[int] = None,
        status: str = "triggered",
    ) -> Optional[Dict[str, Any]]:
        if subscription_id is None:
            row = self._fetch_one(
                """
                SELECT * FROM auto_trigger_events
                WHERE rule_id = ? AND status = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(rule_id), status),
            )
        else:
            row = self._fetch_one(
                """
                SELECT * FROM auto_trigger_events
                WHERE rule_id = ? AND subscription_id = ? AND status = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(rule_id), int(subscription_id), status),
            )
        return self._serialize_auto_trigger_event_row(row) if row else None

    def _close_active_auto_trigger_rule_runs(
        self,
        conn: sqlite3.Connection,
        *,
        subscription_id: int,
        user_id: int,
        now: str,
        reason: str,
    ) -> int:
        cursor = conn.execute(
            """
            UPDATE auto_trigger_rule_runs
            SET status = 'closed',
                stop_reason = CASE WHEN stop_reason = '' THEN ? ELSE stop_reason END,
                stopped_at = COALESCE(stopped_at, ?),
                updated_at = ?
            WHERE subscription_id = ?
              AND user_id = ?
              AND status = 'active'
              AND NOT EXISTS (
                  SELECT 1 FROM auto_trigger_rule_routes r
                  WHERE r.rule_id = auto_trigger_rule_runs.rule_id
              )
            """,
            (
                str(reason or "subscription_runtime_closed"),
                now,
                now,
                int(subscription_id),
                int(user_id),
            ),
        )
        return int(cursor.rowcount or 0)

    def _close_paused_subscription_runs_if_idle(
        self,
        conn: sqlite3.Connection,
        *,
        subscription_id: int,
        user_id: int,
        now: str,
        reason: str,
    ) -> Dict[str, int]:
        status_row = conn.execute(
            """
            SELECT status
            FROM user_subscriptions
            WHERE id = ? AND user_id = ?
            LIMIT 1
            """,
            (int(subscription_id), int(user_id)),
        ).fetchone()
        subscription_status = str(status_row["status"] or "").strip() if status_row else ""
        if subscription_status not in {"standby", "inactive", "archived"}:
            return {"closed_runtime_run_count": 0, "closed_rule_run_count": 0}

        open_state = conn.execute(
            """
            SELECT
                (SELECT COUNT(1)
                 FROM subscription_progression_events
                 WHERE subscription_id = ? AND user_id = ? AND status IN ('pending', 'placed')) AS open_event_count,
                (SELECT COUNT(1)
                 FROM execution_jobs
                 WHERE subscription_id = ? AND user_id = ? AND status = 'pending') AS pending_job_count
            """,
            (
                int(subscription_id), int(user_id),
                int(subscription_id), int(user_id),
            ),
        ).fetchone()
        if int(open_state["open_event_count"] or 0) > 0 or int(open_state["pending_job_count"] or 0) > 0:
            return {"closed_runtime_run_count": 0, "closed_rule_run_count": 0}

        normalized_reason = str(reason or "subscription_paused_idle").strip() or "subscription_paused_idle"
        runtime_cursor = conn.execute(
            """
            UPDATE subscription_runtime_runs
            SET status = 'closed',
                ended_at = COALESCE(ended_at, ?),
                end_reason = CASE WHEN end_reason = '' THEN ? ELSE end_reason END,
                updated_at = ?
            WHERE subscription_id = ?
              AND user_id = ?
              AND status = 'active'
            """,
            (
                now,
                normalized_reason,
                now,
                int(subscription_id),
                int(user_id),
            ),
        )
        closed_rule_runs = self._close_active_auto_trigger_rule_runs(
            conn,
            subscription_id=int(subscription_id),
            user_id=int(user_id),
            now=now,
            reason=normalized_reason,
        )
        return {
            "closed_runtime_run_count": int(runtime_cursor.rowcount or 0),
            "closed_rule_run_count": closed_rule_runs,
        }

    def set_subscription_launch_mode(self, *, subscription_id: int, user_id: int, mode: str) -> None:
        if mode not in {'unstarted', 'direct', 'automatic', 'manual_once'}:
            raise ValueError('启动方式无效')
        with self._connect() as conn:
            conn.execute('''UPDATE user_subscriptions SET launch_mode=?,
                direct_after_signal_id=CASE WHEN ? IN ('direct','manual_once') THEN
                    COALESCE((SELECT MAX(id) FROM normalized_signals WHERE source_id=user_subscriptions.source_id),0)
                    ELSE direct_after_signal_id END WHERE id=? AND user_id=?''',
                (mode, mode, int(subscription_id), int(user_id)))

    def subscription_has_manual_pending(self, *, subscription_id: int, user_id: int) -> bool:
        row = self._fetch_one('''SELECT 1 FROM subscription_progression_events
            WHERE subscription_id=? AND user_id=? AND auto_trigger_rule_id IS NULL
              AND status IN ('pending','placed') LIMIT 1''', (int(subscription_id),int(user_id)))
        return row is not None

    def subscription_allows_direct_dispatch(self, *, subscription_id: int, user_id: int) -> bool:
        """An automatic legacy plan needs explicit manual intent, even on shared targets."""
        row = self._fetch_one('''SELECT 1 FROM user_subscriptions s
            WHERE s.id=? AND s.user_id=? AND s.status='active'
              AND (s.launch_mode IN ('direct','manual_once') OR (s.launch_mode='legacy' AND NOT EXISTS (
                SELECT 1 FROM auto_trigger_rules r WHERE r.user_id=s.user_id AND r.status!='archived'
                  AND (r.scope_mode='all_subscriptions' OR EXISTS (
                    SELECT 1 FROM json_each(r.subscription_ids_json) ids WHERE ids.value=s.id)))))''',
            (subscription_id,user_id))
        return row is not None

    def subscription_has_automatic_activity(self, *, subscription_id: int, user_id: int) -> bool:
        row = self._fetch_one('''SELECT 1 WHERE
            EXISTS (SELECT 1 FROM auto_trigger_rule_runs
                WHERE subscription_id=? AND user_id=? AND status='active')
            OR EXISTS (SELECT 1 FROM subscription_progression_events
                WHERE subscription_id=? AND user_id=? AND auto_trigger_rule_id IS NOT NULL
                  AND status IN ('pending','placed'))
            OR EXISTS (SELECT 1 FROM auto_trigger_cycle_states
                WHERE subscription_id=? AND user_id=? AND pending_plan_json!='')''',
            (subscription_id,user_id,subscription_id,user_id,subscription_id,user_id))
        return row is not None

    def stop_manual_subscription_round(self, *, subscription_id: int, user_id: int,
                                       reason: str = 'manual_stop', resume_automatic: bool = True) -> None:
        with self.transaction() as unit:
            unit._transaction_connection.execute("""UPDATE user_subscriptions SET status=?
                WHERE id=? AND user_id=? AND launch_mode='manual_once' AND status!='archived'""",
                ('standby' if resume_automatic else 'inactive',subscription_id,user_id))
            unit._finish_manual_subscription_round(unit._transaction_connection,
                subscription_id=subscription_id,user_id=user_id,reason=reason)

    def _finish_manual_subscription_round(self, conn, *, subscription_id: int, user_id: int,
                                          reason: str = '') -> None:
        """Drain an explicitly started manual round before restoring automatic standby.

        A delivered or uncertain bet keeps its original ledger until settlement.
        Only manual_once owns this transition; ordinary direct plans are unaffected.
        """
        sub = conn.execute('SELECT status,launch_mode FROM user_subscriptions WHERE id=? AND user_id=?',
                           (subscription_id,user_id)).fetchone()
        if not sub or sub['launch_mode'] != 'manual_once':
            return
        if reason:
            conn.execute("UPDATE user_subscriptions SET status=CASE WHEN status='active' THEN 'standby' ELSE status END, updated_at=? WHERE id=? AND user_id=?",
                         (_utc_now_iso(),subscription_id,user_id))
            jobs = conn.execute('''SELECT j.id,j.progression_event_id FROM execution_jobs j
                JOIN subscription_progression_events e ON e.id=j.progression_event_id
                WHERE j.subscription_id=? AND j.user_id=? AND e.auto_trigger_rule_id IS NULL
                  AND e.status IN ('pending','placed')
                  AND j.status IN ('pending','failed')''',(subscription_id,user_id)).fetchall()
            conn.executemany("UPDATE execution_jobs SET status='skipped',retry_eligible=0,error_message=?,updated_at=? WHERE id=?",
                             [('手动轮次已结束：'+reason,_utc_now_iso(),row['id']) for row in jobs])
            for event_id in {row['progression_event_id'] for row in jobs}:
                self._sync_progression_event_delivery_status(conn,progression_event_id=event_id,
                    now=_utc_now_iso(),void_reason='manual_round_stopped')
        elif sub['status'] == 'active':
            return
        pending = conn.execute('''SELECT 1 WHERE
            EXISTS (SELECT 1 FROM subscription_progression_events WHERE subscription_id=? AND user_id=?
                AND auto_trigger_rule_id IS NULL AND status IN ('pending','placed'))
            OR EXISTS (SELECT 1 FROM subscription_cycle_states WHERE subscription_id=? AND user_id=? AND pending_plan_json!='')
            OR EXISTS (SELECT 1 FROM execution_jobs j LEFT JOIN subscription_progression_events e ON e.id=j.progression_event_id
                WHERE j.subscription_id=? AND j.user_id=? AND e.auto_trigger_rule_id IS NULL
                  AND j.status IN ('pending','sending','unconfirmed'))''',
            (subscription_id,user_id,subscription_id,user_id,subscription_id,user_id)).fetchone()
        if pending:
            return
        now = _utc_now_iso()
        conn.execute("""UPDATE user_subscriptions SET launch_mode='automatic',
            status=CASE WHEN status='active' THEN 'standby' ELSE status END,updated_at=?
            WHERE id=? AND user_id=? AND launch_mode='manual_once'""",(now,subscription_id,user_id))
        conn.execute("""UPDATE subscription_runtime_runs SET status='closed',ended_at=COALESCE(ended_at,?),
            end_reason=CASE WHEN end_reason='' THEN ? ELSE end_reason END,updated_at=?
            WHERE subscription_id=? AND user_id=? AND status='active' AND auto_trigger_rule_run_id IS NULL""",
            (now,reason or 'manual_stop',now,subscription_id,user_id))
        conn.execute("""UPDATE subscription_cycle_states SET status='stopped',
            stop_reason=COALESCE(NULLIF(stop_reason,''),?),updated_at=?
            WHERE subscription_id=? AND user_id=? AND pending_plan_json=''""",
            (reason or 'manual_stop',now,subscription_id,user_id))

    def list_subscription_automatic_activity(self, user_id: int) -> list[dict]:
        return self._fetch_all('''SELECT rr.subscription_id, rr.rule_id, r.name AS rule_name,
            r.status AS rule_status, rr.status AS run_status, rr.stat_date, rr.id AS run_id,
            cs.route_id, cs.status AS cycle_status, cs.win_streak, cs.target_streak,
            cs.pending_plan_json, cs.policy_json, cs.day_closed,
            session.status AS session_status, session.start_stat_date
            FROM auto_trigger_rule_runs rr JOIN auto_trigger_rules r ON r.id=rr.rule_id
            LEFT JOIN auto_trigger_cycle_states cs ON cs.rule_run_id=rr.id AND cs.subscription_id=rr.subscription_id
            LEFT JOIN auto_trigger_cycle_sessions session ON session.rule_id=rr.rule_id AND session.subscription_id=rr.subscription_id
            WHERE rr.user_id=? AND (rr.status='active' OR rr.stat_date=date('now','+8 hours'))
            ORDER BY rr.id DESC LIMIT 500''', (int(user_id),))

    def update_subscription_status(self, *, subscription_id: int, user_id: int, status: str) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE user_subscriptions
                SET status = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (status, now, int(subscription_id), int(user_id)),
            )
            if cursor.rowcount <= 0:
                return None
            self._close_paused_subscription_runs_if_idle(
                conn,
                subscription_id=int(subscription_id),
                user_id=int(user_id),
                now=now,
                reason="subscription_status_%s" % str(status or "").strip(),
            )
        return self.get_subscription(subscription_id)

    def update_subscription_record(
        self,
        *,
        subscription_id: int,
        user_id: int,
        source_id: int,
        strategy: Optional[dict] = None,
        status: Optional[str] = None,
        name: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        current = self.get_subscription(subscription_id)
        if not current or int(current["user_id"]) != int(user_id):
            return None
        next_status = status if status is not None else current["status"]
        next_name = str(name) if name is not None else str(current.get("name") or "")
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE user_subscriptions
                SET source_id = ?, name = ?, strategy_json = ?, status = ?, updated_at = ?
                WHERE id = ? AND user_id = ?
                """,
                (
                    int(source_id),
                    next_name,
                    _safe_json_dumps(strategy or {}),
                    next_status,
                    now,
                    int(subscription_id),
                    int(user_id),
                ),
            )
            if cursor.rowcount <= 0:
                return None
        return self.get_subscription(subscription_id)

    def delete_subscription_record(self, *, subscription_id: int, user_id: int) -> bool:
        with self._connect() as conn:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            params = (int(subscription_id), int(user_id))
            current = conn.execute(
                "SELECT status FROM user_subscriptions WHERE id = ? AND user_id = ?", params,
            ).fetchone()
            if not current:
                return False
            if current["status"] != "archived":
                raise ValueError("请先归档跟单策略，再执行删除")
            if conn.execute('SELECT 1 FROM auto_trigger_cycle_archives WHERE subscription_id=? AND user_id=? LIMIT 1',
                            params).fetchone():
                raise ValueError('方案存在历史中断账本及资金归属，须保留归档记录')
            unfinished = conn.execute(
                """
                SELECT 1 FROM subscription_progression_events
                WHERE subscription_id = ? AND user_id = ? AND status IN ('pending', 'placed')
                UNION ALL
                SELECT 1 FROM execution_jobs
                WHERE subscription_id = ? AND user_id = ? AND status = 'pending'
                LIMIT 1
                """, params + params,
            ).fetchone()
            if unfinished:
                raise ValueError("方案仍有待执行或待结算投注，请先停止派单并完成结算后再删除")
            conn.execute(
                """
                UPDATE execution_jobs
                SET subscription_id = NULL, progression_event_id = NULL
                WHERE subscription_id = ? AND user_id = ?
                """,
                params,
            )
            for table_name in (
                "auto_trigger_cycle_states",
                "auto_trigger_cycle_sessions",
                "auto_trigger_cycle_daily_starts",
                "subscription_cycle_states",
                "auto_trigger_route_subscription_financial_state",
                "auto_trigger_route_progression_state",
                "auto_trigger_route_subscription_runtime_runs",
                "auto_trigger_events",
                "auto_trigger_rule_runs",
                "subscription_daily_stats",
                "subscription_financial_state",
                "subscription_progression_state",
                "subscription_runtime_runs",
            ):
                conn.execute(
                    f"DELETE FROM {table_name} WHERE subscription_id = ? AND user_id = ?",
                    params,
                )
            conn.execute(
                "DELETE FROM subscription_progression_events WHERE subscription_id = ? AND user_id = ?",
                params,
            )
            conn.execute("DELETE FROM cycle_state_migrations WHERE subscription_id = ?", (int(subscription_id),))
            cursor = conn.execute(
                "DELETE FROM user_subscriptions WHERE id = ? AND user_id = ?",
                params,
            )
            return cursor.rowcount > 0

    def get_subscription_progression_state(self, subscription_id: int) -> Dict[str, Any]:
        row = self._fetch_one(
            "SELECT * FROM subscription_progression_state WHERE subscription_id = ? LIMIT 1",
            (int(subscription_id),),
        )
        if not row:
            return {
                "subscription_id": int(subscription_id),
                "user_id": None,
                "current_step": 1,
                "last_signal_id": None,
                "last_issue_no": "",
                "last_result_type": "",
                "updated_at": None,
            }
        return {
            "subscription_id": int(row["subscription_id"]),
            "user_id": int(row["user_id"]),
            "current_step": int(row["current_step"] or 1),
            "last_signal_id": int(row["last_signal_id"]) if row["last_signal_id"] is not None else None,
            "last_issue_no": str(row.get("last_issue_no") or ""),
            "last_result_type": str(row.get("last_result_type") or ""),
            "updated_at": row.get("updated_at"),
        }

    def get_subscription_financial_state(self, subscription_id: int) -> Dict[str, Any]:
        row = self._fetch_one(
            "SELECT * FROM subscription_financial_state WHERE subscription_id = ? LIMIT 1",
            (int(subscription_id),),
        )
        if not row:
            return self._default_subscription_financial_state(int(subscription_id))
        return self._serialize_subscription_financial_state_row(row)

    def get_auto_trigger_route_subscription_financial_state(
        self,
        *,
        route_id: int,
        subscription_id: int,
        user_id: int,
    ) -> Dict[str, Any]:
        route = self.get_auto_trigger_rule_route(int(route_id))
        rule_id = int(route["rule_id"]) if route else 0
        row = self._fetch_one(
            """
            SELECT *
            FROM auto_trigger_route_subscription_financial_state
            WHERE route_id = ? AND subscription_id = ? AND user_id = ?
            LIMIT 1
            """,
            (int(route_id), int(subscription_id), int(user_id)),
        )
        if row:
            return self._serialize_route_subscription_financial_state_row(row)
        return self._default_route_subscription_financial_state(
            route_id=int(route_id),
            rule_id=rule_id,
            subscription_id=int(subscription_id),
            user_id=int(user_id),
        )

    def _bootstrap_subscription_runtime_run(
        self,
        conn: sqlite3.Connection,
        *,
        subscription_id: int,
        user_id: int,
        issue_no: str,
        signal_id: Optional[int],
        started_at: str,
    ) -> Dict[str, Any]:
        financial_row = conn.execute(
            "SELECT * FROM subscription_financial_state WHERE subscription_id = ? LIMIT 1",
            (int(subscription_id),),
        ).fetchone()
        financial = (
            self._serialize_subscription_financial_state_row(dict(financial_row))
            if financial_row
            else self._default_subscription_financial_state(int(subscription_id))
        )
        baseline_reset_at = financial.get("baseline_reset_at")
        baseline_reset_note = str(financial.get("baseline_reset_note") or "")
        if baseline_reset_at:
            aggregate_row = conn.execute(
                """
                SELECT
                    COALESCE(COUNT(1), 0) AS settled_event_count,
                    COALESCE(SUM(CASE WHEN prediction_hit = 1 OR (prediction_hit IS NULL AND resolved_result_type = 'hit') THEN 1 ELSE 0 END), 0) AS hit_count,
                    COALESCE(SUM(CASE WHEN prediction_hit = 0 OR (prediction_hit IS NULL AND resolved_result_type = 'miss') THEN 1 ELSE 0 END), 0) AS miss_count,
                    COALESCE(SUM(CASE WHEN prediction_hit IS NULL AND resolved_result_type = 'refund' THEN 1 ELSE 0 END), 0) AS refund_count
                FROM subscription_progression_events
                WHERE subscription_id = ? AND user_id = ? AND auto_trigger_route_id IS NULL AND status = 'settled' AND settled_at >= ?
                """,
                (int(subscription_id), int(user_id), str(baseline_reset_at)),
            ).fetchone()
            first_event = conn.execute(
                """
                SELECT signal_id, issue_no, created_at
                FROM subscription_progression_events
                WHERE subscription_id = ? AND user_id = ? AND auto_trigger_route_id IS NULL AND status = 'settled' AND settled_at >= ?
                ORDER BY settled_at ASC, id ASC
                LIMIT 1
                """,
                (int(subscription_id), int(user_id), str(baseline_reset_at)),
            ).fetchone()
            last_event = conn.execute(
                """
                SELECT issue_no, resolved_result_type
                FROM subscription_progression_events
                WHERE subscription_id = ? AND user_id = ? AND auto_trigger_route_id IS NULL AND status = 'settled' AND settled_at >= ?
                ORDER BY settled_at DESC, id DESC
                LIMIT 1
                """,
                (int(subscription_id), int(user_id), str(baseline_reset_at)),
            ).fetchone()
        else:
            aggregate_row = conn.execute(
                """
                SELECT
                    COALESCE(COUNT(1), 0) AS settled_event_count,
                    COALESCE(SUM(CASE WHEN prediction_hit = 1 OR (prediction_hit IS NULL AND resolved_result_type = 'hit') THEN 1 ELSE 0 END), 0) AS hit_count,
                    COALESCE(SUM(CASE WHEN prediction_hit = 0 OR (prediction_hit IS NULL AND resolved_result_type = 'miss') THEN 1 ELSE 0 END), 0) AS miss_count,
                    COALESCE(SUM(CASE WHEN prediction_hit IS NULL AND resolved_result_type = 'refund' THEN 1 ELSE 0 END), 0) AS refund_count
                FROM subscription_progression_events
                WHERE subscription_id = ? AND user_id = ? AND auto_trigger_route_id IS NULL AND status = 'settled'
                """,
                (int(subscription_id), int(user_id)),
            ).fetchone()
            first_event = conn.execute(
                """
                SELECT signal_id, issue_no, created_at
                FROM subscription_progression_events
                WHERE subscription_id = ? AND user_id = ? AND auto_trigger_route_id IS NULL AND status = 'settled'
                ORDER BY settled_at ASC, id ASC
                LIMIT 1
                """,
                (int(subscription_id), int(user_id)),
            ).fetchone()
            last_event = conn.execute(
                """
                SELECT issue_no, resolved_result_type
                FROM subscription_progression_events
                WHERE subscription_id = ? AND user_id = ? AND auto_trigger_route_id IS NULL AND status = 'settled'
                ORDER BY settled_at DESC, id DESC
                LIMIT 1
                """,
                (int(subscription_id), int(user_id)),
            ).fetchone()

        aggregate = dict(aggregate_row) if aggregate_row else {}
        first = dict(first_event) if first_event else {}
        last = dict(last_event) if last_event else {}
        run_started_signal_id = int(first["signal_id"]) if first.get("signal_id") is not None else signal_id
        run_started_issue_no = str(first.get("issue_no") or issue_no or "")
        run_started_at = str(first.get("created_at") or baseline_reset_at or started_at)
        settled_event_count = int(aggregate.get("settled_event_count") or 0)
        hit_count = int(aggregate.get("hit_count") or 0)
        miss_count = int(aggregate.get("miss_count") or 0)
        refund_count = int(aggregate.get("refund_count") or 0)
        last_issue_no = str(last.get("issue_no") or "")
        last_result_type = str(last.get("resolved_result_type") or "")
        subscription_row = conn.execute(
            "SELECT strategy_json FROM user_subscriptions WHERE id = ? AND user_id = ? LIMIT 1",
            (int(subscription_id), int(user_id)),
        ).fetchone()
        strategy = _safe_json_loads(subscription_row["strategy_json"]) if subscription_row else {}
        play_filter_snapshot = _subscription_play_filter_snapshot(strategy)

        cur = conn.execute(
            """
            INSERT INTO subscription_runtime_runs(
                subscription_id, user_id, status, play_filter_json,
                started_signal_id, started_issue_no, started_at, start_reason,
                ended_at, end_reason, last_issue_no, last_result_type,
                realized_profit, realized_loss, net_profit,
                settled_event_count, hit_count, miss_count, refund_count,
                baseline_reset_at, baseline_reset_note,
                created_at, updated_at
            ) VALUES (?, ?, 'active', ?, ?, ?, ?, ?, NULL, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                int(subscription_id),
                int(user_id),
                _safe_json_dumps(play_filter_snapshot),
                int(run_started_signal_id) if run_started_signal_id is not None else None,
                run_started_issue_no,
                run_started_at,
                "baseline_reset" if baseline_reset_at else "auto_started",
                last_issue_no,
                last_result_type,
                _round_money(financial.get("realized_profit")),
                _round_money(financial.get("realized_loss")),
                _round_money(financial.get("net_profit")),
                settled_event_count,
                hit_count,
                miss_count,
                refund_count,
                baseline_reset_at,
                baseline_reset_note,
                started_at,
                started_at,
            ),
        )
        row = conn.execute(
            "SELECT * FROM subscription_runtime_runs WHERE id = ? LIMIT 1",
            (int(cur.lastrowid),),
        ).fetchone()
        return self._serialize_subscription_runtime_run_row(dict(row)) if row else {}

    def _ensure_active_subscription_runtime_run(
        self,
        conn: sqlite3.Connection,
        *,
        subscription_id: int,
        user_id: int,
        issue_no: str,
        signal_id: Optional[int],
        started_at: str,
        rule_run_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        row = conn.execute(
            """
            SELECT *
            FROM subscription_runtime_runs
            WHERE subscription_id = ? AND user_id = ? AND status = 'active'
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(subscription_id), int(user_id)),
        ).fetchone()
        if row:
            return self._serialize_subscription_runtime_run_row(dict(row))
        runtime = self._bootstrap_subscription_runtime_run(
            conn,
            subscription_id=int(subscription_id),
            user_id=int(user_id),
            issue_no=str(issue_no or ""),
            signal_id=int(signal_id) if signal_id is not None else None,
            started_at=str(started_at or _utc_now_iso()),
        )
        if rule_run_id is not None:
            conn.execute(
                "UPDATE subscription_runtime_runs SET auto_trigger_rule_run_id = ? WHERE id = ?",
                (int(rule_run_id), int(runtime["id"])),
            )
            runtime["auto_trigger_rule_run_id"] = int(rule_run_id)
        return runtime

    def _ensure_active_route_subscription_runtime_run(
        self,
        conn: sqlite3.Connection,
        *,
        route_id: int,
        rule_id: int,
        subscription_id: int,
        user_id: int,
        issue_no: str,
        signal_id: Optional[int],
        started_at: str,
        strategy: Optional[dict] = None,
        rule_run_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        row = conn.execute(
            """
            SELECT *
            FROM auto_trigger_route_subscription_runtime_runs
            WHERE route_id = ? AND subscription_id = ? AND user_id = ? AND status = 'active'
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(route_id), int(subscription_id), int(user_id)),
        ).fetchone()
        if row:
            runtime = dict(row)
            if row["started_signal_id"] is None and signal_id is not None:
                conn.execute(
                    "UPDATE auto_trigger_route_subscription_runtime_runs SET started_signal_id = ?, started_issue_no = ? WHERE id = ?",
                    (int(signal_id), str(issue_no or ""), int(row["id"])),
                )
                runtime["started_signal_id"] = int(signal_id)
                runtime["started_issue_no"] = str(issue_no or "")
            if row["auto_trigger_rule_run_id"] is None and rule_run_id is not None:
                conn.execute(
                    "UPDATE auto_trigger_route_subscription_runtime_runs SET auto_trigger_rule_run_id = ? WHERE id = ?",
                    (int(rule_run_id), int(row["id"])),
                )
                runtime["auto_trigger_rule_run_id"] = int(rule_run_id)
            return self._serialize_subscription_runtime_run_row(runtime)
        financial = self.get_auto_trigger_route_subscription_financial_state(
            route_id=int(route_id),
            subscription_id=int(subscription_id),
            user_id=int(user_id),
        )
        play_filter_snapshot = _subscription_play_filter_snapshot(strategy or {})
        cur = conn.execute(
            """
            INSERT INTO auto_trigger_route_subscription_runtime_runs(
                route_id, rule_id, subscription_id, user_id, status, play_filter_json,
                started_signal_id, started_issue_no, started_at, start_reason,
                ended_at, end_reason, last_issue_no, last_result_type,
                realized_profit, realized_loss, net_profit,
                settled_event_count, hit_count, miss_count, refund_count,
                baseline_reset_at, baseline_reset_note,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, NULL, '', '', '', 0, 0, 0, 0, 0, 0, 0, ?, ?, ?, ?)
            """,
            (
                int(route_id),
                int(rule_id),
                int(subscription_id),
                int(user_id),
                _safe_json_dumps(play_filter_snapshot),
                int(signal_id) if signal_id is not None else None,
                str(issue_no or ""),
                str(started_at or _utc_now_iso()),
                "baseline_reset" if financial.get("baseline_reset_at") else "auto_started",
                financial.get("baseline_reset_at"),
                str(financial.get("baseline_reset_note") or ""),
                str(started_at or _utc_now_iso()),
                str(started_at or _utc_now_iso()),
            ),
        )
        row = conn.execute(
            "SELECT * FROM auto_trigger_route_subscription_runtime_runs WHERE id = ? LIMIT 1",
            (int(cur.lastrowid),),
        ).fetchone()
        runtime = dict(row) if row else {}
        if rule_run_id is not None:
            conn.execute(
                "UPDATE auto_trigger_route_subscription_runtime_runs SET auto_trigger_rule_run_id = ? WHERE id = ?",
                (int(rule_run_id), int(row["id"])),
            )
            runtime["auto_trigger_rule_run_id"] = int(rule_run_id)
        return self._serialize_subscription_runtime_run_row(runtime) if runtime else {}

    def reset_auto_trigger_route_subscription_runtime(
        self,
        *,
        route_id: int,
        rule_id: int,
        subscription_id: int,
        user_id: int,
        note: str = "",
        force: bool = False,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        reset_note = str(note or "").strip()
        with self._connect() as conn:
            active_run = conn.execute(
                """
                SELECT *
                FROM auto_trigger_route_subscription_runtime_runs
                WHERE route_id = ? AND subscription_id = ? AND user_id = ? AND status = 'active'
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(route_id), int(subscription_id), int(user_id)),
            ).fetchone()
            financial = self.get_auto_trigger_route_subscription_financial_state(
                route_id=int(route_id),
                subscription_id=int(subscription_id),
                user_id=int(user_id),
            )
            threshold_status = str(financial.get("threshold_status") or "").strip()
            # 未达阈值的活动轮次跨天继续，不提前重置。force 只保留给显式重置调用；
            # 手动停轮不走此方法，以便保留余额及旧单结算基线。
            if active_run and not force and threshold_status not in {"profit_target_hit", "loss_limit_hit"}:
                return self.get_auto_trigger_route_subscription_financial_state(
                    route_id=int(route_id),
                    subscription_id=int(subscription_id),
                    user_id=int(user_id),
                )
            if active_run:
                conn.execute(
                    """
                    UPDATE auto_trigger_route_subscription_runtime_runs
                    SET status = 'closed',
                        ended_at = ?,
                        end_reason = ?,
                        realized_profit = ?,
                        realized_loss = ?,
                        net_profit = ?,
                        baseline_reset_at = ?,
                        baseline_reset_note = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (
                        now,
                        str(
                            MANUAL_STOP_REASON
                            if force
                            else (financial.get("threshold_status") or "auto_trigger_restart")
                        ),
                        _round_money(financial.get("realized_profit")),
                        _round_money(financial.get("realized_loss")),
                        _round_money(financial.get("net_profit")),
                        financial.get("baseline_reset_at"),
                        str(reset_note or financial.get("baseline_reset_note") or ""),
                        now,
                        int(active_run["id"]),
                    ),
                )
            conn.execute(
                """
                INSERT INTO auto_trigger_route_subscription_financial_state(
                    route_id, rule_id, subscription_id, user_id,
                    realized_profit, realized_loss, net_profit,
                    threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                    last_settled_event_id, last_settled_at, updated_at
                ) VALUES (?, ?, ?, ?, 0, 0, 0, '', '', ?, ?, NULL, NULL, ?)
                ON CONFLICT(route_id, subscription_id) DO UPDATE SET
                    rule_id = excluded.rule_id,
                    user_id = excluded.user_id,
                    realized_profit = 0,
                    realized_loss = 0,
                    net_profit = 0,
                    threshold_status = '',
                    stopped_reason = '',
                    baseline_reset_at = excluded.baseline_reset_at,
                    baseline_reset_note = excluded.baseline_reset_note,
                    last_settled_event_id = NULL,
                    last_settled_at = NULL,
                    updated_at = excluded.updated_at
                """,
                (int(route_id), int(rule_id), int(subscription_id), int(user_id), now, reset_note, now),
            )
            self.upsert_auto_trigger_route_progression_state(
                conn, route_id=int(route_id), rule_id=int(rule_id), subscription_id=int(subscription_id),
                user_id=int(user_id), current_step=1, last_signal_id=None, last_issue_no="",
                last_result_type="", updated_at=now,
            )
        return self.get_auto_trigger_route_subscription_financial_state(
            route_id=int(route_id),
            subscription_id=int(subscription_id),
            user_id=int(user_id),
        )

    def list_subscription_runtime_runs(self, *, subscription_id: int, user_id: int, limit: int = 5) -> list[Dict[str, Any]]:
        with self._connect() as conn:
            self._reconcile_subscription_runtime_run_closure(
                conn,
                subscription_id=int(subscription_id),
                user_id=int(user_id),
            )
            rows = conn.execute(
                """
                SELECT *
                FROM subscription_runtime_runs
                WHERE subscription_id = ? AND user_id = ?
                ORDER BY
                    CASE WHEN status = 'active' THEN 0 ELSE 1 END ASC,
                    started_at DESC,
                    id DESC
                LIMIT ?
                """,
                (int(subscription_id), int(user_id), max(1, min(int(limit or 5), 20))),
            ).fetchall()
        return [self._serialize_subscription_runtime_run_row(dict(row)) for row in rows]

    def _reconcile_route_subscription_runtime_run_closure(
        self,
        conn: sqlite3.Connection,
        *,
        route_id: int,
        subscription_id: int,
        user_id: int,
    ) -> None:
        self._close_finished_route_subscription_runtime_run(
            conn,
            route_id=int(route_id),
            subscription_id=int(subscription_id),
            user_id=int(user_id),
        )
        rule_row = conn.execute(
            "SELECT rule_id FROM auto_trigger_rule_routes WHERE id = ? LIMIT 1",
            (int(route_id),),
        ).fetchone()
        if not rule_row:
            return
        # route 轮次收口后，规则轮不能继续挂着 active，否则会一直算"在跑"。
        self._close_orphaned_auto_trigger_rule_runs(
            conn,
            rule_id=int(rule_row["rule_id"]),
            user_id=int(user_id),
            subscription_id=int(subscription_id),
        )

    def _close_orphaned_auto_trigger_rule_runs(
        self,
        conn: sqlite3.Connection,
        *,
        rule_id: int,
        user_id: int,
        subscription_id: Optional[int] = None,
    ) -> int:
        """按明确的父轮次收口；旧数据的时间回退限定在下一规则轮开始之前。"""
        conn.execute(
            """
            WITH route_links AS (
                SELECT parent.id AS parent_id, child.status, child.ended_at
                FROM auto_trigger_rule_runs parent
                JOIN auto_trigger_route_subscription_runtime_runs child
                  ON child.rule_id = parent.rule_id
                 AND child.subscription_id = parent.subscription_id
                 AND child.user_id = parent.user_id
                WHERE parent.rule_id = ? AND parent.user_id = ? AND parent.status = 'active'
                  AND (? IS NULL OR parent.subscription_id = ?)
                  AND (
                    child.auto_trigger_rule_run_id = parent.id
                    OR (
                        child.auto_trigger_rule_run_id IS NULL
                        AND child.started_at >= parent.started_at
                        AND NOT EXISTS (
                            SELECT 1 FROM auto_trigger_rule_runs next_run
                            WHERE next_run.rule_id = parent.rule_id
                              AND next_run.subscription_id = parent.subscription_id
                              AND next_run.user_id = parent.user_id
                              AND next_run.id > parent.id AND next_run.status <> 'blocked'
                              AND next_run.started_at <= child.started_at
                        )
                    )
                  )
            )
            UPDATE auto_trigger_rule_runs
            SET status = 'closed',
                stop_reason = CASE WHEN stop_reason = '' THEN ? ELSE stop_reason END,
                stopped_at = COALESCE(stopped_at, (
                    SELECT MAX(ended_at) FROM route_links WHERE parent_id = auto_trigger_rule_runs.id
                ), ?),
                updated_at = ?
            WHERE id IN (
                SELECT parent_id FROM route_links
                GROUP BY parent_id
                HAVING SUM(CASE WHEN status = 'active' THEN 1 ELSE 0 END) = 0
                   AND SUM(CASE WHEN status = 'closed' THEN 1 ELSE 0 END) > 0
            )
            """,
            (int(rule_id), int(user_id), subscription_id, subscription_id,
             ROUTE_RUN_CLOSED_REASON, _utc_now_iso(), _utc_now_iso()),
        )
        # 兜底：条件触发建轮但从未产出任何派单的空壳轮次（无路由轮、无下注）也要收口，
        # 否则这类空轮会一直占着“在跑轮次”。只处理足够旧的行，避免误伤正在落子的轮次；
        # 且仅限条件触发——定时触发有 claim/release 与既有收口链路，新轮待路由启程属正常态。
        now = _utc_now_iso()
        cutoff_iso = _format_iso8601(
            _parse_iso8601(now) - timedelta(seconds=PHANTOM_RULE_RUN_MIN_AGE_SECONDS)
        )
        conn.execute(
            """
            UPDATE auto_trigger_rule_runs
            SET status = 'closed',
                stop_reason = CASE WHEN stop_reason = '' THEN ? ELSE stop_reason END,
                stopped_at = COALESCE(stopped_at, ?),
                updated_at = ?
            WHERE rule_id = ? AND user_id = ? AND status = 'active'
              AND (? IS NULL OR subscription_id = ?)
              AND started_at < ?
              AND EXISTS (
                  SELECT 1 FROM auto_trigger_rules r
                  WHERE r.id = auto_trigger_rule_runs.rule_id
                    AND COALESCE(NULLIF(r.trigger_mode, ''), 'condition') IN ('condition', 'condition_schedule')
              )
              AND NOT EXISTS (
                  SELECT 1 FROM auto_trigger_route_subscription_runtime_runs child
                  WHERE child.rule_id = auto_trigger_rule_runs.rule_id
                    AND child.user_id = auto_trigger_rule_runs.user_id
                    AND child.subscription_id = auto_trigger_rule_runs.subscription_id
                    AND child.auto_trigger_rule_run_id = auto_trigger_rule_runs.id
              )
              AND NOT EXISTS (
                  SELECT 1 FROM subscription_progression_events pe
                  WHERE pe.auto_trigger_rule_run_id = auto_trigger_rule_runs.id
                    AND pe.user_id = auto_trigger_rule_runs.user_id
              )
            """,
            (
                PHANTOM_RULE_RUN_STOP_REASON, now, now,
                int(rule_id), int(user_id), subscription_id, subscription_id,
                cutoff_iso,
            ),
        )
        return int(conn.execute("SELECT changes()").fetchone()[0])

    def _close_finished_route_subscription_runtime_run(
        self,
        conn: sqlite3.Connection,
        *,
        route_id: int,
        subscription_id: int,
        user_id: int,
    ) -> None:
        active_run_row = conn.execute(
            """
            SELECT *
            FROM auto_trigger_route_subscription_runtime_runs
            WHERE route_id = ? AND subscription_id = ? AND user_id = ? AND status = 'active'
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(route_id), int(subscription_id), int(user_id)),
        ).fetchone()
        if not active_run_row:
            return

        rule = conn.execute('SELECT daily_risk_control_json FROM auto_trigger_rules WHERE id=?',
                            (active_run_row['rule_id'],)).fetchone()
        if rule and _safe_json_loads(rule['daily_risk_control_json']).get('execution_contract_version')==2:
            return  # v2 closure uses explicit blocked day and original runtime identity.
        started_stat_date = ""
        try:
            started_stat_date = _shanghai_date(active_run_row["started_at"])
        except (TypeError, ValueError):
            started_stat_date = ""
        if started_stat_date:
            stopped_route_stat = conn.execute(
                """
                SELECT stopped_reason, stopped_at, updated_at
                FROM auto_trigger_route_daily_stats
                WHERE route_id = ?
                  AND user_id = ?
                  AND stat_date = ?
                  AND status = 'stopped'
                LIMIT 1
                """,
                (int(route_id), int(user_id), started_stat_date),
            ).fetchone()
            if stopped_route_stat:
                stop_reason = str(stopped_route_stat["stopped_reason"] or "route_daily_risk_stopped")
                ended_at = stopped_route_stat["stopped_at"] or stopped_route_stat["updated_at"] or _utc_now_iso()
                conn.execute(
                    """
                    UPDATE auto_trigger_route_subscription_runtime_runs
                    SET status = 'closed',
                        ended_at = COALESCE(ended_at, ?),
                        end_reason = CASE WHEN end_reason = '' THEN ? ELSE end_reason END,
                        updated_at = ?
                    WHERE id = ? AND status = 'active'
                    """,
                    (
                        ended_at,
                        stop_reason,
                        _utc_now_iso(),
                        int(active_run_row["id"]),
                    ),
                )
                return

        financial_row = conn.execute(
            """
            SELECT *
            FROM auto_trigger_route_subscription_financial_state
            WHERE route_id = ? AND subscription_id = ? AND user_id = ?
            LIMIT 1
            """,
            (int(route_id), int(subscription_id), int(user_id)),
        ).fetchone()
        if not financial_row:
            return

        threshold_status = str(financial_row["threshold_status"] or "").strip()
        if threshold_status not in {"profit_target_hit", "loss_limit_hit"}:
            return

        ended_at = financial_row["last_settled_at"] or financial_row["updated_at"] or _utc_now_iso()
        conn.execute(
            """
            UPDATE auto_trigger_route_subscription_runtime_runs
            SET status = 'closed',
                ended_at = COALESCE(ended_at, ?),
                end_reason = CASE WHEN end_reason = '' THEN ? ELSE end_reason END,
                updated_at = ?
            WHERE id = ? AND status = 'active'
            """,
            (
                ended_at,
                threshold_status,
                _utc_now_iso(),
                int(active_run_row["id"]),
            ),
        )

    def list_auto_trigger_route_subscription_runtime_runs(
        self,
        *,
        subscription_id: int,
        user_id: int,
        limit: int = 5,
    ) -> list[Dict[str, Any]]:
        with self._connect() as conn:
            route_rows = conn.execute(
                """
                SELECT DISTINCT route_id
                FROM auto_trigger_route_subscription_runtime_runs
                WHERE subscription_id = ? AND user_id = ?
                """,
                (int(subscription_id), int(user_id)),
            ).fetchall()
            for row in route_rows:
                self._reconcile_route_subscription_runtime_run_closure(
                    conn,
                    route_id=int(row["route_id"]),
                    subscription_id=int(subscription_id),
                    user_id=int(user_id),
                )
            rows = conn.execute(
                """
                SELECT
                    run.*,
                    route.name AS route_name,
                    dt.target_name AS route_target_name
                FROM auto_trigger_route_subscription_runtime_runs run
                LEFT JOIN auto_trigger_rule_routes route ON route.id = run.route_id
                LEFT JOIN delivery_targets dt ON dt.id = route.delivery_target_id
                WHERE run.subscription_id = ? AND run.user_id = ?
                ORDER BY
                    CASE WHEN run.status = 'active' THEN 0 ELSE 1 END ASC,
                    run.started_at DESC,
                    run.id DESC
                LIMIT ?
                """,
                (int(subscription_id), int(user_id), max(1, min(int(limit or 5), 50))),
            ).fetchall()
        return [
            {
                **self._serialize_subscription_runtime_run_row(dict(row)),
                "route_id": int(row["route_id"]) if row["route_id"] is not None else None,
                "route_name": str(row["route_name"] or row["route_target_name"] or ""),
                "scope": "route",
            }
            for row in rows
        ]

    def _reconcile_subscription_runtime_run_closure(
        self,
        conn: sqlite3.Connection,
        *,
        subscription_id: int,
        user_id: int,
    ) -> None:
        active_run_row = conn.execute(
            """
            SELECT *
            FROM subscription_runtime_runs
            WHERE subscription_id = ? AND user_id = ? AND status = 'active'
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(subscription_id), int(user_id)),
        ).fetchone()
        if not active_run_row:
            return

        financial_row = conn.execute(
            """
            SELECT *
            FROM subscription_financial_state
            WHERE subscription_id = ? AND user_id = ?
            LIMIT 1
            """,
            (int(subscription_id), int(user_id)),
        ).fetchone()
        if not financial_row:
            return

        threshold_status = str(financial_row["threshold_status"] or "").strip()
        if threshold_status not in {"profit_target_hit", "loss_limit_hit"}:
            return

        ended_at = financial_row["last_settled_at"] or financial_row["updated_at"] or _utc_now_iso()
        conn.execute(
            """
            UPDATE subscription_runtime_runs
            SET status = 'closed',
                ended_at = COALESCE(ended_at, ?),
                end_reason = CASE WHEN end_reason = '' THEN ? ELSE end_reason END,
                updated_at = ?
            WHERE id = ? AND status = 'active'
            """,
            (
                ended_at,
                threshold_status,
                _utc_now_iso(),
                int(active_run_row["id"]),
            ),
        )

    def get_subscription_daily_stat_counts(
        self,
        *,
        subscription_id: int,
        user_id: int,
        stat_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """直派订阅当日已结算计数（命中率熔断判定用）；未指定日期时按上海自然日。

        只统计直派账本 subscription_daily_stats（路由单不计入），与派单闸的口径一致。
        """
        normalized_date = str(stat_date or "").strip() or _shanghai_date(_utc_now_iso())
        row = self._fetch_one(
            """
            SELECT settled_event_count, hit_count, miss_count, refund_count
            FROM subscription_daily_stats
            WHERE subscription_id = ? AND user_id = ? AND stat_date = ?
            LIMIT 1
            """,
            (int(subscription_id), int(user_id), normalized_date),
        )
        return {
            "stat_date": normalized_date,
            "settled_event_count": int(row["settled_event_count"]) if row else 0,
            "hit_count": int(row["hit_count"]) if row else 0,
            "miss_count": int(row["miss_count"]) if row else 0,
            "refund_count": int(row["refund_count"]) if row else 0,
        }

    def _upsert_subscription_daily_stat(
        self,
        conn: sqlite3.Connection,
        *,
        stat_date: str,
        user_id: int,
        subscription_id: int,
        source_id: int,
        profit_delta: float,
        loss_delta: float,
        net_delta: float,
        result_type: str,
        updated_at: str,
    ) -> None:
        hit_count = 1 if result_type == "hit" else 0
        miss_count = 1 if result_type == "miss" else 0
        refund_count = 1 if result_type == "refund" else 0
        conn.execute(
            """
            INSERT INTO subscription_daily_stats(
                stat_date, user_id, subscription_id, source_id,
                profit_amount, loss_amount, net_profit,
                settled_event_count, hit_count, miss_count, refund_count,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(subscription_id, stat_date) DO UPDATE SET
                user_id = excluded.user_id,
                source_id = excluded.source_id,
                profit_amount = ROUND(subscription_daily_stats.profit_amount + excluded.profit_amount, 2),
                loss_amount = ROUND(subscription_daily_stats.loss_amount + excluded.loss_amount, 2),
                net_profit = ROUND(subscription_daily_stats.net_profit + excluded.net_profit, 2),
                settled_event_count = subscription_daily_stats.settled_event_count + excluded.settled_event_count,
                hit_count = subscription_daily_stats.hit_count + excluded.hit_count,
                miss_count = subscription_daily_stats.miss_count + excluded.miss_count,
                refund_count = subscription_daily_stats.refund_count + excluded.refund_count,
                updated_at = excluded.updated_at
            """,
            (
                str(stat_date or ""),
                int(user_id),
                int(subscription_id),
                int(source_id),
                _round_money(profit_delta),
                _round_money(loss_delta),
                _round_money(net_delta),
                1,
                hit_count,
                miss_count,
                refund_count,
                updated_at,
                updated_at,
            ),
        )

    def _list_user_manual_profit_reports(
        self,
        *,
        user_id: int,
        start_date: str,
        end_date: str,
        subscription_id: Optional[int] = None,
        group_by_date: bool = False,
        limit: Optional[int] = None,
    ) -> list[Dict[str, Any]]:
        params: list[Any] = [int(user_id), start_date, end_date]
        subscription_filter = ""
        if subscription_id is not None:
            subscription_filter = " AND p.subscription_id = ?"
            params.append(int(subscription_id))
        date_group = ", p.stat_date" if group_by_date else ""
        ordering = "stat_date DESC" if group_by_date else "net_profit DESC, source_name ASC, p.subscription_id ASC"
        limit_sql = ""
        if limit is not None:
            limit_sql = " LIMIT ?"
            params.append(max(1, min(int(limit or 7), 365)))
        rows = self._fetch_all(
            f"""
            SELECT
                p.user_id, p.subscription_id, MAX(p.source_id) AS source_id,
                CASE WHEN us.id IS NULL THEN MAX(p.source_name)
                     ELSE COALESCE(NULLIF(ss.name, ''), MAX(p.source_name)) END AS source_name,
                COALESCE(us.status, 'deleted') AS status,
                us.id IS NULL AS is_deleted,
                MAX(p.stat_date) AS stat_date,
                SUM(p.profit_amount) AS profit_amount,
                SUM(p.loss_amount) AS loss_amount,
                SUM(p.net_profit) AS net_profit,
                SUM(p.settled_event_count) AS settled_event_count,
                SUM(p.hit_count) AS hit_count,
                SUM(p.miss_count) AS miss_count,
                SUM(p.refund_count) AS refund_count,
                MAX(p.updated_at) AS updated_at
            FROM profit_report_daily_stats p
            LEFT JOIN user_subscriptions us ON us.id = p.subscription_id AND us.user_id = p.user_id
            LEFT JOIN signal_sources ss ON ss.id = us.source_id
            WHERE p.user_id = ? AND p.origin_type = 'manual'
              AND p.stat_date >= ? AND p.stat_date < ? {subscription_filter}
            GROUP BY p.user_id, p.subscription_id, us.id, us.status, ss.name {date_group}
            ORDER BY {ordering} {limit_sql}
            """,
            tuple(params),
        )
        return [self._serialize_subscription_daily_stat_row(row) for row in rows]

    def list_user_daily_subscription_stats(self, *, user_id: int, stat_date: str) -> list[Dict[str, Any]]:
        start = datetime.strptime(str(stat_date or "").strip(), "%Y-%m-%d")
        return self._list_user_manual_profit_reports(
            user_id=user_id, start_date=start.strftime("%Y-%m-%d"),
            end_date=(start + timedelta(days=1)).strftime("%Y-%m-%d"),
        )

    def list_subscription_daily_stats(self, *, subscription_id: int, user_id: int, limit: int = 7) -> list[Dict[str, Any]]:
        return self._list_user_manual_profit_reports(
            user_id=user_id, start_date="0001-01-01", end_date="9999-12-31",
            subscription_id=subscription_id, group_by_date=True, limit=limit,
        )

    def list_user_subscription_source_names(self, *, user_id: int) -> list[str]:
        rows = self._fetch_all(
            """
            SELECT DISTINCT ss.name
            FROM user_subscriptions us
            JOIN signal_sources ss ON ss.id = us.source_id
            WHERE us.user_id = ?
            UNION
            SELECT DISTINCT p.source_name AS name FROM profit_report_daily_stats p
            WHERE p.user_id = ? AND p.origin_type = 'manual'
              AND NOT EXISTS (SELECT 1 FROM user_subscriptions us WHERE us.id = p.subscription_id AND us.user_id = p.user_id)
            ORDER BY name ASC
            """,
            (int(user_id), int(user_id)),
        )
        return [str(row.get("name") or "") for row in rows if str(row.get("name") or "").strip()]

    def get_user_daily_profit_summary(self, *, user_id: int, stat_date: str) -> Dict[str, Any]:
        items = self.list_user_daily_subscription_stats(user_id=int(user_id), stat_date=stat_date)
        return {
            "stat_date": str(stat_date or "").strip(),
            "user_id": int(user_id),
            "profit_amount": _round_money(sum(float(item.get("profit_amount") or 0) for item in items)),
            "loss_amount": _round_money(sum(float(item.get("loss_amount") or 0) for item in items)),
            "net_profit": _round_money(sum(float(item.get("net_profit") or 0) for item in items)),
            "settled_event_count": sum(int(item.get("settled_event_count") or 0) for item in items),
            "hit_count": sum(int(item.get("hit_count") or 0) for item in items),
            "miss_count": sum(int(item.get("miss_count") or 0) for item in items),
            "refund_count": sum(int(item.get("refund_count") or 0) for item in items),
            "plan_count": len(items),
        }

    def _list_user_profit_rankings(
        self, *, start_date: str, end_date: str, stat_label: str, monthly: bool = False,
    ) -> list[Dict[str, Any]]:
        rows = self._fetch_all(
            """
            SELECT
                p.user_id,
                u.username,
                SUM(p.profit_amount) AS profit_amount,
                SUM(p.loss_amount) AS loss_amount,
                SUM(p.net_profit) AS net_profit,
                SUM(CASE WHEN p.origin_type = 'manual' THEN p.net_profit ELSE 0 END) AS manual_net_profit,
                SUM(CASE WHEN p.origin_type = 'auto' THEN p.net_profit ELSE 0 END) AS auto_net_profit,
                SUM(p.settled_event_count) AS settled_event_count,
                SUM(p.hit_count) AS hit_count,
                SUM(p.miss_count) AS miss_count,
                SUM(p.refund_count) AS refund_count,
                COUNT(DISTINCT p.subscription_id) AS plan_count
            FROM profit_report_daily_stats p
            JOIN users u ON u.id = p.user_id
            WHERE p.stat_date >= ? AND p.stat_date < ?
            GROUP BY p.user_id, u.username
            ORDER BY p.user_id ASC
            """,
            (start_date, end_date),
        )
        return [
            {
                "stat_month" if monthly else "stat_date": stat_label,
                "user_id": int(row["user_id"]),
                "username": str(row.get("username") or ""),
                "profit_amount": _round_money(row.get("profit_amount")),
                "loss_amount": _round_money(row.get("loss_amount")),
                "net_profit": _round_money(row.get("net_profit")),
                "manual_net_profit": _round_money(row.get("manual_net_profit")),
                "auto_net_profit": _round_money(row.get("auto_net_profit")),
                "settled_event_count": int(row.get("settled_event_count") or 0),
                "hit_count": int(row.get("hit_count") or 0),
                "miss_count": int(row.get("miss_count") or 0),
                "refund_count": int(row.get("refund_count") or 0),
                "plan_count": int(row.get("plan_count") or 0),
            }
            for row in rows
        ]

    def list_daily_user_profit_rankings(self, *, stat_date: str) -> list[Dict[str, Any]]:
        start = datetime.strptime(str(stat_date or "").strip(), "%Y-%m-%d")
        return self._list_user_profit_rankings(
            start_date=start.strftime("%Y-%m-%d"),
            end_date=(start + timedelta(days=1)).strftime("%Y-%m-%d"),
            stat_label=start.strftime("%Y-%m-%d"),
        )

    def list_user_monthly_subscription_stats(self, *, user_id: int, stat_month: str) -> list[Dict[str, Any]]:
        start_date, end_date = _month_bounds(stat_month)
        items = self._list_user_manual_profit_reports(
            user_id=user_id, start_date=start_date, end_date=end_date,
        )
        for item in items:
            item.pop("stat_date", None)
            item["stat_month"] = str(stat_month or "").strip()
        return items

    def get_user_monthly_profit_summary(self, *, user_id: int, stat_month: str) -> Dict[str, Any]:
        items = self.list_user_monthly_subscription_stats(user_id=int(user_id), stat_month=stat_month)
        return {
            "stat_month": str(stat_month or "").strip(),
            "user_id": int(user_id),
            "profit_amount": _round_money(sum(float(item.get("profit_amount") or 0) for item in items)),
            "loss_amount": _round_money(sum(float(item.get("loss_amount") or 0) for item in items)),
            "net_profit": _round_money(sum(float(item.get("net_profit") or 0) for item in items)),
            "settled_event_count": sum(int(item.get("settled_event_count") or 0) for item in items),
            "hit_count": sum(int(item.get("hit_count") or 0) for item in items),
            "miss_count": sum(int(item.get("miss_count") or 0) for item in items),
            "refund_count": sum(int(item.get("refund_count") or 0) for item in items),
            "plan_count": len(items),
        }

    def list_monthly_user_profit_rankings(self, *, stat_month: str) -> list[Dict[str, Any]]:
        start_date, end_date = _month_bounds(stat_month)
        return self._list_user_profit_rankings(
            start_date=start_date, end_date=end_date,
            stat_label=str(stat_month or "").strip(), monthly=True,
        )

    def _list_user_auto_trigger_rule_settlements(self, *, user_id: int, start_date: str, end_date: str) -> list[Dict[str, Any]]:
        # Reports outlive runtime counters and use the actual settlement date.
        rows = self._fetch_all(
            """
            SELECT
                p.rule_id, p.user_id,
                COALESCE(NULLIF(r.name, ''), MAX(p.rule_name)) AS rule_name,
                COALESCE(r.status, 'deleted') AS status,
                r.id IS NULL AS is_deleted,
                SUM(p.profit_amount) AS profit_amount,
                SUM(p.loss_amount) AS loss_amount,
                SUM(p.net_profit) AS net_profit,
                SUM(p.settled_event_count) AS settled_event_count,
                SUM(p.hit_count) AS hit_count,
                SUM(p.miss_count) AS miss_count,
                SUM(p.refund_count) AS refund_count
            FROM profit_report_daily_stats p
            LEFT JOIN auto_trigger_rules r ON r.id = p.rule_id AND r.user_id = p.user_id
            WHERE p.user_id = ? AND p.origin_type = 'auto'
              AND p.stat_date >= ? AND p.stat_date < ?
            GROUP BY p.rule_id, p.user_id, r.id, r.name, r.status
            ORDER BY net_profit DESC, rule_id ASC
            """,
            (int(user_id), start_date, end_date),
        )
        return [
            {
                "rule_id": int(row.get("rule_id") or 0),
                "user_id": int(row["user_id"]),
                "rule_name": str(row.get("rule_name") or ("规则 #%s" % int(row.get("rule_id") or 0))),
                "profit_amount": _round_money(row.get("profit_amount")),
                "loss_amount": _round_money(row.get("loss_amount")),
                "net_profit": _round_money(row.get("net_profit")),
                "settled_event_count": int(row.get("settled_event_count") or 0),
                "hit_count": int(row.get("hit_count") or 0),
                "miss_count": int(row.get("miss_count") or 0),
                "refund_count": int(row.get("refund_count") or 0),
                "status": str(row.get("status") or "deleted"),
                "is_deleted": bool(row.get("is_deleted")),
            }
            for row in rows
        ]

    def list_user_daily_auto_trigger_rule_stats(self, *, user_id: int, stat_date: str) -> list[Dict[str, Any]]:
        start = datetime.strptime(str(stat_date or "").strip(), "%Y-%m-%d")
        items = self._list_user_auto_trigger_rule_settlements(
            user_id=int(user_id), start_date=start.strftime("%Y-%m-%d"),
            end_date=(start + timedelta(days=1)).strftime("%Y-%m-%d"),
        )
        return [{**item, "stat_date": start.strftime("%Y-%m-%d")} for item in items]

    def get_user_daily_auto_trigger_profit_summary(self, *, user_id: int, stat_date: str) -> Dict[str, Any]:
        items = self.list_user_daily_auto_trigger_rule_stats(user_id=int(user_id), stat_date=stat_date)
        return self._aggregate_auto_trigger_summary(user_id=int(user_id), stat_label=str(stat_date or "").strip(), items=items)

    def list_user_monthly_auto_trigger_rule_stats(self, *, user_id: int, stat_month: str) -> list[Dict[str, Any]]:
        start_date, end_date = _month_bounds(stat_month)
        items = self._list_user_auto_trigger_rule_settlements(
            user_id=int(user_id), start_date=start_date, end_date=end_date,
        )
        return [{**item, "stat_month": str(stat_month or "").strip()} for item in items]

    def get_user_monthly_auto_trigger_profit_summary(self, *, user_id: int, stat_month: str) -> Dict[str, Any]:
        items = self.list_user_monthly_auto_trigger_rule_stats(user_id=int(user_id), stat_month=stat_month)
        return self._aggregate_auto_trigger_summary(user_id=int(user_id), stat_label=str(stat_month or "").strip(), items=items, monthly=True)

    @staticmethod
    def _aggregate_auto_trigger_summary(*, user_id: int, stat_label: str, items: list[Dict[str, Any]], monthly: bool = False) -> Dict[str, Any]:
        return {
            "stat_month" if monthly else "stat_date": stat_label,
            "user_id": int(user_id),
            "profit_amount": _round_money(sum(float(item.get("profit_amount") or 0) for item in items)),
            "loss_amount": _round_money(sum(float(item.get("loss_amount") or 0) for item in items)),
            "net_profit": _round_money(sum(float(item.get("net_profit") or 0) for item in items)),
            "settled_event_count": sum(int(item.get("settled_event_count") or 0) for item in items),
            "hit_count": sum(int(item.get("hit_count") or 0) for item in items),
            "miss_count": sum(int(item.get("miss_count") or 0) for item in items),
            "refund_count": sum(int(item.get("refund_count") or 0) for item in items),
            "rule_count": len(items),
        }

    def get_telegram_daily_report_record(self, report_key: str) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            "SELECT * FROM telegram_daily_report_records WHERE report_key = ? LIMIT 1",
            (str(report_key or "").strip(),),
        )
        return self._serialize_telegram_daily_report_record_row(row) if row else None

    def mark_telegram_daily_report_sent(
        self,
        *,
        report_key: str,
        stat_date: str,
        target_chat_id: str,
        report_type: str,
        sent_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        now = sent_at or _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO telegram_daily_report_records(
                    report_key, stat_date, target_chat_id, report_type, status,
                    send_count, last_sent_at, last_error, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'sent', 1, ?, NULL, ?, ?)
                ON CONFLICT(report_key) DO UPDATE SET
                    stat_date = excluded.stat_date,
                    target_chat_id = excluded.target_chat_id,
                    report_type = excluded.report_type,
                    status = 'sent',
                    send_count = telegram_daily_report_records.send_count + 1,
                    last_sent_at = excluded.last_sent_at,
                    last_error = NULL,
                    updated_at = excluded.updated_at
                """,
                (
                    str(report_key or "").strip(),
                    str(stat_date or "").strip(),
                    str(target_chat_id or "").strip(),
                    str(report_type or "").strip(),
                    now,
                    now,
                    now,
                ),
            )
        return self.get_telegram_daily_report_record(str(report_key or "").strip()) or {}

    def mark_telegram_daily_report_failed(
        self,
        *,
        report_key: str,
        stat_date: str,
        target_chat_id: str,
        report_type: str,
        error_message: str,
        failed_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        now = failed_at or _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO telegram_daily_report_records(
                    report_key, stat_date, target_chat_id, report_type, status,
                    send_count, last_sent_at, last_error, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'failed', 1, NULL, ?, ?, ?)
                ON CONFLICT(report_key) DO UPDATE SET
                    stat_date = excluded.stat_date,
                    target_chat_id = excluded.target_chat_id,
                    report_type = excluded.report_type,
                    status = 'failed',
                    send_count = telegram_daily_report_records.send_count + 1,
                    last_error = excluded.last_error,
                    updated_at = excluded.updated_at
                """,
                (
                    str(report_key or "").strip(),
                    str(stat_date or "").strip(),
                    str(target_chat_id or "").strip(),
                    str(report_type or "").strip(),
                    str(error_message or "").strip(),
                    now,
                    now,
                ),
            )
        return self.get_telegram_daily_report_record(str(report_key or "").strip()) or {}

    def get_telegram_bot_runtime_state(self, *, bot_name: str = "default") -> Dict[str, Any]:
        row = self._fetch_one(
            "SELECT * FROM telegram_bot_runtime_state WHERE bot_name = ? LIMIT 1",
            (str(bot_name or "default"),),
        )
        if not row:
            return {"bot_name": str(bot_name or "default"), "last_update_id": 0, "updated_at": None}
        return {
            "bot_name": str(row.get("bot_name") or ""),
            "last_update_id": int(row.get("last_update_id") or 0),
            "updated_at": row.get("updated_at"),
        }

    def update_telegram_bot_runtime_state(self, *, bot_name: str = "default", last_update_id: int) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO telegram_bot_runtime_state(bot_name, last_update_id, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(bot_name) DO UPDATE SET
                    last_update_id = excluded.last_update_id,
                    updated_at = excluded.updated_at
                """,
                (str(bot_name or "default"), int(last_update_id or 0), now),
            )
        return self.get_telegram_bot_runtime_state(bot_name=str(bot_name or "default"))

    def get_platform_runtime_setting(self, setting_key: str) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            "SELECT * FROM platform_runtime_settings WHERE setting_key = ? LIMIT 1",
            (str(setting_key or "").strip(),),
        )
        return self._serialize_platform_runtime_setting_row(row) if row else None

    def upsert_platform_runtime_setting(self, *, setting_key: str, value: Dict[str, Any]) -> Dict[str, Any]:
        normalized_key = str(setting_key or "").strip()
        if not normalized_key:
            raise ValueError("setting_key 不能为空")
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO platform_runtime_settings(setting_key, value_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(setting_key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = excluded.updated_at
                """,
                (normalized_key, _safe_json_dumps(value or {}), now),
            )
        return self.get_platform_runtime_setting(normalized_key) or {}

    def upsert_subscription_progression_state(
        self,
        *,
        subscription_id: int,
        user_id: int,
        current_step: int,
        last_signal_id: Optional[int] = None,
        last_issue_no: str = "",
        last_result_type: str = "",
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO subscription_progression_state(
                    subscription_id, user_id, current_step, last_signal_id, last_issue_no, last_result_type, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    current_step = excluded.current_step,
                    last_signal_id = excluded.last_signal_id,
                    last_issue_no = excluded.last_issue_no,
                    last_result_type = excluded.last_result_type,
                    updated_at = excluded.updated_at
                """,
                (
                    int(subscription_id),
                    int(user_id),
                    max(1, int(current_step or 1)),
                    int(last_signal_id) if last_signal_id is not None else None,
                    str(last_issue_no or ""),
                    str(last_result_type or ""),
                    now,
                ),
            )
        return self.get_subscription_progression_state(subscription_id)

    def get_progression_event_by_signal(
        self,
        *,
        subscription_id: int,
        signal_id: int,
        auto_trigger_route_id: Optional[int] = None,
        leg_key: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        leg_value = str(leg_key or "")
        if auto_trigger_route_id is None:
            row = self._fetch_one(
                """
                SELECT * FROM subscription_progression_events
                WHERE subscription_id = ? AND signal_id = ? AND auto_trigger_route_id IS NULL AND leg_key = ?
                LIMIT 1
                """,
                (int(subscription_id), int(signal_id), leg_value),
            )
        else:
            row = self._fetch_one(
                """
                SELECT * FROM subscription_progression_events
                WHERE subscription_id = ? AND signal_id = ? AND auto_trigger_route_id = ? AND leg_key = ?
                LIMIT 1
                """,
                (int(subscription_id), int(signal_id), int(auto_trigger_route_id), leg_value),
            )
        return self._serialize_progression_event_row(row) if row else None

    def get_latest_pending_progression_event(self, *, subscription_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            """
            SELECT * FROM subscription_progression_events
            WHERE subscription_id = ? AND status IN ('pending', 'placed')
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(subscription_id),),
        )
        return self._serialize_progression_event_row(row) if row else None

    def list_open_progression_events(
        self,
        *,
        user_id: Optional[int] = None,
        subscription_id: Optional[int] = None,
        statuses: Optional[list[str]] = None,
        limit: int = 5000,
    ) -> list[Dict[str, Any]]:
        normalized_statuses = [str(item or "").strip() for item in (statuses or ["pending", "placed"]) if str(item or "").strip()]
        where_clauses = []
        params: list[Any] = []
        if user_id is not None:
            where_clauses.append("user_id = ?")
            params.append(int(user_id))
        if subscription_id is not None:
            where_clauses.append("subscription_id = ?")
            params.append(int(subscription_id))
        if normalized_statuses:
            placeholders = ",".join(["?"] * len(normalized_statuses))
            where_clauses.append("status IN (%s)" % placeholders)
            params.extend(normalized_statuses)
        where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
        rows = self._fetch_all(
            """
            SELECT *
            FROM subscription_progression_events
            %s
            ORDER BY CAST(issue_no AS INTEGER) ASC, id ASC
            LIMIT ?
            """
            % where_sql,
            tuple(params + [max(1, min(int(limit or 5000), 10000))]),
        )
        return [self._serialize_progression_event_row(row) for row in rows]

    def get_subscription_cycle_state(self, *, subscription_id: int) -> Optional[Dict[str, Any]]:
        """过关滚仓玩法状态（每个订阅一份；pending_plan_json 非空表示有一期待结算）。"""
        row = self._fetch_one(
            "SELECT * FROM subscription_cycle_states WHERE subscription_id = ? LIMIT 1",
            (int(subscription_id),),
        )
        if not row:
            return None
        state = {key: row[key] for key in row.keys()}
        return self._normalize_cycle_state_row(state)

    def upsert_subscription_cycle_state(
        self,
        *,
        subscription_id: int,
        user_id: int,
        state: Dict[str, Any],
        policy: Optional[Dict[str, Any]] = None,
        pending_plan: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO subscription_cycle_states(
                    subscription_id, user_id, stat_date, balance, cycle_stake, day_pnl,
                    win_streak, target_streak, status, stop_reason, periods,
                    pending_plan_json, policy_json,
                    cycles_today, day_closed, day_close_scope, last_cycle_stop_reason,
                    updated_at, owner_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    user_id=excluded.user_id,
                    stat_date=excluded.stat_date,
                    balance=excluded.balance,
                    cycle_stake=excluded.cycle_stake,
                    day_pnl=excluded.day_pnl,
                    win_streak=excluded.win_streak,
                    target_streak=excluded.target_streak,
                    status=excluded.status,
                    stop_reason=excluded.stop_reason,
                    periods=excluded.periods,
                    pending_plan_json=excluded.pending_plan_json,
                    policy_json=excluded.policy_json,
                    cycles_today=excluded.cycles_today,
                    day_closed=excluded.day_closed,
                    day_close_scope=excluded.day_close_scope,
                    last_cycle_stop_reason=excluded.last_cycle_stop_reason,
                    updated_at=excluded.updated_at,
                    owner_version=1
                """,
                (
                    int(subscription_id),
                    int(user_id),
                    str(state.get("stat_date") or ""),
                    _round_money(state.get("balance")),
                    float(state["cycle_stake"]) if state.get("cycle_stake") is not None else None,
                    float(state["day_pnl"]) if state.get("day_pnl") is not None else None,
                    int(state.get("win_streak") or 0),
                    int(state.get("target_streak") or 3),
                    str(state.get("status") or "running"),
                    state.get("stop_reason"),
                    int(state.get("periods") or 0),
                    _safe_json_dumps(pending_plan) if pending_plan else "",
                    _safe_json_dumps(policy or {}),
                    int(state.get("cycles_today") or 0),
                    1 if state.get("day_closed") else 0,
                    state.get("day_close_scope"),
                    state.get("last_cycle_stop_reason"),
                    now,
                ),
            )
            self._finish_manual_subscription_round(conn,subscription_id=subscription_id,user_id=user_id,
                reason=str(state.get('stop_reason') or 'cycle_stopped')
                    if state.get('status') == 'stopped' or state.get('day_closed') else '')
        return self.get_subscription_cycle_state(subscription_id=int(subscription_id)) or {}

    def list_pending_win_streak_cycles(self, user_id: Optional[int] = None) -> list[Dict[str, Any]]:
        states = []
        for table, scope in (("subscription_cycle_states", "manual"), ("auto_trigger_cycle_states", "auto")):
            query = "SELECT * FROM %s WHERE pending_plan_json != ''" % table
            params: tuple = ()
            if user_id is not None:
                query += " AND user_id = ?"
                params = (int(user_id),)
            for row in self._fetch_all(query, params):
                state = self._normalize_cycle_state_row(row)
                state["scope"] = scope
                if scope == "manual" and str(state.get("stop_reason") or "").startswith("migration_"):
                    state["scope"] = "blocked"
                states.append(state)
        return states

    def _new_execution_event_context(self, conn, *, user_id, subscription_id, signal_id, issue_no,
                                     rule_id, route_id, rule_run_id, start_day, decision_at,
                                     runtime_strategy=None) -> dict:
        empty = dict(execution_contract_version=1, admission_stat_date='', execution_snapshot={})
        if rule_id is None and route_id is not None:
            row = conn.execute('SELECT rule_id FROM auto_trigger_rule_routes WHERE id=?',(route_id,)).fetchone()
            rule_id = row['rule_id'] if row else None
        if rule_id is None:
            return empty
        from pc28touzhu.services.execution_observation import trial_verdict
        if not trial_verdict(conn,user_id=user_id,rule_id=rule_id,now=_utc_now_iso())['allowed']:
            raise ValueError('trial_expired: 限时试跑已到期，不能新增执行')
        row = conn.execute('SELECT * FROM auto_trigger_rules WHERE id=?',(rule_id,)).fetchone()
        control = _safe_json_loads(row['daily_risk_control_json']) if row else {}
        if contract_version(control) != 2:
            return empty
        self._execution_risk_owner(conn,user_id=int(user_id),rule_id=int(rule_id),route_id=int(route_id or 0))
        metadata = normalize_execution_contract(control)
        control = {**control,**metadata}
        switch=self.execution_contract_switch(user_id=user_id,rule_id=rule_id)
        if switch and shanghai_day(decision_at)<switch['effective_stat_date']:
            raise ExecutionContractError('execution_before_effective_date','新事件不能使用切换生效日前的准入时间')
        sub = conn.execute('SELECT source_id,strategy_json FROM user_subscriptions WHERE id=? AND user_id=?',
                           (subscription_id,user_id)).fetchone()
        signal = conn.execute('SELECT source_id,issue_no FROM normalized_signals WHERE id=?',(signal_id,)).fetchone()
        if sub is None or signal is None or sub['source_id']!=signal['source_id'] or str(signal['issue_no'])!=str(issue_no):
            raise ValueError('新版事件的方案、来源或期号归属不匹配')
        if rule_run_id is not None and not conn.execute('''SELECT 1 FROM auto_trigger_rule_runs
            WHERE id=? AND rule_id=? AND subscription_id=? AND user_id=?''',
            (rule_run_id,rule_id,subscription_id,user_id)).fetchone():
            raise ValueError('新版事件的原运行轮归属不匹配')
        route = conn.execute('SELECT * FROM auto_trigger_rule_routes WHERE id=?',(route_id,)).fetchone() if route_id else None
        route_control = dict(control)
        if route is not None:
            mode = route['route_risk_mode'] or 'inherit_rule'
            if mode == 'disabled':
                route_control = dict(metadata,enabled=False)
            elif mode == 'override':
                route_control = _safe_json_loads(route['route_risk_control_json'])
                if any(key in route_control and route_control[key]!=value for key,value in metadata.items()):
                    raise ValueError('路由不能覆盖所属规则的执行契约')
                route_control = {**route_control,**metadata}
        strategy = runtime_strategy if isinstance(runtime_strategy,dict) else _safe_json_loads(sub['strategy_json'])
        subscription_control = copy.deepcopy(strategy.get('risk_control') or {})
        if route is not None:
            sub_mode = route['subscription_risk_mode'] or 'inherit_subscription'
            if sub_mode == 'disabled':subscription_control = {'enabled':False}
            elif sub_mode == 'inherit_rule':subscription_control = dict(control)
            elif sub_mode == 'override':subscription_control = _safe_json_loads(route['subscription_risk_control_json'])
        dates = resolve_execution_dates(control,decision_at=decision_at,start_day=start_day or None)
        stamp = _format_iso8601(_parse_iso8601(decision_at))
        snapshot = dict(execution_contract_version=2,decision_at=stamp,
            rule_daily_risk_control=control,route_daily_risk_control=route_control,
            subscription_risk_control=subscription_control,
            runtime_scope='route' if route_id else 'subscription')
        chase = (strategy.get('staking_policy') or {}).get('chase')
        if chase and route_id:
            snapshot['chase'] = copy.deepcopy(chase)
        config = {key:value for key,value in snapshot.items() if key != 'decision_at'}
        snapshot['config_hash'] = hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':'),
            ensure_ascii=False,allow_nan=False).encode()).hexdigest()
        if getattr(self,'_execution_dispatch_batch',None):
            snapshot['dispatch_batch_id']=self._execution_dispatch_batch
        return dict(execution_contract_version=2,admission_stat_date=dates['admission_day'],
                    execution_snapshot=snapshot,rule_id=int(rule_id))

    def create_progression_event_record(
        self,
        *,
        subscription_id: int,
        user_id: int,
        signal_id: int,
        issue_no: str,
        progression_step: int,
        stake_amount: float,
        base_stake: float,
        multiplier: float,
        max_steps: int,
        refund_action: str,
        cap_action: str,
        settlement_rule_id: Optional[str] = None,
        settlement_snapshot: Optional[dict] = None,
        auto_trigger_rule_id: Optional[int] = None,
        auto_trigger_rule_run_id: Optional[int] = None,
        auto_trigger_route_id: Optional[int] = None,
        auto_trigger_stat_date: str = "",
        runtime_strategy: Optional[dict] = None,
        status: str = "pending",
        leg_key: Optional[str] = None,
        result_context: Optional[dict] = None,
        decision_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        existing = self.get_progression_event_by_signal(
            subscription_id=subscription_id,
            signal_id=signal_id,
            auto_trigger_route_id=auto_trigger_route_id,
            leg_key=leg_key,
        )
        if existing:
            return existing
        now = _utc_now_iso()
        with self._connect() as conn:
            execution = self._new_execution_event_context(conn,user_id=int(user_id),
                subscription_id=int(subscription_id),signal_id=int(signal_id),issue_no=str(issue_no),
                rule_id=auto_trigger_rule_id,route_id=auto_trigger_route_id,rule_run_id=auto_trigger_rule_run_id,
                start_day=auto_trigger_stat_date,decision_at=decision_at or now,runtime_strategy=runtime_strategy)
            if execution['execution_contract_version'] == 2:
                auto_trigger_rule_id = execution['rule_id']
                if conn.execute('''SELECT 1 FROM subscription_progression_events
                    WHERE subscription_id=? AND signal_id=? AND auto_trigger_route_id IS ?
                      AND auto_trigger_rule_id=? AND risk_group_id IS NOT NULL LIMIT 1''',
                    (int(subscription_id),int(signal_id),auto_trigger_route_id,auto_trigger_rule_id)).fetchone():
                    raise ValueError('同一逻辑投注已经冻结，不能增加成员')
            auto_trigger_runtime_run_id = None
            if auto_trigger_route_id is None:
                runtime = self._ensure_active_subscription_runtime_run(
                    conn,
                    subscription_id=int(subscription_id),
                    user_id=int(user_id),
                    issue_no=str(issue_no or ""),
                    signal_id=int(signal_id),
                    started_at=now,
                    rule_run_id=auto_trigger_rule_run_id,
                )
                if execution['execution_contract_version'] == 2:
                    auto_trigger_runtime_run_id = int(runtime['id'])
            else:
                route = self.get_auto_trigger_rule_route(int(auto_trigger_route_id))
                rule_id = int(route["rule_id"]) if route else int(auto_trigger_rule_id or 0)
                if isinstance(runtime_strategy, dict):
                    strategy = runtime_strategy
                else:
                    subscription_row = conn.execute(
                        "SELECT strategy_json FROM user_subscriptions WHERE id = ? AND user_id = ? LIMIT 1",
                        (int(subscription_id), int(user_id)),
                    ).fetchone()
                    strategy = _safe_json_loads(subscription_row["strategy_json"]) if subscription_row else {}
                route_runtime_run = self._ensure_active_route_subscription_runtime_run(
                    conn,
                    route_id=int(auto_trigger_route_id),
                    rule_id=rule_id,
                    subscription_id=int(subscription_id),
                    user_id=int(user_id),
                    issue_no=str(issue_no or ""),
                    signal_id=int(signal_id),
                    started_at=now,
                    strategy=strategy,
                    rule_run_id=auto_trigger_rule_run_id,
                )
                auto_trigger_runtime_run_id = int(route_runtime_run["id"]) if route_runtime_run.get("id") else None
            cur = conn.execute(
                """
                INSERT INTO subscription_progression_events(
                    subscription_id, user_id, signal_id, issue_no, progression_step, stake_amount,
                    base_stake, multiplier, max_steps, refund_action, cap_action, leg_key,
                    settlement_rule_id, settlement_snapshot_json, result_context_json,
                    auto_trigger_rule_id, auto_trigger_rule_run_id, auto_trigger_route_id, auto_trigger_runtime_run_id,
                    auto_trigger_stat_date,
                    status, created_at, updated_at,execution_contract_version,admission_stat_date,execution_snapshot_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(subscription_id),
                    int(user_id),
                    int(signal_id),
                    str(issue_no or ""),
                    max(1, int(progression_step or 1)),
                    float(stake_amount or 0),
                    float(base_stake or 0),
                    float(multiplier or 2),
                    max(1, int(max_steps or 1)),
                    str(refund_action or "hold"),
                    str(cap_action or "reset"),
                    str(leg_key or ""),
                    str(settlement_rule_id or ""),
                    _safe_json_dumps(settlement_snapshot or {}),
                    _safe_json_dumps(result_context or {}),
                    int(auto_trigger_rule_id) if auto_trigger_rule_id is not None else None,
                    int(auto_trigger_rule_run_id) if auto_trigger_rule_run_id is not None else None,
                    int(auto_trigger_route_id) if auto_trigger_route_id is not None else None,
                    auto_trigger_runtime_run_id,
                    str(auto_trigger_stat_date or ""),
                    str(status or "pending"),
                    now,
                    now,
                    execution['execution_contract_version'],
                    execution['admission_stat_date'],
                    _safe_json_dumps(execution['execution_snapshot']),
                ),
            )
            event_id = int(cur.lastrowid)
        return self.get_progression_event(event_id) or {}

    def get_progression_event(self, progression_event_id: int) -> Optional[Dict[str, Any]]:
        row = self._fetch_one(
            "SELECT * FROM subscription_progression_events WHERE id = ? LIMIT 1",
            (int(progression_event_id),),
        )
        return self._serialize_progression_event_row(row) if row else None

    def update_progression_event_status(self, *, progression_event_id: int, status: str) -> Optional[Dict[str, Any]]:
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE subscription_progression_events
                SET status = ?, updated_at = ?
                WHERE id = ?
                """,
                (str(status), now, int(progression_event_id)),
            )
        return self.get_progression_event(progression_event_id)


    def _settle_auto_trigger_route_progression_event(
        self,
        *,
        current_event: Dict[str, Any],
        subscription_id: int,
        user_id: int,
        normalized_result: str,
        next_step: int,
        result_context: Optional[dict] = None,
    ) -> Dict[str, Any]:
        route_id = int(current_event["auto_trigger_route_id"])
        stat_result = _prediction_stat_result(normalized_result, result_context)
        now = _utc_now_iso()
        signal = self.get_signal(int(current_event["signal_id"])) if current_event.get("signal_id") is not None else None
        auto_trigger_daily_risk: Dict[str, Any] = {}

        with self._connect() as conn:
            route_row = conn.execute(
                """
                SELECT r.*, ar.daily_risk_control_json
                FROM auto_trigger_rule_routes r
                LEFT JOIN auto_trigger_rules ar ON ar.id = r.rule_id
                WHERE r.id = ? AND r.user_id = ?
                LIMIT 1
                """,
                (route_id, int(user_id)),
            ).fetchone()
            if not route_row:
                raise ValueError("auto_trigger_route_id 对应的自动触发路由不存在")
            route = dict(route_row)
            rule_id = int(route["rule_id"])
            rule_daily_control = _safe_json_loads(route.get("daily_risk_control_json"))
            rule_date_basis = str(rule_daily_control.get('stat_date_basis') or 'trigger')
            route_mode_for_date = str(route.get('route_risk_mode') or '').strip() or 'inherit_rule'
            if route_mode_for_date == 'override':
                route_daily_control = _safe_json_loads(route.get('route_risk_control_json'))
            else:
                route_daily_control = dict(rule_daily_control)
            route_date_basis = str(route_daily_control.get('stat_date_basis') or rule_date_basis)

            subscription_row = conn.execute(
                "SELECT source_id, strategy_json FROM user_subscriptions WHERE id = ? AND user_id = ? LIMIT 1",
                (int(subscription_id), int(user_id)),
            ).fetchone()
            strategy = _safe_json_loads(subscription_row["strategy_json"]) if subscription_row else {}
            source_id = int(subscription_row["source_id"]) if subscription_row and subscription_row["source_id"] is not None else None

            runtime_row = None
            runtime_run_id = current_event.get("auto_trigger_runtime_run_id")
            if runtime_run_id is not None:
                runtime_row = conn.execute(
                    """
                    SELECT *
                    FROM auto_trigger_route_subscription_runtime_runs
                    WHERE id = ? AND route_id = ? AND subscription_id = ? AND user_id = ?
                    LIMIT 1
                    """,
                    (int(runtime_run_id), route_id, int(subscription_id), int(user_id)),
                ).fetchone()
            if runtime_row is None:
                event_created_at = str(current_event.get("created_at") or now)
                runtime_row = conn.execute(
                    """
                    SELECT *
                    FROM auto_trigger_route_subscription_runtime_runs
                    WHERE route_id = ? AND subscription_id = ? AND user_id = ?
                      AND started_at <= ?
                      AND (ended_at IS NULL OR ended_at >= ?)
                    ORDER BY started_at DESC, id DESC
                    LIMIT 1
                    """,
                    (route_id, int(subscription_id), int(user_id), event_created_at, event_created_at),
                ).fetchone()
            if runtime_row is None:
                raise ValueError("下注事件缺少所属路由轮次，需先核对历史轮次归属")
            active_run = dict(runtime_row)
            runtime_closed = str(active_run.get("status") or "") == "closed"
            # 结束后到达的结算只累加原轮次。新轮的余额、倍投步数与开停状态不能被旧单改写。
            latest_runtime_id = conn.execute(
                """
                SELECT MAX(id) FROM auto_trigger_route_subscription_runtime_runs
                WHERE route_id = ? AND subscription_id = ? AND user_id = ?
                """,
                (route_id, int(subscription_id), int(user_id)),
            ).fetchone()[0]
            financial_row = conn.execute(
                """
                SELECT * FROM auto_trigger_route_subscription_financial_state
                WHERE route_id = ? AND subscription_id = ? AND user_id = ?
                """,
                (route_id, int(subscription_id), int(user_id)),
            ).fetchone()
            owns_current_financial = int(latest_runtime_id or 0) == int(active_run["id"]) and (
                not financial_row
                or financial_row["baseline_reset_at"] == active_run.get("baseline_reset_at")
            )

            conn.execute(
                """
                UPDATE subscription_progression_events
                SET status = 'settled',
                    resolved_result_type = ?,
                    prediction_hit = ?,
                    settled_at = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (normalized_result, result_context.get("prediction_hit"), now, now, int(current_event["id"])),
            )
            if owns_current_financial:
                self.upsert_auto_trigger_route_progression_state(
                    conn,
                    route_id=route_id,
                    rule_id=rule_id,
                    subscription_id=int(subscription_id),
                    user_id=int(user_id),
                    current_step=max(1, int(next_step or 1)),
                    last_signal_id=int(current_event["signal_id"]) if current_event.get("signal_id") is not None else None,
                    last_issue_no=str(current_event.get("issue_no") or ""),
                    last_result_type=normalized_result,
                    updated_at=now,
                )

            stake_amount = _round_money(current_event.get("stake_amount"))
            settlement_context = _event_settlement_context(
                current_event=current_event,
                signal=signal,
                strategy=strategy,
            )
            profit_delta, loss_delta, net_delta = _progression_money_deltas(
                result_type=normalized_result, settlement_context=settlement_context,
                signal=_leg_aware_signal(signal, result_context, current_event.get("result_context")),
                stake_amount=stake_amount, result_context=result_context,
            )

            settlement_snapshot = dict(settlement_context.get("snapshot") or {})
            result_context_payload = {
                "result_type": normalized_result,
                "next_step": max(1, int(next_step or 1)),
                "route_id": route_id,
            }
            if isinstance(result_context, dict):
                result_context_payload.update(result_context)
            conn.execute(
                """
                UPDATE subscription_progression_events
                SET settlement_rule_id = ?,
                    profit_delta = ?,
                    loss_delta = ?,
                    net_delta = ?,
                    settlement_snapshot_json = ?,
                    result_context_json = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    str(settlement_context.get("settlement_rule_id") or ""),
                    profit_delta,
                    loss_delta,
                    net_delta,
                    _safe_json_dumps(settlement_snapshot),
                    _safe_json_dumps(result_context_payload),
                    now,
                    int(current_event["id"]),
                ),
            )

            # Routed auto-trigger settlements are reported through rule/route
            # statistics only.  Keeping them out of subscription_daily_stats
            # prevents manual plan reports from mixing the two data sources.
            event_stat_date = str(current_event.get("auto_trigger_stat_date") or "").strip() or _shanghai_date(now)
            settled_stat_date = _shanghai_date(now)
            rule_stat_date = settled_stat_date if rule_date_basis == 'settlement' else event_stat_date
            route_stat_date = settled_stat_date if route_date_basis == 'settlement' else event_stat_date
            rule_stat = self.upsert_auto_trigger_rule_daily_stat(
                conn,
                rule_id=rule_id,
                user_id=int(user_id),
                stat_date=rule_stat_date,
                profit_delta=profit_delta,
                loss_delta=loss_delta,
                net_delta=net_delta,
                result_type=stat_result,
                updated_at=now,
            )
            rule_daily_risk = self._apply_auto_trigger_rule_daily_risk(
                conn,
                rule_id=rule_id,
                user_id=int(user_id),
                stat_date=rule_stat_date,
                rule_stat=rule_stat,
                updated_at=now,
            )
            route_stat = self.upsert_auto_trigger_route_daily_stat(
                conn,
                route_id=route_id,
                rule_id=rule_id,
                user_id=int(user_id),
                stat_date=route_stat_date,
                profit_delta=profit_delta,
                loss_delta=loss_delta,
                net_delta=net_delta,
                result_type=stat_result,
                updated_at=now,
            )

            current_route_financial = (
                self._serialize_route_subscription_financial_state_row(dict(financial_row))
                if owns_current_financial and financial_row else active_run
            )
            next_realized_profit = _round_money(current_route_financial["realized_profit"] + profit_delta)
            next_realized_loss = _round_money(current_route_financial["realized_loss"] + loss_delta)
            next_net_profit = _round_money(current_route_financial["net_profit"] + net_delta)

            route_risk_mode = str(route.get("route_risk_mode") or "").strip()
            if not route_risk_mode:
                route_risk_mode = {"inherit": "inherit_rule", "override": "override", "disabled": "disabled"}.get(
                    str(route.get("risk_mode") or "inherit"),
                    "inherit_rule",
                )
            if route_risk_mode == "override":
                route_risk_control = _safe_json_loads(route.get("route_risk_control_json"))
                if not route_risk_control:
                    route_risk_control = _safe_json_loads(route.get("risk_control_json"))
            elif route_risk_mode == "disabled":
                route_risk_control = {"enabled": False}
            else:
                route_risk_control = _safe_json_loads(route.get("daily_risk_control_json"))
            route_risk_control.setdefault('stat_date_basis', route_date_basis)

            subscription_risk_mode = str(route.get("subscription_risk_mode") or "").strip()
            if not subscription_risk_mode:
                subscription_risk_mode = {
                    "inherit": "inherit_subscription",
                    "override": "inherit_subscription",
                    "disabled": "disabled",
                }.get(str(route.get("risk_mode") or "inherit"), "inherit_rule")
            if subscription_risk_mode == "override":
                subscription_risk_control = _safe_json_loads(route.get("subscription_risk_control_json"))
            elif subscription_risk_mode == "inherit_subscription":
                subscription_risk_control = _subscription_risk_control(strategy, signal)
            elif subscription_risk_mode == "disabled":
                subscription_risk_control = {"enabled": False}
            else:
                subscription_risk_control = _safe_json_loads(route.get("daily_risk_control_json"))

            route_stop_reason = ""
            subscription_stop_reason = ""
            if str(route_stat.get("status") or "") == "stopped":
                route_stop_reason = str(route_stat.get("stopped_reason") or "daily_risk_stopped")
            else:
                route_stop_reason = _risk_stop_reason(route_risk_control, net_profit=route_stat.get("net_profit"))
                if not route_stop_reason:
                    financial_counts = {}
                    gate = route_risk_control.get('hit_rate_gate') or {}
                    if gate.get('basis') == 'financial':
                        financial_counts = self._auto_trigger_financial_counts(
                            conn, user_id=user_id, rule_id=rule_id, stat_date=route_stat_date,
                            route_id=route_id,
                            stat_date_basis=route_risk_control.get('stat_date_basis', 'trigger'))
                    route_stop_reason = hit_rate_gate_stop_reason(
                        route_risk_control,
                        hit_count=route_stat.get("hit_count"),
                        miss_count=route_stat.get("miss_count"),
                        financial_hit_count=financial_counts.get('financial_hit_count'),
                        financial_miss_count=financial_counts.get('financial_miss_count'),
                    )
                if route_stop_reason:
                    conn.execute(
                        """
                        UPDATE auto_trigger_route_daily_stats
                        SET status = 'stopped',
                            stopped_reason = ?,
                            stopped_at = COALESCE(stopped_at, ?),
                            updated_at = ?
                        WHERE route_id = ? AND user_id = ? AND stat_date = ?
                        """,
                        (route_stop_reason, now, now, route_id, int(user_id), route_stat_date),
                    )
            subscription_stop_reason = _risk_stop_reason(subscription_risk_control, net_profit=next_net_profit)
            stopped_reason = ""
            if subscription_stop_reason == "profit_target_hit":
                stopped_reason = "达到止盈阈值，当前路由方案轮次已停止"
            elif subscription_stop_reason == "loss_limit_hit":
                stopped_reason = "达到止损阈值，当前路由方案轮次已停止"
            elif route_stop_reason:
                stopped_reason = "路由风控已停止：%s" % route_stop_reason
            if owns_current_financial:
                conn.execute(
                    """
                    INSERT INTO auto_trigger_route_subscription_financial_state(
                        route_id, rule_id, subscription_id, user_id,
                        realized_profit, realized_loss, net_profit,
                        threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                        last_settled_event_id, last_settled_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(route_id, subscription_id) DO UPDATE SET
                        rule_id = excluded.rule_id,
                        user_id = excluded.user_id,
                        realized_profit = excluded.realized_profit,
                        realized_loss = excluded.realized_loss,
                        net_profit = excluded.net_profit,
                        threshold_status = excluded.threshold_status,
                        stopped_reason = excluded.stopped_reason,
                        baseline_reset_at = excluded.baseline_reset_at,
                        baseline_reset_note = excluded.baseline_reset_note,
                        last_settled_event_id = excluded.last_settled_event_id,
                        last_settled_at = excluded.last_settled_at,
                        updated_at = excluded.updated_at
                    """,
                    (
                        route_id,
                        rule_id,
                        int(subscription_id),
                        int(user_id),
                        next_realized_profit,
                        next_realized_loss,
                        next_net_profit,
                        subscription_stop_reason,
                        stopped_reason,
                        current_route_financial.get("baseline_reset_at"),
                        str(current_route_financial.get("baseline_reset_note") or ""),
                        int(current_event["id"]),
                        now,
                        now,
                    ),
                )
            rule_stop_reason = str(rule_daily_risk.get("reason") or "") if rule_daily_risk.get("stopped") else ""
            run_stop_reason = (
                str(active_run.get("end_reason") or "runtime_closed") if runtime_closed
                else subscription_stop_reason or route_stop_reason or rule_stop_reason
            )
            conn.execute(
                """
                UPDATE auto_trigger_route_subscription_runtime_runs
                SET status = ?,
                    ended_at = ?,
                    end_reason = ?,
                    last_issue_no = ?,
                    last_result_type = ?,
                    realized_profit = ?,
                    realized_loss = ?,
                    net_profit = ?,
                    settled_event_count = ?,
                    hit_count = ?,
                    miss_count = ?,
                    refund_count = ?,
                    baseline_reset_at = ?,
                    baseline_reset_note = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    "closed" if run_stop_reason else "active",
                    (active_run.get("ended_at") or now) if run_stop_reason else None,
                    run_stop_reason,
                    str(current_event.get("issue_no") or ""),
                    normalized_result,
                    next_realized_profit,
                    next_realized_loss,
                    next_net_profit,
                    int(active_run.get("settled_event_count") or 0) + 1,
                    int(active_run.get("hit_count") or 0) + (1 if stat_result == "hit" else 0),
                    int(active_run.get("miss_count") or 0) + (1 if stat_result == "miss" else 0),
                    int(active_run.get("refund_count") or 0) + (1 if stat_result == "refund" else 0),
                    current_route_financial.get("baseline_reset_at"),
                    str(current_route_financial.get("baseline_reset_note") or ""),
                    now,
                    int(active_run["id"]),
                ),
            )

            route_daily_risk = {
                "scope": "route",
                "stopped": bool(subscription_stop_reason or route_stop_reason),
                "reason": subscription_stop_reason or route_stop_reason,
                "rule_id": rule_id,
                "route_id": route_id,
                "stat_date": route_stat_date,
                "net_profit": next_net_profit,
                "route_risk_mode": route_risk_mode,
                "subscription_risk_mode": subscription_risk_mode,
                "cancel_pending_jobs": bool(route_risk_control.get("cancel_pending_jobs", True)),
            }
            if run_stop_reason:
                self._close_orphaned_auto_trigger_rule_runs(
                    conn, rule_id=rule_id, user_id=int(user_id), subscription_id=int(subscription_id),
                )
            auto_trigger_daily_risk = rule_daily_risk if rule_daily_risk.get("stopped") else route_daily_risk

        if (
            auto_trigger_daily_risk.get("scope") == "rule"
            and auto_trigger_daily_risk.get("stopped")
            and auto_trigger_daily_risk.get("cancel_pending_jobs", True)
        ):
            auto_trigger_daily_risk["cancel"] = self.cancel_pending_auto_trigger_rule_jobs(
                rule_id=int(auto_trigger_daily_risk["rule_id"]),
                user_id=int(user_id),
                stat_date=str(auto_trigger_daily_risk["stat_date"]),
                reason="规则日风控已停止：%s" % str(auto_trigger_daily_risk.get("reason") or ""),
            )
        elif route_stop_reason and auto_trigger_daily_risk.get("cancel_pending_jobs", True):
            auto_trigger_daily_risk["cancel"] = self.cancel_pending_auto_trigger_route_jobs(
                route_id=route_id,
                user_id=int(user_id),
                stat_date=str(auto_trigger_daily_risk["stat_date"]),
                reason="路由日风控已停止：%s" % str(auto_trigger_daily_risk.get("reason") or ""),
            )

        return {
            "event": self.get_progression_event(int(current_event["id"])) or {},
            "state": self.get_auto_trigger_route_progression_state(
                route_id=route_id,
                subscription_id=int(subscription_id),
                user_id=int(user_id),
            ),
            "financial": self.get_subscription_financial_state(int(subscription_id)),
            "subscription": self.get_subscription(int(subscription_id)) or {},
            "auto_trigger_daily_risk": auto_trigger_daily_risk,
        }

    def settle_progression_event(
        self,
        *,
        subscription_id: int,
        user_id: int,
        result_type: str,
        progression_event_id: Optional[int] = None,
        result_context: Optional[dict] = None,
    ) -> Dict[str, Any]:
        with self.transaction() as unit:
            result = unit._settle_progression_event(
                subscription_id=subscription_id, user_id=user_id, result_type=result_type,
                progression_event_id=progression_event_id, result_context=result_context,
            )
            event=(result or {}).get('event') or {}
            if event.get('id') or progression_event_id:
                from pc28touzhu.services.execution_observation import record_settlement
                record_settlement(unit._transaction_connection,event_id=event.get('id') or progression_event_id,now=_utc_now_iso(),funding_repository=unit)
            return result

    def _execution_wait(self, event, reason):
        return dict(event=event,state={},financial={},subscription=self.get_subscription(event['subscription_id']) or {},
                    auto_trigger_daily_risk={},waiting=True,reason=reason)

    def execution_admission(self, *, user_id:int,rule_id:int,subscription_id:int,issue_no:str,
                            decision_at,route_id:int=0,exclude_event_ids=(),rule_run_id=None,risk_group_id=None,dispatch_batch=None) -> dict:
        """One current-day and unresolved-exposure gate for creation and execution."""
        from pc28touzhu.domain.execution_calendar import shanghai_day
        with self._connect() as conn:
            rule=self._execution_risk_owner(conn,user_id=user_id,rule_id=rule_id,route_id=route_id)
            from pc28touzhu.services.execution_observation import trial_verdict
            trial=trial_verdict(conn,user_id=user_id,rule_id=rule_id,now=_utc_now_iso())
            if not trial['allowed']:return {**trial,'admission_day':shanghai_day(decision_at)}
            control=_safe_json_loads(rule['daily_risk_control_json'])
            if contract_version(control)!=2:return dict(allowed=True,reason='',contract_version=1)
            day=shanghai_day(decision_at)
            if rule['status']!='active':return dict(allowed=False,reason='rule_not_active',admission_day=day)
            sub=conn.execute('SELECT status,launch_mode FROM user_subscriptions WHERE id=? AND user_id=?',(subscription_id,user_id)).fetchone()
            if not sub or sub['status'] not in ('active','standby') or sub['launch_mode'] not in ('automatic','legacy'):
                return dict(allowed=False,reason='subscription_not_automatic',admission_day=day)
            controls=[(0,control)]
            if route_id:
                route=conn.execute('SELECT * FROM auto_trigger_rule_routes WHERE id=?',(route_id,)).fetchone()
                if route['status']!='active':return dict(allowed=False,reason='route_not_active',admission_day=day)
                route_control=(_safe_json_loads(route['route_risk_control_json']) if route['route_risk_mode']=='override'
                               else {'enabled':False} if route['route_risk_mode']=='disabled' else control)
                controls.append((route_id,route_control))
            revisions={}
            for route,limits in controls:
                stat=self.get_auto_trigger_risk_day(user_id=user_id,rule_id=rule_id,route_id=route,stat_date=day)
                revisions[str(route)]=stat['revision']
                reason=daily_stop_reason(limits,net_cents=stat['financial_net_cents'],hit_count=stat['hit_count'],miss_count=stat['miss_count'],
                    financial_hit_count=stat['financial_hit_count'],financial_miss_count=stat['financial_miss_count'],
                    settled_count=stat['financial_settled_count'],stopped_reason=stat['stopped_reason'])
                if reason:return dict(allowed=False,reason=reason,scope='route' if route else 'rule',admission_day=day)
            global_risk=bool(control.get('enabled'));route_risk=bool(controls[-1][1].get('enabled')) if route_id else False
            clauses=['e.user_id=?','e.auto_trigger_rule_id=?','e.execution_contract_version=2',
                     "e.id IN (SELECT id FROM subscription_progression_events WHERE user_id=? AND auto_trigger_rule_id=? AND execution_contract_version=2 AND status IN ('pending','placed') UNION SELECT progression_event_id FROM execution_jobs WHERE user_id=? AND status IN ('sending','unconfirmed') AND progression_event_id IS NOT NULL)" ]
            args=[user_id,rule_id,user_id,rule_id,user_id]
            if not global_risk:
                clauses.append('COALESCE(e.auto_trigger_route_id,0)=?');args.append(route_id)
                if not route_risk:clauses.append('e.subscription_id=?');args.append(subscription_id)
            excluded=set(exclude_event_ids)
            if excluded:
                clauses.append('e.id NOT IN ('+','.join('?' for _ in excluded)+')');args.extend(sorted(excluded))
            # Only the exact sealed bet or sibling route from the same parent
            # dispatch can share this period; a new round cannot reuse its issue.
            if rule_run_id:
                clauses.append("NOT (e.issue_no=? AND COALESCE(e.auto_trigger_rule_run_id,0)=? AND e.subscription_id=? AND (COALESCE(e.auto_trigger_route_id,0)!=? OR (? IS NOT NULL AND e.risk_group_id=?)))")
                args.extend([str(issue_no),int(rule_run_id),subscription_id,route_id,risk_group_id,risk_group_id])
            batch=dispatch_batch or getattr(self,'_execution_dispatch_batch',None)
            if batch:
                clauses.append("NOT (e.issue_no=? AND COALESCE(json_extract(e.execution_snapshot_json,'$.dispatch_batch_id'),'')=? AND (e.subscription_id!=? OR COALESCE(e.auto_trigger_route_id,0)!=?))")
                args.extend([str(issue_no),batch,subscription_id,route_id])
            if conn.execute('SELECT 1 FROM subscription_progression_events e WHERE '+' AND '.join(clauses)+' LIMIT 1',args).fetchone():
                return dict(allowed=False,reason='risk_scope_pending_settlement',admission_day=day)
            return dict(allowed=True,reason='',admission_day=day,risk_revisions=revisions,contract_version=2)

    def execution_trial_verdict(self, *, user_id,rule_id,now=None):
        from pc28touzhu.services.execution_observation import trial_verdict
        with self._connect() as conn:
            self._execution_risk_owner(conn,user_id=user_id,rule_id=rule_id)
            return trial_verdict(conn,user_id=user_id,rule_id=rule_id,now=now or _utc_now_iso())

    def _execution_settlement_order(self,event):
        conn=self._execution_risk_connection();snapshot=event['execution_snapshot'];control=snapshot['rule_daily_risk_control']
        clauses=['e.user_id=?','e.auto_trigger_rule_id=?','e.execution_contract_version=2',
                 "e.id IN (SELECT id FROM subscription_progression_events WHERE user_id=? AND auto_trigger_rule_id=? AND execution_contract_version=2 AND status IN ('pending','placed') UNION SELECT progression_event_id FROM execution_jobs WHERE user_id=? AND status IN ('sending','unconfirmed') AND progression_event_id IS NOT NULL)" ]
        args=[event['user_id'],event['auto_trigger_rule_id'],event['user_id'],event['auto_trigger_rule_id'],event['user_id']]
        if not control.get('enabled'):
            clauses.append('COALESCE(e.auto_trigger_route_id,0)=?');args.append(event.get('auto_trigger_route_id') or 0)
            if not snapshot.get('route_daily_risk_control',{}).get('enabled'):
                clauses.append('e.subscription_id=?');args.append(event['subscription_id'])
        clauses.append('CAST(e.issue_no AS INTEGER)<?');args.append(int(event['issue_no']))
        return conn.execute('SELECT 1 FROM subscription_progression_events e WHERE '+' AND '.join(clauses)+' LIMIT 1',args).fetchone() is None

    def _settle_auto_trigger_execution_v2(self, *, current_event, result_type, result_context):
        """Version-two economics retain exact runtime ownership and separate date facts."""
        conn=self._execution_risk_connection();event=current_event
        uid=int(event['user_id']);eid=int(event['id']);sid=int(event['subscription_id'])
        route_id=int(event.get('auto_trigger_route_id') or 0);rid=int(event['auto_trigger_rule_id'])
        if event['status']!='placed':return self._execution_wait(event,'awaiting_delivery_acceptance')
        if not self._execution_settlement_order(event):return self._execution_wait(event,'earlier_risk_scope_settlement')
        now=_utc_now_iso();context=dict(result_context or {})
        draw=context.get('draw_snapshot') or {}
        if draw.get('conflict') or context.get('draw_conflict'):
            return self._execution_wait(event,'draw_time_conflict')
        try:
            prepared=self.prepare_auto_trigger_risk_settlement(user_id=uid,progression_event_id=eid,
                draw_open_at=event.get('draw_open_at') or draw.get('open_time'),
                result_available_at=event.get('result_available_at') or context.get('result_available_at'),processed_at=now)
        except (ValueError,TypeError) as exc:
            return self._execution_wait(event,'invalid_settlement_time: '+str(exc))
        if not prepared['ready']:return self._execution_wait(event,prepared['reason'])
        frozen=event['execution_snapshot'];runtime_id=int(event.get('auto_trigger_runtime_run_id') or 0)
        table='auto_trigger_route_subscription_runtime_runs' if route_id else 'subscription_runtime_runs'
        runtime=conn.execute('SELECT * FROM '+table+' WHERE id=? AND user_id=? AND subscription_id=?',
                             (runtime_id,uid,sid)).fetchone()
        if runtime is None or int(runtime['auto_trigger_rule_run_id'] or 0)!=int(event['auto_trigger_rule_run_id'] or 0):
            raise ValueError('新版结算缺少原运行轮归属')
        if route_id and (runtime['route_id']!=route_id or runtime['rule_id']!=rid):
            raise ValueError('新版结算路由归属不匹配')
        runtime=dict(runtime)
        if event.get('risk_group_id') is None:
            if event.get('leg_key') or (context.get('leg') or event.get('result_context',{}).get('leg')):
                raise ValueError('多腿结算必须先冻结完整风险组')
            self.seal_auto_trigger_risk_group(user_id=uid,event_ids=[eid])
        sub=self.get_subscription(sid) or {};signal=self.get_signal(int(event['signal_id'])) or {}
        strategy=sub.get('strategy_v2') or sub.get('strategy') or {}
        settlement=_event_settlement_context(current_event=event,signal=signal,strategy=strategy)
        profit,loss,net=_progression_money_deltas(result_type=result_type,settlement_context=settlement,
            signal=_leg_aware_signal(signal,context,event.get('result_context')),stake_amount=event['stake_amount'],result_context=context)
        if frozen.get('chase'):
            from pc28touzhu.domain.rule_lab_staking import chase_transition
            step, _ = chase_transition(int(event['progression_step']), frozen['chase']['max_losses'],
                                       self._risk_money_cents(net))
        elif result_type=='hit':step=1
        elif result_type=='refund':step=int(event['progression_step']) if event['refund_action']=='hold' else 1
        elif int(event['progression_step'])>=int(event['max_steps']):step=1 if event['cap_action']=='reset' else int(event['max_steps'])
        else:step=int(event['progression_step'])+1
        predicted=_prediction_stat_result(result_type,context)
        context.update(result_type=result_type,next_step=step)
        conn.execute('''UPDATE subscription_progression_events SET status='settled',resolved_result_type=?,prediction_hit=?,
            profit_delta=?,loss_delta=?,net_delta=?,settled_at=?,updated_at=?,result_context_json=? WHERE id=?''',
            (result_type,context.get('prediction_hit'),profit,loss,net,now,now,_safe_json_dumps(context),eid))
        values=dict(realized_profit=_round_money(runtime['realized_profit']+profit),
                    realized_loss=_round_money(runtime['realized_loss']+loss),net_profit=_round_money(runtime['net_profit']+net))
        conn.execute('''UPDATE '''+table+''' SET realized_profit=?,realized_loss=?,net_profit=?,settled_event_count=settled_event_count+1,
            hit_count=hit_count+?,miss_count=miss_count+?,refund_count=refund_count+?,last_issue_no=?,last_result_type=?,updated_at=? WHERE id=?''',
            (values['realized_profit'],values['realized_loss'],values['net_profit'],int(predicted=='hit'),int(predicted=='miss'),
             int(predicted=='refund'),event['issue_no'],result_type,now,runtime_id))
        if route_id:
            latest=conn.execute('SELECT MAX(id) FROM '+table+' WHERE route_id=? AND subscription_id=? AND user_id=?',(route_id,sid,uid)).fetchone()[0]
            financial=conn.execute('SELECT * FROM auto_trigger_route_subscription_financial_state WHERE route_id=? AND subscription_id=? AND user_id=?',
                                   (route_id,sid,uid)).fetchone()
        else:
            latest=conn.execute('SELECT MAX(id) FROM '+table+' WHERE subscription_id=? AND user_id=?',(sid,uid)).fetchone()[0]
            financial=conn.execute('SELECT * FROM subscription_financial_state WHERE subscription_id=? AND user_id=?',(sid,uid)).fetchone()
        owns=latest==runtime_id and (not financial or financial['baseline_reset_at']==runtime.get('baseline_reset_at'))
        if owns:
            if route_id:
                self.upsert_auto_trigger_route_progression_state(conn,route_id=route_id,rule_id=rid,subscription_id=sid,user_id=uid,
                    current_step=step,last_signal_id=event['signal_id'],last_issue_no=event['issue_no'],last_result_type=result_type,updated_at=now)
                conn.execute('''INSERT INTO auto_trigger_route_subscription_financial_state(route_id,rule_id,subscription_id,user_id,
                    realized_profit,realized_loss,net_profit,baseline_reset_at,baseline_reset_note,last_settled_event_id,last_settled_at,updated_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(route_id,subscription_id) DO UPDATE SET
                    realized_profit=excluded.realized_profit,realized_loss=excluded.realized_loss,net_profit=excluded.net_profit,
                    last_settled_event_id=excluded.last_settled_event_id,last_settled_at=excluded.last_settled_at,updated_at=excluded.updated_at''',
                    (route_id,rid,sid,uid,values['realized_profit'],values['realized_loss'],values['net_profit'],runtime.get('baseline_reset_at'),
                     runtime.get('baseline_reset_note') or '',eid,now,now))
            else:
                conn.execute('''INSERT INTO subscription_progression_state(subscription_id,user_id,current_step,last_signal_id,last_issue_no,last_result_type,updated_at)
                    VALUES(?,?,?,?,?,?,?) ON CONFLICT(subscription_id) DO UPDATE SET current_step=excluded.current_step,last_signal_id=excluded.last_signal_id,
                    last_issue_no=excluded.last_issue_no,last_result_type=excluded.last_result_type,updated_at=excluded.updated_at''',
                    (sid,uid,step,event['signal_id'],event['issue_no'],result_type,now))
                conn.execute('''INSERT INTO subscription_financial_state(subscription_id,user_id,realized_profit,realized_loss,net_profit,
                    baseline_reset_at,baseline_reset_note,last_settled_event_id,last_settled_at,updated_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(subscription_id) DO UPDATE SET realized_profit=excluded.realized_profit,
                    realized_loss=excluded.realized_loss,net_profit=excluded.net_profit,last_settled_event_id=excluded.last_settled_event_id,
                    last_settled_at=excluded.last_settled_at,updated_at=excluded.updated_at''',
                    (sid,uid,values['realized_profit'],values['realized_loss'],values['net_profit'],runtime.get('baseline_reset_at'),
                     runtime.get('baseline_reset_note') or '',eid,now,now))
        posted=self.record_auto_trigger_risk_settlement(user_id=uid,progression_event_id=eid)
        risk=self.apply_auto_trigger_execution_risk(user_id=uid,group_id=posted['group_id']) if posted['group_complete'] else {}
        state=(self.get_auto_trigger_route_progression_state(route_id=route_id,subscription_id=sid,user_id=uid)
               if route_id else self.get_subscription_progression_state(sid))
        return dict(event=self.get_progression_event(eid),state=state,financial=values,subscription=sub,
                    auto_trigger_daily_risk=risk,risk_group=posted,waiting=False)

    def apply_auto_trigger_execution_risk(self, *, user_id: int, group_id: int) -> dict:
        """Evaluate completed-period risks once, using the group's frozen controls."""
        conn=self._execution_risk_connection()
        group=conn.execute('SELECT * FROM auto_trigger_risk_groups WHERE id=? AND user_id=?',(group_id,user_id)).fetchone()
        if not group or not group['completed_at']:return {}
        if group['risk_evaluated_at']:return _safe_json_loads(group['risk_outcome_json'])
        events=[dict(row) for row in conn.execute('SELECT * FROM subscription_progression_events WHERE risk_group_id=? ORDER BY id',(group_id,))]
        accepted=[row for row in events if row['status']=='settled']
        if not accepted:
            conn.execute('UPDATE auto_trigger_risk_groups SET risk_evaluated_at=? WHERE id=?',(_utc_now_iso(),group_id));return {}
        event=accepted[-1];snapshot=_safe_json_loads(event['execution_snapshot_json']);day=event['accounting_stat_date']
        now=_utc_now_iso();rid=int(group['rule_id']);route_id=int(group['route_id']);outcomes=[]
        for scope,route,control in [('rule',0,snapshot['rule_daily_risk_control'])]+(
            [('route',route_id,snapshot['route_daily_risk_control'])] if route_id else []):
            stat=self.get_auto_trigger_risk_day(user_id=user_id,rule_id=rid,route_id=route,stat_date=day)
            reason=daily_stop_reason(control,net_cents=stat['financial_net_cents'],hit_count=stat['hit_count'],miss_count=stat['miss_count'],
                financial_hit_count=stat['financial_hit_count'],financial_miss_count=stat['financial_miss_count'],
                settled_count=stat['financial_settled_count'],stopped_reason=stat['stopped_reason'])
            if reason:
                result=self.stop_auto_trigger_execution_day(user_id=user_id,rule_id=rid,route_id=route,
                    stat_date=day,reason=reason,cause_event_id=event['id'],processed_at=now,
                    cancel_pending_jobs=bool(control.get('cancel_pending_jobs',True)))
                outcomes.append(result)
        runtime_id=int(event['auto_trigger_runtime_run_id']);table='auto_trigger_route_subscription_runtime_runs' if route_id else 'subscription_runtime_runs'
        runtime=conn.execute('SELECT * FROM '+table+' WHERE id=?',(runtime_id,)).fetchone()
        reason=_risk_stop_reason(snapshot.get('subscription_risk_control') or {},net_profit=runtime['net_profit'])
        if reason:
            self._stop_execution_runtime(conn,event=event,reason=reason,scope='round',day=day,now=now)
            outcomes.append(dict(stopped=True,scope='round',reason=reason,rule_id=rid,route_id=route_id,
                                 stat_date=day,runtime_run_id=runtime_id,cause_event_id=event['id']))
        elif snapshot.get('chase') and runtime['status']=='active':
            from pc28touzhu.domain.rule_lab_staking import chase_transition
            _, close_reason = chase_transition(int(event['progression_step']),
                                               snapshot['chase']['max_losses'], group['net_cents'])
            if close_reason:
                self._stop_execution_runtime(conn,event=event,reason=close_reason,scope='round',day=day,now=now)
                self._close_orphaned_auto_trigger_rule_runs(conn,rule_id=rid,user_id=user_id,
                                                          subscription_id=event['subscription_id'])
                outcomes.append(dict(stopped=True,scope='round',reason=close_reason,rule_id=rid,route_id=route_id,
                                     stat_date=day,runtime_run_id=runtime_id,cause_event_id=event['id']))
        result=outcomes[0] if outcomes else dict(stopped=False,scope='rule',rule_id=rid,stat_date=day)
        conn.execute('UPDATE auto_trigger_risk_groups SET risk_evaluated_at=?,risk_outcome_json=? WHERE id=?',
                     (now,_safe_json_dumps(result),group_id))
        return result

    def _stop_execution_runtime(self, conn, *, event, reason, scope, day, now):
        route=int(event.get('auto_trigger_route_id') or 0);runtime_id=event.get('auto_trigger_runtime_run_id')
        table='auto_trigger_route_subscription_runtime_runs' if route else 'subscription_runtime_runs'
        if runtime_id:
            conn.execute('''UPDATE '''+table+''' SET status='closed',ended_at=COALESCE(ended_at,?),
                end_reason=CASE WHEN end_reason='' THEN ? ELSE end_reason END,blocked_stat_date=?,stop_scope=?,cause_event_id=?,updated_at=?
                WHERE id=? AND user_id=? AND status='active' ''',(now,reason,day,scope,event['id'],now,runtime_id,event['user_id']))
        if event.get('auto_trigger_rule_run_id') and (scope=='rule' or not route):
            conn.execute('''UPDATE auto_trigger_rule_runs SET status='stopped',stop_reason=CASE WHEN stop_reason='' THEN ? ELSE stop_reason END,
                stopped_at=COALESCE(stopped_at,?),blocked_stat_date=?,stop_scope=?,cause_event_id=?,updated_at=?
                WHERE id=? AND user_id=? AND status='active' ''',(reason,now,day,scope,event['id'],now,event['auto_trigger_rule_run_id'],event['user_id']))
        # Do not rewrite a newer session that replaced the event's original run.
        if scope=='rule':
            conn.execute('''UPDATE auto_trigger_cycle_sessions SET blocked_stat_date=?,stop_scope=?,cause_event_id=?,stop_reason=?,updated_at=?
                WHERE rule_id=? AND subscription_id=? AND user_id=? AND active_run_id=? AND status!='blocked' ''',
                (day,scope,event['id'],reason,now,event['auto_trigger_rule_id'],event['subscription_id'],event['user_id'],event['auto_trigger_rule_run_id']))
        elif route:
            self._close_orphaned_auto_trigger_rule_runs(conn,rule_id=event['auto_trigger_rule_id'],
                user_id=event['user_id'],subscription_id=event['subscription_id'])

    def stop_auto_trigger_execution_day(self, *, user_id:int, rule_id:int, stat_date:str, reason:str,
                                         route_id:int=0,cause_event_id=None,processed_at=None,cancel_pending_jobs=True) -> dict:
        conn=self._execution_risk_connection();self._execution_risk_owner(conn,user_id=user_id,rule_id=rule_id,route_id=route_id)
        day=self._execution_risk_date(stat_date);now=processed_at or _utc_now_iso();today=_shanghai_date(now)
        scope='route' if route_id else 'rule'
        conn.execute('''INSERT INTO auto_trigger_risk_days(user_id,rule_id,route_id,contract_version,stat_date,status,
            stopped_reason,stopped_at,cause_event_id,revision,created_at,updated_at) VALUES(?,?,?,2,?,'stopped',?,?,?,1,?,?)
            ON CONFLICT(user_id,rule_id,route_id,contract_version,stat_date) DO UPDATE SET status='stopped',
            stopped_reason=CASE WHEN auto_trigger_risk_days.stopped_reason='' THEN excluded.stopped_reason ELSE auto_trigger_risk_days.stopped_reason END,
            stopped_at=COALESCE(auto_trigger_risk_days.stopped_at,excluded.stopped_at),cause_event_id=COALESCE(auto_trigger_risk_days.cause_event_id,excluded.cause_event_id),
            revision=auto_trigger_risk_days.revision+1,updated_at=excluded.updated_at''',(user_id,rule_id,route_id,day,reason,now,cause_event_id,now,now))
        cause=conn.execute('SELECT * FROM subscription_progression_events WHERE id=? AND user_id=? AND auto_trigger_rule_id=?',
                           (cause_event_id,user_id,rule_id)).fetchone() if cause_event_id else None
        if cause:self._stop_execution_runtime(conn,event=dict(cause),reason=reason,scope=scope,day=day,now=now)
        if day==today:
            route_clause=' AND route_id=?' if route_id else ''
            params=[now,reason,day,scope,cause_event_id,now,rule_id,user_id]+([route_id] if route_id else [])
            conn.execute('''UPDATE auto_trigger_route_subscription_runtime_runs SET status='closed',ended_at=COALESCE(ended_at,?),
                end_reason=CASE WHEN end_reason='' THEN ? ELSE end_reason END,blocked_stat_date=?,stop_scope=?,cause_event_id=?,updated_at=?
                WHERE rule_id=? AND user_id=? AND status='active' '''+route_clause,params)
            if not route_id:
                conn.execute('''UPDATE auto_trigger_rule_runs SET status='stopped',stop_reason=CASE WHEN stop_reason='' THEN ? ELSE stop_reason END,
                    stopped_at=COALESCE(stopped_at,?),blocked_stat_date=?,stop_scope='rule',cause_event_id=?,updated_at=?
                    WHERE rule_id=? AND user_id=? AND status='active' ''',(reason,now,day,cause_event_id,now,rule_id,user_id))
        if cancel_pending_jobs:
            clauses=['user_id=?','auto_trigger_rule_id=?','execution_contract_version=2',"status='pending'","COALESCE(NULLIF(json_extract(execution_permission_json,'$.admission_stat_date'),''),admission_stat_date)=?"];params=[user_id,rule_id,day]
            if route_id:clauses.append('auto_trigger_route_id=?');params.append(route_id)
            ids=[row['id'] for row in conn.execute('SELECT id FROM subscription_progression_events WHERE '+' AND '.join(clauses),params)]
            for eid in ids:
                # A sending or unconfirmed attempt still owns exposure and is not a cancellation.
                if conn.execute("SELECT 1 FROM execution_jobs WHERE progression_event_id=? AND status IN ('sending','unconfirmed','delivered') LIMIT 1",(eid,)).fetchone():continue
                conn.execute("UPDATE execution_jobs SET status='expired',retry_eligible=0,error_message=?,updated_at=? WHERE progression_event_id=? AND status IN ('pending','failed')",(reason,now,eid))
                self._sync_progression_event_delivery_status(conn,progression_event_id=eid,now=now,void_reason=reason)
        return dict(stopped=True,scope=scope,rule_id=rule_id,route_id=route_id,stat_date=day,blocked_stat_date=day,
                    reason=reason,cause_event_id=cause_event_id,cancel_pending_jobs=cancel_pending_jobs)

    def _settle_progression_event(
        self, *, subscription_id: int, user_id: int, result_type: str,
        progression_event_id: Optional[int] = None, result_context: Optional[dict] = None,
    ) -> Dict[str, Any]:
        current_event = (
            self.get_progression_event(int(progression_event_id))
            if progression_event_id is not None
            else self.get_latest_pending_progression_event(subscription_id=int(subscription_id))
        )
        if not current_event or int(current_event["subscription_id"]) != int(subscription_id):
            raise ValueError("当前没有待结算的倍投状态")
        if int(current_event["user_id"]) != int(user_id):
            raise ValueError("无权结算该倍投状态")

        normalized_result = str(result_type or "").strip().lower()
        if normalized_result not in {"hit", "refund", "miss"}:
            raise ValueError("result_type 仅支持 hit/refund/miss")
        current_status = str(current_event.get("status") or "").strip()
        auto_trigger_route_id = (
            int(current_event["auto_trigger_route_id"])
            if current_event.get("auto_trigger_route_id") is not None
            else None
        )
        if current_status == "settled":
            state = (
                self.get_auto_trigger_route_progression_state(
                    route_id=auto_trigger_route_id,
                    subscription_id=int(subscription_id),
                    user_id=int(user_id),
                )
                if auto_trigger_route_id is not None
                else self.get_subscription_progression_state(int(subscription_id))
            )
            return {
                "event": current_event,
                "state": state,
                "financial": self.get_subscription_financial_state(int(subscription_id)),
                "subscription": self.get_subscription(int(subscription_id)) or {},
                "auto_trigger_daily_risk": {},
            }
        if current_status not in {"pending", "placed"}:
            raise ValueError("当前没有待结算的倍投状态")
        with self._connect() as conn:
            uncertain = conn.execute("SELECT 1 FROM execution_jobs WHERE progression_event_id=? AND status IN ('sending','unconfirmed') LIMIT 1",(current_event['id'],)).fetchone()
            if uncertain:
                if current_event.get('execution_contract_version')==2:return self._execution_wait(current_event,'awaiting_delivery_acceptance')
                raise ValueError('投注受理尚未确认，禁止结算')

        event_snapshot = current_event.get("settlement_snapshot") or {}
        event_signal = self.get_signal(int(current_event["signal_id"])) or {}
        result_context = dict(result_context or {})
        if event_snapshot.get("group") or event_signal.get("bet_type") in GROUP_PLAY_TYPES:
            draw = result_context.get("draw_snapshot")
            if not isinstance(draw, dict) or not draw:
                raise ValueError("双组、杀组请提供开奖结果结算，不能只指定命中或未中")
            resolved_group = resolve_pc28_group_settlement(
                signal=event_signal, stake_amount=current_event["stake_amount"],
                settlement_rule_id=current_event.get("settlement_rule_id"),
                draw_context=draw, snapshot=event_snapshot,
            )
            normalized_result = resolved_group["result_type"]
            result_context.update(resolved_group)
        else:
            # 普通单注不接收外部伪造的组级盈亏或覆盖命中字段。
            result_context.pop("group_settlement", None)
            result_context.pop("prediction_hit", None)
        stat_result = _prediction_stat_result(normalized_result, result_context)

        if current_event.get('execution_contract_version') == 2:
            return self._settle_auto_trigger_execution_v2(current_event=current_event,
                result_type=normalized_result,result_context=result_context)

        step = int(current_event["progression_step"] or 1)
        max_steps = max(1, int(current_event.get("max_steps") or 1))
        refund_action = str(current_event.get("refund_action") or "hold")
        cap_action = str(current_event.get("cap_action") or "reset")
        if normalized_result == "hit":
            next_step = 1
        elif normalized_result == "refund":
            next_step = step if refund_action == "hold" else 1
        else:
            if step >= max_steps:
                next_step = 1 if cap_action == "reset" else max_steps
            else:
                next_step = step + 1

        if auto_trigger_route_id is not None:
            return self._settle_auto_trigger_route_progression_event(
                current_event=current_event,
                subscription_id=int(subscription_id),
                user_id=int(user_id),
                normalized_result=normalized_result,
                next_step=max(1, int(next_step or 1)),
                result_context=result_context,
            )

        now = _utc_now_iso()
        auto_trigger_daily_risk: Dict[str, Any] = {}
        with self._connect() as conn:
            signal = self.get_signal(int(current_event["signal_id"])) if current_event.get("signal_id") is not None else None
            # 过关滚仓玩法：事件带 leg（主注/辅助注各自的押法），盈亏按腿的玩法计算
            event_context = current_event.get("result_context")
            if not isinstance(event_context, dict):
                event_context = _safe_json_loads(current_event.get("result_context_json"))
            leg_bet = event_context.get("leg") if isinstance(event_context, dict) else {}
            if isinstance(leg_bet, dict) and leg_bet.get("bet_type") and leg_bet.get("bet_value"):
                signal = {
                    **(signal or {}),
                    "bet_type": str(leg_bet["bet_type"]),
                    "bet_value": str(leg_bet["bet_value"]),
                }
            conn.execute(
                """
                UPDATE subscription_progression_events
                SET status = 'settled',
                    resolved_result_type = ?,
                    prediction_hit = ?,
                    settled_at = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (normalized_result, result_context.get("prediction_hit"), now, now, int(current_event["id"])),
            )
            conn.execute(
                """
                INSERT INTO subscription_progression_state(
                    subscription_id, user_id, current_step, last_signal_id, last_issue_no, last_result_type, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    current_step = excluded.current_step,
                    last_signal_id = excluded.last_signal_id,
                    last_issue_no = excluded.last_issue_no,
                    last_result_type = excluded.last_result_type,
                    updated_at = excluded.updated_at
                """,
                (
                    int(subscription_id),
                    int(user_id),
                    max(1, int(next_step or 1)),
                    int(current_event["signal_id"]),
                    str(current_event.get("issue_no") or ""),
                    normalized_result,
                    now,
                ),
            )

            subscription_row = conn.execute(
                "SELECT source_id, strategy_json FROM user_subscriptions WHERE id = ? AND user_id = ? LIMIT 1",
                (int(subscription_id), int(user_id)),
            ).fetchone()
            strategy = _safe_json_loads(subscription_row["strategy_json"]) if subscription_row else {}
            source_id = int(subscription_row["source_id"]) if subscription_row and subscription_row["source_id"] is not None else None

            financial_row = conn.execute(
                "SELECT * FROM subscription_financial_state WHERE subscription_id = ? LIMIT 1",
                (int(subscription_id),),
            ).fetchone()
            current_financial = (
                self._serialize_subscription_financial_state_row(dict(financial_row))
                if financial_row
                else self._default_subscription_financial_state(int(subscription_id))
            )

            stake_amount = _round_money(current_event.get("stake_amount"))
            settlement_context = _event_settlement_context(
                current_event=current_event,
                signal=signal,
                strategy=strategy,
            )
            risk_control = _subscription_risk_control(strategy, signal)
            profit_delta, loss_delta, net_delta = _progression_money_deltas(
                result_type=normalized_result, settlement_context=settlement_context,
                signal=_leg_aware_signal(signal, result_context, current_event.get("result_context")),
                stake_amount=stake_amount, result_context=result_context,
            )
            settlement_snapshot = dict(settlement_context.get("snapshot") or {})
            result_context_payload = {
                "result_type": normalized_result,
                "next_step": max(1, int(next_step or 1)),
            }
            if isinstance(result_context, dict):
                result_context_payload.update(result_context)
            conn.execute(
                """
                UPDATE subscription_progression_events
                SET settlement_rule_id = ?,
                    profit_delta = ?,
                    loss_delta = ?,
                    net_delta = ?,
                    settlement_snapshot_json = ?,
                    result_context_json = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    str(settlement_context.get("settlement_rule_id") or ""),
                    profit_delta,
                    loss_delta,
                    net_delta,
                    _safe_json_dumps(settlement_snapshot),
                    _safe_json_dumps(result_context_payload),
                    now,
                    int(current_event["id"]),
                ),
            )

            next_realized_profit = _round_money(current_financial["realized_profit"] + profit_delta)
            next_realized_loss = _round_money(current_financial["realized_loss"] + loss_delta)
            next_net_profit = _round_money(current_financial["net_profit"] + net_delta)
            threshold_status = str(current_financial.get("threshold_status") or "")
            stopped_reason = str(current_financial.get("stopped_reason") or "")
            if not threshold_status and bool(risk_control["enabled"]):
                risk_net_profit = (
                    _subscription_play_net_profit(
                        conn,
                        subscription_id=int(subscription_id),
                        user_id=int(user_id),
                        play_key=str(risk_control.get("play_key") or ""),
                        baseline_reset_at=current_financial.get("baseline_reset_at"),
                    )
                    if bool(risk_control.get("uses_play_limit"))
                    else next_net_profit
                )
                if float(risk_control["profit_target"]) > 0 and risk_net_profit >= float(risk_control["profit_target"]):
                    threshold_status = "profit_target_hit"
                    stopped_reason = "达到止盈阈值，当前轮次已停止"
                elif float(risk_control["loss_limit"]) > 0 and risk_net_profit <= -float(risk_control["loss_limit"]):
                    threshold_status = "loss_limit_hit"
                    stopped_reason = "达到止损阈值，当前轮次已停止"

            conn.execute(
                """
                INSERT INTO subscription_financial_state(
                    subscription_id, user_id, realized_profit, realized_loss, net_profit,
                    threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                    last_settled_event_id, last_settled_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    realized_profit = excluded.realized_profit,
                    realized_loss = excluded.realized_loss,
                    net_profit = excluded.net_profit,
                    threshold_status = excluded.threshold_status,
                    stopped_reason = excluded.stopped_reason,
                    baseline_reset_at = excluded.baseline_reset_at,
                    baseline_reset_note = excluded.baseline_reset_note,
                    last_settled_event_id = excluded.last_settled_event_id,
                    last_settled_at = excluded.last_settled_at,
                    updated_at = excluded.updated_at
                """,
                (
                    int(subscription_id),
                    int(user_id),
                    next_realized_profit,
                    next_realized_loss,
                    next_net_profit,
                    threshold_status,
                    stopped_reason,
                    current_financial.get("baseline_reset_at"),
                    str(current_financial.get("baseline_reset_note") or ""),
                    int(current_event["id"]),
                    now,
                    now,
                ),
            )

            active_run = self._ensure_active_subscription_runtime_run(
                conn,
                subscription_id=int(subscription_id),
                user_id=int(user_id),
                issue_no=str(current_event.get("issue_no") or ""),
                signal_id=int(current_event["signal_id"]) if current_event.get("signal_id") is not None else None,
                started_at=now,
            )
            play_filter_snapshot = _subscription_play_filter_snapshot(strategy)
            conn.execute(
                """
                UPDATE subscription_runtime_runs
                SET status = ?,
                    play_filter_json = CASE WHEN play_filter_json = '' OR play_filter_json = '{}' THEN ? ELSE play_filter_json END,
                    ended_at = ?,
                    end_reason = ?,
                    last_issue_no = ?,
                    last_result_type = ?,
                    realized_profit = ?,
                    realized_loss = ?,
                    net_profit = ?,
                    settled_event_count = ?,
                    hit_count = ?,
                    miss_count = ?,
                    refund_count = ?,
                    baseline_reset_at = ?,
                    baseline_reset_note = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    "closed" if threshold_status else "active",
                    _safe_json_dumps(play_filter_snapshot),
                    now if threshold_status else None,
                    threshold_status,
                    str(current_event.get("issue_no") or ""),
                    normalized_result,
                    next_realized_profit,
                    next_realized_loss,
                    next_net_profit,
                    int(active_run.get("settled_event_count") or 0) + 1,
                    int(active_run.get("hit_count") or 0) + (1 if stat_result == "hit" else 0),
                    int(active_run.get("miss_count") or 0) + (1 if stat_result == "miss" else 0),
                    int(active_run.get("refund_count") or 0) + (1 if stat_result == "refund" else 0),
                    current_financial.get("baseline_reset_at"),
                    str(current_financial.get("baseline_reset_note") or ""),
                    now,
                    int(active_run["id"]),
                ),
            )
            if threshold_status:
                self._close_active_auto_trigger_rule_runs(
                    conn,
                    subscription_id=int(subscription_id),
                    user_id=int(user_id),
                    now=now,
                    reason=threshold_status,
                )

            if source_id is not None and current_event.get("auto_trigger_rule_id") is None:
                self._upsert_subscription_daily_stat(
                    conn,
                    stat_date=_shanghai_date(now),
                    user_id=int(user_id),
                    subscription_id=int(subscription_id),
                    source_id=int(source_id),
                    profit_delta=profit_delta,
                    loss_delta=loss_delta,
                    net_delta=net_delta,
                    result_type=stat_result,
                    updated_at=now,
                )

            auto_trigger_rule_id = current_event.get("auto_trigger_rule_id")
            auto_trigger_stat_date = str(current_event.get("auto_trigger_stat_date") or "").strip()
            if auto_trigger_rule_id is not None and auto_trigger_stat_date:
                rule_stat = self.upsert_auto_trigger_rule_daily_stat(
                    conn,
                    rule_id=int(auto_trigger_rule_id),
                    user_id=int(user_id),
                    stat_date=auto_trigger_stat_date,
                    profit_delta=profit_delta,
                    loss_delta=loss_delta,
                    net_delta=net_delta,
                    result_type=stat_result,
                    updated_at=now,
                )
                auto_trigger_daily_risk = self._apply_auto_trigger_rule_daily_risk(
                    conn,
                    rule_id=int(auto_trigger_rule_id),
                    user_id=int(user_id),
                    stat_date=auto_trigger_stat_date,
                    rule_stat=rule_stat,
                    updated_at=now,
                )

            if current_event.get('auto_trigger_rule_id') is None:
                self._finish_manual_subscription_round(conn,subscription_id=subscription_id,user_id=user_id,
                    reason=threshold_status)

        if auto_trigger_daily_risk.get("stopped") and auto_trigger_daily_risk.get("cancel_pending_jobs", True):
            auto_trigger_daily_risk["cancel"] = self.cancel_pending_auto_trigger_rule_jobs(
                rule_id=int(auto_trigger_daily_risk["rule_id"]),
                user_id=int(user_id),
                stat_date=str(auto_trigger_daily_risk["stat_date"]),
                reason="规则日风控已停止：%s" % str(auto_trigger_daily_risk.get("reason") or ""),
            )

        state = self.get_subscription_progression_state(int(subscription_id))
        return {
            "event": self.get_progression_event(int(current_event["id"])) or {},
            "state": state,
            "financial": self.get_subscription_financial_state(int(subscription_id)),
            "subscription": self.get_subscription(int(subscription_id)) or {},
            "auto_trigger_daily_risk": auto_trigger_daily_risk,
        }

    def reset_subscription_runtime(
        self,
        *,
        subscription_id: int,
        user_id: int,
        note: str = "",
        enforce_threshold: bool = False,
        close_rule_runs: bool = True,
    ) -> Dict[str, Any]:
        current = self.get_subscription(int(subscription_id))
        if not current or int(current["user_id"]) != int(user_id):
            raise ValueError("subscription_id 对应的订阅不存在")

        now = _utc_now_iso()
        reset_note = str(note or "").strip()
        voided_event_ids = []
        with self._connect() as conn:
            active_run_row = conn.execute(
                """
                SELECT *
                FROM subscription_runtime_runs
                WHERE subscription_id = ? AND user_id = ? AND status = 'active'
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(subscription_id), int(user_id)),
            ).fetchone()
            active_run = self._serialize_subscription_runtime_run_row(dict(active_run_row)) if active_run_row else None
            current_financial = current.get("financial") if isinstance(current.get("financial"), dict) else {}
            if enforce_threshold and active_run is not None:
                threshold_status = str(current_financial.get("threshold_status") or "").strip()
                if threshold_status not in {"profit_target_hit", "loss_limit_hit"}:
                    raise ValueError(
                        "当前轮次尚未达到止盈/止损阈值，禁止自动重置（enforce_threshold=True）"
                    )
            if active_run:
                end_reason = str(current_financial.get("threshold_status") or "").strip() or "manual_reset"
                conn.execute(
                """
                UPDATE subscription_runtime_runs
                SET status = 'closed',
                    play_filter_json = CASE WHEN play_filter_json = '' OR play_filter_json = '{}' THEN ? ELSE play_filter_json END,
                    ended_at = ?,
                    end_reason = ?,
                    realized_profit = ?,
                        realized_loss = ?,
                        net_profit = ?,
                        baseline_reset_at = ?,
                        baseline_reset_note = ?,
                        updated_at = ?
                    WHERE id = ?
                """,
                (
                    _safe_json_dumps(_subscription_play_filter_snapshot(current.get("strategy_v2") or current.get("strategy"))),
                    now,
                    end_reason,
                    _round_money(current_financial.get("realized_profit")),
                        _round_money(current_financial.get("realized_loss")),
                        _round_money(current_financial.get("net_profit")),
                        current_financial.get("baseline_reset_at"),
                        str(reset_note or current_financial.get("baseline_reset_note") or ""),
                        now,
                        int(active_run["id"]),
                    ),
                )
                # route 跟单的被动派单依赖 active 的 rule_run；手动重置（close_rule_runs=False）
                # 不得关闭它，否则规则在途轮次会被意外暂停
                if close_rule_runs:
                    self._close_active_auto_trigger_rule_runs(
                        conn,
                        subscription_id=int(subscription_id),
                        user_id=int(user_id),
                        now=now,
                        reason=end_reason,
                    )
            open_events = conn.execute(
                """
                SELECT id FROM subscription_progression_events
                WHERE subscription_id = ? AND user_id = ? AND status IN ('pending', 'placed')
                  AND auto_trigger_route_id IS NULL
                ORDER BY id ASC
                """,
                (int(subscription_id), int(user_id)),
            ).fetchall()
            voided_event_ids = [int(row["id"]) for row in open_events]
            if voided_event_ids:
                placeholders = ",".join(["?"] * len(voided_event_ids))
                conn.execute(
                    """
                    UPDATE subscription_progression_events
                    SET status = 'reset',
                        resolved_result_type = 'reset',
                        result_context_json = ?,
                        settled_at = ?,
                        updated_at = ?
                    WHERE id IN (""" + placeholders + """)
                    """,
                    (_safe_json_dumps({"result_type": "reset", "reason": "subscription_runtime_reset"}), now, now, *voided_event_ids),
                )

            conn.execute(
                """
                UPDATE execution_jobs
                SET status = 'skipped',
                    error_message = ?,
                    updated_at = ?
                WHERE subscription_id = ?
                  AND user_id = ?
                  AND status = 'pending'
                  AND auto_trigger_route_id IS NULL
                """,
                ("策略已重置，旧轮次未执行任务已跳过", now, int(subscription_id), int(user_id)),
            )
            conn.execute(
                """
                INSERT INTO subscription_progression_state(
                    subscription_id, user_id, current_step, last_signal_id, last_issue_no, last_result_type, updated_at
                ) VALUES (?, ?, 1, NULL, '', '', ?)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    current_step = 1,
                    last_signal_id = NULL,
                    last_issue_no = '',
                    last_result_type = '',
                    updated_at = excluded.updated_at
                """,
                (int(subscription_id), int(user_id), now),
            )
            conn.execute(
                """
                INSERT INTO subscription_financial_state(
                    subscription_id, user_id, realized_profit, realized_loss, net_profit,
                    threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                    last_settled_event_id, last_settled_at, updated_at
                ) VALUES (?, ?, 0, 0, 0, '', '', ?, ?, NULL, NULL, ?)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    realized_profit = 0,
                    realized_loss = 0,
                    net_profit = 0,
                    threshold_status = '',
                    stopped_reason = '',
                    baseline_reset_at = excluded.baseline_reset_at,
                    baseline_reset_note = excluded.baseline_reset_note,
                    last_settled_event_id = NULL,
                    last_settled_at = NULL,
                    updated_at = excluded.updated_at
                """,
                (int(subscription_id), int(user_id), now, reset_note, now),
            )
            conn.execute("UPDATE subscription_financial_state SET threshold_scope='subscription' WHERE subscription_id=? AND user_id=?",
                         (int(subscription_id),int(user_id)))

        return {
            "item": self.get_subscription(int(subscription_id)) or {},
            "progression": self.get_subscription_progression_state(int(subscription_id)),
            "financial": self.get_subscription_financial_state(int(subscription_id)),
            "reset_at": now,
            "reset_note": reset_note,
            "voided_event_ids": voided_event_ids,
        }

    def create_execution_job(
        self,
        *,
        user_id: int,
        signal_id: int,
        subscription_id: Optional[int] = None,
        progression_event_id: Optional[int] = None,
        auto_trigger_route_id: Optional[int] = None,
        delivery_target_id: int,
        telegram_account_id: Optional[int] = None,
        executor_type: str,
        idempotency_key: str,
        planned_message_text: str,
        stake_plan: Optional[dict],
        execute_after: str,
        expire_at: str,
        status: str = "pending",
        leg_key: Optional[str] = None,
    ) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO execution_jobs(
                    user_id, signal_id, subscription_id, progression_event_id, auto_trigger_route_id,
                    delivery_target_id, telegram_account_id, executor_type, idempotency_key, leg_key,
                    planned_message_text, stake_plan_json, execute_after, expire_at, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(user_id),
                    int(signal_id),
                    int(subscription_id) if subscription_id is not None else None,
                    int(progression_event_id) if progression_event_id is not None else None,
                    int(auto_trigger_route_id) if auto_trigger_route_id is not None else None,
                    int(delivery_target_id),
                    telegram_account_id,
                    executor_type,
                    idempotency_key,
                    str(leg_key or ""),
                    planned_message_text,
                    _safe_json_dumps(stake_plan or {}),
                    execute_after,
                    expire_at,
                    status,
                ),
            )
            job_id = int(cur.lastrowid)
            target = conn.execute('SELECT * FROM delivery_targets WHERE id=?', (int(delivery_target_id),)).fetchone()
            identity = self._delivery_identity(conn, target, telegram_account_id)
            conn.execute('UPDATE execution_jobs SET retry_policy_version=1,betting_protocol_json=?,delivery_identity_json=? WHERE id=?',
                         (target['betting_protocol_json'] if target else '{}', _safe_json_dumps(identity), job_id))
            return job_id

    def get_execution_job(self, job_id: int) -> Optional[Dict[str, Any]]:
        self.expire_due_jobs()
        row = self._fetch_one(
            """
            SELECT j.*, a.label AS telegram_account_label
            FROM execution_jobs j
            LEFT JOIN telegram_accounts a ON a.id = j.telegram_account_id
            WHERE j.id = ?
            """,
            (int(job_id),),
        )
        return self._serialize_execution_job_row(row) if row else None

    def expire_due_jobs(self) -> int:
        now = _utc_now_iso()
        # 合并发送失败时保留待结算状态供窗口内重试；窗口结束才统一作废。
        due_condition = """status IN ('pending', 'failed') AND expire_at <= ?
            AND (status = 'pending' OR retry_policy_version=1 OR leg_key = 'group' OR send_with_job_id IS NOT NULL OR EXISTS (
                SELECT 1 FROM execution_jobs companion WHERE companion.send_with_job_id = execution_jobs.id))"""
        with self._connect() as conn:
            events = conn.execute(
                """
                SELECT DISTINCT progression_event_id
                FROM execution_jobs
                WHERE """ + due_condition + """
                  AND progression_event_id IS NOT NULL
                """,
                (now,),
            ).fetchall()
            cursor = conn.execute(
                """
                UPDATE execution_jobs
                SET status = 'expired',
                    error_message = CASE
                        WHEN error_message IS NULL OR trim(error_message) = '' THEN '任务已过期'
                        ELSE error_message
                    END,
                    updated_at = ?
                WHERE """ + due_condition,
                (now, now),
            )
            expired_count = int(cursor.rowcount or 0)
            for event in events:
                self._sync_progression_event_delivery_status(
                    conn, progression_event_id=int(event["progression_event_id"]),
                    now=now, void_reason="jobs_expired",
                )
        return expired_count

    def _sync_progression_event_delivery_status(
        self, conn: sqlite3.Connection, *, progression_event_id: int,
        now: str, void_reason: str = "jobs_not_delivered",
    ) -> None:
        event = conn.execute(
            "SELECT * FROM subscription_progression_events WHERE id = ?",
            (int(progression_event_id),),
        ).fetchone()
        if not event:
            return
        aggregate = conn.execute(
            """
            SELECT
                SUM(CASE WHEN status = 'delivered' THEN 1 ELSE 0 END) AS delivered_count,
                SUM(CASE WHEN status IN ('failed', 'expired', 'skipped', 'rejected') THEN 1 ELSE 0 END) AS terminal_count,
                COUNT(*) AS total_count
            FROM execution_jobs WHERE progression_event_id = ?
            """,
            (int(progression_event_id),),
        ).fetchone()
        delivered = int(aggregate["delivered_count"] or 0) > 0
        if not delivered:
            delivered = conn.execute(
                """
                SELECT 1 FROM execution_attempts a
                JOIN execution_jobs j ON j.id = a.job_id
                WHERE j.progression_event_id = ? AND a.delivery_status = 'delivered'
                LIMIT 1
                """,
                (int(progression_event_id),),
            ).fetchone() is not None
        context = _safe_json_loads(event["result_context_json"])
        unknown = conn.execute("SELECT 1 FROM execution_jobs WHERE progression_event_id=? AND status IN ('unconfirmed','sending') LIMIT 1", (int(progression_event_id),)).fetchone()
        retryable_new = conn.execute("SELECT 1 FROM execution_jobs WHERE progression_event_id=? AND status='failed' AND retry_eligible=1 AND retry_policy_version=1 AND expire_at>? LIMIT 1", (int(progression_event_id),now)).fetchone()
        if unknown:
            if context.get('delivery_state') != 'unconfirmed':
                conn.execute('UPDATE subscription_progression_events SET result_context_json=?,updated_at=? WHERE id=?',
                             (_safe_json_dumps({**context,'delivery_state':'unconfirmed'}),now,int(progression_event_id)))
            return
        retryable_combined = conn.execute(
            """SELECT 1 FROM execution_jobs j
               WHERE j.progression_event_id = ? AND j.status = 'failed' AND j.expire_at > ?
                 AND (j.send_with_job_id IS NOT NULL OR EXISTS (
                     SELECT 1 FROM execution_jobs companion WHERE companion.send_with_job_id = j.id))
               LIMIT 1""",
            (int(progression_event_id), now),
        ).fetchone()
        retryable_group = bool(_safe_json_loads(event["settlement_snapshot_json"]).get("group")) and conn.execute(
            "SELECT 1 FROM execution_jobs WHERE progression_event_id = ? AND status = 'failed' AND expire_at > ? LIMIT 1",
            (int(progression_event_id), now),
        ).fetchone()
        if delivered:
            # 成功回执可能晚于自动过期；已发送流水仍需结算，人工取消的流水不在此恢复。
            if (event["status"] == "pending"
                or (event["status"] == "placed" and context.get('delivery_state') == 'unconfirmed')
                or (event["status"] == "void" and context.get("void_reason") == "jobs_expired")
            ):
                if event['status']=='void' and event['execution_contract_version']==2 and event['risk_group_id']:
                    self._reopen_execution_risk_group(conn, event=dict(event), now=now)
                conn.execute(
                    "UPDATE subscription_progression_events SET status = 'placed', result_context_json = ?, updated_at = ? WHERE id = ?",
                    (_safe_json_dumps({k:v for k,v in context.items() if k not in ('delivery_state','void_reason')}), now, int(progression_event_id)),
                )
        elif (
            event["status"] == "pending"
            and not retryable_new
            and not retryable_combined
            and not retryable_group
            and int(aggregate["total_count"] or 0) > 0
            and int(aggregate["terminal_count"] or 0) == int(aggregate["total_count"])
        ):
            conn.execute(
                """
                UPDATE subscription_progression_events
                SET status = 'void', result_context_json = ?, updated_at = ?
                WHERE id = ? AND status = 'pending'
                """,
                (_safe_json_dumps({**context, "void_reason": void_reason}), now, int(progression_event_id)),
            )
            if event["auto_trigger_route_id"] is None:
                self._close_paused_subscription_runs_if_idle(
                    conn, subscription_id=int(event["subscription_id"]),
                    user_id=int(event["user_id"]), now=now,
                    reason="subscription_paused_after_void_event",
                )
        if event['execution_contract_version']==2 and event['risk_group_id']:
            unit=copy.copy(self);unit._transaction_connection=conn
            completed=unit.finalize_auto_trigger_risk_group(user_id=event['user_id'],group_id=event['risk_group_id'])
            if completed['group_complete']:
                unit.apply_auto_trigger_execution_risk(user_id=event['user_id'],group_id=event['risk_group_id'])
        from pc28touzhu.services.execution_observation import record_settlement
        record_settlement(conn,event_id=progression_event_id,now=now,funding_repository=self)
        if event['auto_trigger_rule_id'] is None:
            self._finish_manual_subscription_round(conn,subscription_id=event['subscription_id'],user_id=event['user_id'])

    def list_execution_jobs(
        self,
        *,
        user_id: Optional[int] = None,
        signal_id: Optional[int] = None,
        status: Optional[str] = None,
        limit: int = 100,
    ) -> list[Dict[str, Any]]:
        self.expire_due_jobs()
        conditions = []
        params: list[Any] = []
        if user_id is not None:
            conditions.append("j.user_id = ?")
            params.append(int(user_id))
        if signal_id is not None:
            conditions.append("j.signal_id = ?")
            params.append(int(signal_id))
        if status:
            conditions.append("j.status = ?")
            params.append(str(status))

        where_clause = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        query = """
            SELECT
                j.*,
                s.source_id AS source_id,
                s.lottery_type,
                s.issue_no,
                s.bet_type,
                s.bet_value,
                progression.status AS progression_status,
                progression.prediction_hit AS prediction_hit,
                progression.resolved_result_type AS financial_result,
                progression.net_delta AS net_delta,
                progression.result_context_json AS progression_result_context_json,
                t.target_key,
                t.target_name,
                a.label AS telegram_account_label,
                COALESCE(attempt_stats.attempt_count, 0) AS attempt_count,
                last_attempt.attempt_no AS last_attempt_no,
                last_attempt.delivery_status AS last_delivery_status,
                last_attempt.remote_message_id AS last_remote_message_id,
                last_attempt.error_message AS last_error_message,
                last_attempt.executed_at AS last_executed_at,
                last_attempt.executor_instance_id AS last_executor_instance_id
            FROM execution_jobs j
            JOIN normalized_signals s ON s.id = j.signal_id
            LEFT JOIN subscription_progression_events progression ON progression.id = j.progression_event_id
            JOIN delivery_targets t ON t.id = j.delivery_target_id
            LEFT JOIN telegram_accounts a ON a.id = j.telegram_account_id
            LEFT JOIN (
                SELECT
                    job_id,
                    COUNT(*) AS attempt_count,
                    MAX(id) AS last_attempt_id
                FROM execution_attempts
                GROUP BY job_id
            ) attempt_stats ON attempt_stats.job_id = j.id
            LEFT JOIN execution_attempts last_attempt ON last_attempt.id = attempt_stats.last_attempt_id
            %s
            ORDER BY j.id DESC
            LIMIT ?
        """ % where_clause
        rows = self._fetch_all(query, tuple(params + [max(1, min(int(limit or 100), 500))]))
        return [self._serialize_execution_job_row(row) for row in rows]

    def list_executor_instances(self, *, limit: int = 50) -> list[Dict[str, Any]]:
        query = """
            SELECT
                e.*,
                COALESCE(attempt_stats.total_attempt_count, 0) AS total_attempt_count,
                COALESCE(attempt_stats.delivered_attempt_count, 0) AS delivered_attempt_count,
                COALESCE(attempt_stats.failed_attempt_count, 0) AS failed_attempt_count,
                attempt_stats.last_executed_at AS last_executed_at,
                last_failure.executed_at AS last_failure_at,
                last_failure.delivery_status AS last_failure_status,
                last_failure.error_message AS last_failure_error_message
            FROM executor_instances e
            LEFT JOIN (
                SELECT
                    executor_instance_id,
                    COUNT(*) AS total_attempt_count,
                    SUM(CASE WHEN delivery_status = 'delivered' THEN 1 ELSE 0 END) AS delivered_attempt_count,
                    SUM(CASE WHEN delivery_status IN ('failed', 'expired', 'skipped') THEN 1 ELSE 0 END) AS failed_attempt_count,
                    MAX(executed_at) AS last_executed_at
                FROM execution_attempts
                GROUP BY executor_instance_id
            ) attempt_stats ON attempt_stats.executor_instance_id = e.executor_id
            LEFT JOIN (
                SELECT
                    executor_instance_id,
                    MAX(id) AS last_failure_id
                FROM execution_attempts
                WHERE delivery_status IN ('failed', 'expired', 'skipped')
                GROUP BY executor_instance_id
            ) failure_stats ON failure_stats.executor_instance_id = e.executor_id
            LEFT JOIN execution_attempts last_failure ON last_failure.id = failure_stats.last_failure_id
            ORDER BY e.last_seen_at DESC, e.executor_id ASC
            LIMIT ?
        """
        rows = self._fetch_all(query, (max(1, min(int(limit or 50), 200)),))
        return [self._serialize_executor_instance_row(row) for row in rows]

    def list_executor_attempts(self, *, executor_id: str, limit: int = 20) -> list[Dict[str, Any]]:
        rows = self._fetch_all(
            """
            SELECT *
            FROM execution_attempts
            WHERE executor_instance_id = ?
            ORDER BY executed_at DESC, id DESC
            LIMIT ?
            """,
            (str(executor_id), max(1, min(int(limit or 20), 200))),
        )
        return [self._serialize_execution_attempt_row(row) for row in rows]

    def get_platform_alert_record(self, alert_key: str) -> Optional[Dict[str, Any]]:
        row = self._fetch_one("SELECT * FROM platform_alert_records WHERE alert_key = ?", (str(alert_key),))
        return self._serialize_platform_alert_record_row(row) if row else None

    def list_platform_alert_records(self, *, status: Optional[str] = None, limit: int = 100) -> list[Dict[str, Any]]:
        if status:
            rows = self._fetch_all(
                """
                SELECT *
                FROM platform_alert_records
                WHERE status = ?
                ORDER BY updated_at DESC, id DESC
                LIMIT ?
                """,
                (str(status), max(1, min(int(limit or 100), 500))),
            )
        else:
            rows = self._fetch_all(
                """
                SELECT *
                FROM platform_alert_records
                ORDER BY updated_at DESC, id DESC
                LIMIT ?
                """,
                (max(1, min(int(limit or 100), 500)),),
            )
        return [self._serialize_platform_alert_record_row(row) for row in rows]

    def list_platform_alert_records_by_keys(self, alert_keys: list[str]) -> dict[str, Dict[str, Any]]:
        normalized_keys = [str(item) for item in alert_keys if str(item).strip()]
        if not normalized_keys:
            return {}
        placeholders = ",".join(["?"] * len(normalized_keys))
        rows = self._fetch_all(
            "SELECT * FROM platform_alert_records WHERE alert_key IN (%s)" % placeholders,
            tuple(normalized_keys),
        )
        return {
            str(row["alert_key"]): self._serialize_platform_alert_record_row(row)
            for row in rows
        }

    def sync_platform_alert_records(
        self,
        alerts: list[Dict[str, Any]],
        *,
        repeat_interval_seconds: int,
    ) -> list[Dict[str, Any]]:
        now = _utc_now_iso()
        normalized_repeat_interval_seconds = max(60, int(repeat_interval_seconds or 60))
        all_rows = self._fetch_all("SELECT * FROM platform_alert_records")
        rows_by_key = {str(row["alert_key"]): row for row in all_rows}
        active_rows = [row for row in all_rows if str(row.get("status") or "") == "active"]
        active_by_key = {str(row["alert_key"]): row for row in active_rows}
        current_keys = {str(item["alert_key"]) for item in alerts}
        pending_notifications: list[Dict[str, Any]] = []

        with self._connect() as conn:
            for alert in alerts:
                alert_key = str(alert["alert_key"])
                current = rows_by_key.get(alert_key)
                metadata_text = _safe_json_dumps(alert.get("metadata") or {})
                if current is None:
                    conn.execute(
                        """
                        INSERT INTO platform_alert_records(
                            alert_key, alert_type, severity, title, message,
                            metadata_json, status, first_seen_at, last_seen_at,
                            resolved_at, last_sent_at, send_count, occurrence_count,
                            last_error, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, 'active', ?, ?, NULL, NULL, 0, 1, NULL, ?, ?)
                        """,
                        (
                            alert_key,
                            str(alert["alert_type"]),
                            str(alert["severity"]),
                            str(alert["title"]),
                            str(alert["message"]),
                            metadata_text,
                            now,
                            now,
                            now,
                            now,
                        ),
                    )
                    pending_notifications.append({**alert, "notification_event": "firing"})
                    continue

                last_sent_at = current.get("last_sent_at")
                should_notify = False
                notification_event = "firing"
                if str(current.get("status") or "") != "active":
                    should_notify = True
                    notification_event = "firing"
                elif current.get("last_sent_at") in {None, ""}:
                    should_notify = True
                    notification_event = "firing"
                else:
                    elapsed = max(0, int((datetime.now(timezone.utc) - _parse_iso8601(last_sent_at)).total_seconds()))
                    if elapsed >= normalized_repeat_interval_seconds:
                        should_notify = True
                        notification_event = "reminder"

                conn.execute(
                    """
                    UPDATE platform_alert_records
                    SET alert_type = ?,
                        severity = ?,
                        title = ?,
                        message = ?,
                        metadata_json = ?,
                        status = 'active',
                        last_seen_at = ?,
                        resolved_at = NULL,
                        occurrence_count = occurrence_count + 1,
                        updated_at = ?
                    WHERE alert_key = ?
                    """,
                    (
                        str(alert["alert_type"]),
                        str(alert["severity"]),
                        str(alert["title"]),
                        str(alert["message"]),
                        metadata_text,
                        now,
                        now,
                        alert_key,
                    ),
                )
                if should_notify:
                    pending_notifications.append({**alert, "notification_event": notification_event})

            for alert_key, row in active_by_key.items():
                if alert_key in current_keys:
                    continue
                conn.execute(
                    """
                    UPDATE platform_alert_records
                    SET status = 'resolved',
                        resolved_at = ?,
                        last_seen_at = ?,
                        updated_at = ?
                    WHERE alert_key = ?
                    """,
                    (now, now, now, alert_key),
                )
                pending_notifications.append(
                    {
                        "alert_key": alert_key,
                        "alert_type": str(row["alert_type"]),
                        "severity": "info",
                        "title": "告警已恢复",
                        "message": str(row["title"]),
                        "metadata": _safe_json_loads(row.get("metadata_json")),
                        "notification_event": "resolved",
                    }
                )

        records_map = self.list_platform_alert_records_by_keys([str(item["alert_key"]) for item in pending_notifications])
        return [{**item, "record": records_map.get(str(item["alert_key"]))} for item in pending_notifications]

    def mark_platform_alert_sent(
        self,
        *,
        alert_key: str,
        error: Optional[str] = None,
        sent_at: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        now = sent_at or _utc_now_iso()
        with self._connect() as conn:
            if error:
                conn.execute(
                    """
                    UPDATE platform_alert_records
                    SET last_error = ?, updated_at = ?
                    WHERE alert_key = ?
                    """,
                    (str(error), now, str(alert_key)),
                )
            else:
                conn.execute(
                    """
                    UPDATE platform_alert_records
                    SET last_sent_at = ?,
                        send_count = send_count + 1,
                        last_error = NULL,
                        updated_at = ?
                    WHERE alert_key = ?
                    """,
                    (now, now, str(alert_key)),
                )
        return self.get_platform_alert_record(str(alert_key))

    def list_recent_execution_failures(
        self,
        *,
        user_id: Optional[int] = None,
        limit: int = 20,
    ) -> list[Dict[str, Any]]:
        self.expire_due_jobs()
        conditions = ["j.status IN ('failed', 'expired', 'skipped', 'rejected', 'unconfirmed')"]
        params: list[Any] = []
        if user_id is not None:
            conditions.append("j.user_id = ?")
            params.append(int(user_id))

        query = """
            SELECT
                j.id AS job_id,
                j.user_id,
                j.signal_id,
                j.delivery_target_id,
                j.telegram_account_id,
                j.status AS job_status,
                j.retry_policy_version,
                j.retry_eligible,
                j.expire_at,
                progression.status AS progression_status,
                j.planned_message_text,
                s.lottery_type,
                s.issue_no,
                s.bet_type,
                s.bet_value,
                t.target_key,
                t.target_name,
                a.label AS telegram_account_label,
                fail_attempt.executor_instance_id,
                fail_attempt.attempt_no,
                fail_attempt.delivery_status,
                fail_attempt.remote_message_id,
                fail_attempt.error_message,
                fail_attempt.executed_at,
                attempt_stats.attempt_count,
                fail_attempt.raw_result
            FROM execution_jobs j
            JOIN normalized_signals s ON s.id = j.signal_id
            LEFT JOIN subscription_progression_events progression ON progression.id = j.progression_event_id
            JOIN delivery_targets t ON t.id = j.delivery_target_id
            LEFT JOIN telegram_accounts a ON a.id = j.telegram_account_id
            JOIN (
                SELECT
                    job_id,
                    COUNT(*) AS attempt_count
                FROM execution_attempts
                GROUP BY job_id
            ) attempt_stats ON attempt_stats.job_id = j.id
            JOIN (
                SELECT
                    job_id,
                    MAX(id) AS last_failure_id
                FROM execution_attempts
                WHERE delivery_status IN ('failed', 'expired', 'skipped', 'rejected', 'unconfirmed')
                GROUP BY job_id
            ) failure_stats ON failure_stats.job_id = j.id
            JOIN execution_attempts fail_attempt ON fail_attempt.id = failure_stats.last_failure_id
            WHERE %s
            ORDER BY fail_attempt.executed_at DESC, fail_attempt.id DESC
            LIMIT ?
        """ % " AND ".join(conditions)
        rows = self._fetch_all(query, tuple(params + [max(1, min(int(limit or 20), 200))]))
        return [self._serialize_execution_failure_row(row) for row in rows]

    def requeue_auto_retry_jobs(self, *, max_attempts, base_delay_seconds, limit=100):
        self.expire_due_jobs()
        now_dt = datetime.now(timezone.utc)
        now = _format_iso8601(now_dt)
        budget = _format_iso8601(now_dt + timedelta(seconds=10))
        requeued = []
        with self.transaction() as unit:
            conn = unit._transaction_connection
            # Filter exhausted, expired and ineligible rows BEFORE LIMIT. Only
            # explicitly classified new failures participate, never old history.
            rows = conn.execute("""
                SELECT j.*, (SELECT COUNT(*) FROM execution_attempts a WHERE a.job_id=j.id) attempt_count,
                    (SELECT a.executed_at FROM execution_attempts a WHERE a.job_id=j.id ORDER BY a.id DESC LIMIT 1) last_executed_at
                FROM execution_jobs j
                WHERE j.status='failed' AND j.retry_eligible=1 AND j.retry_policy_version=1
                  AND j.send_with_job_id IS NULL AND j.expire_at>?
                  AND (SELECT COUNT(*) FROM execution_attempts a WHERE a.job_id=j.id) < ?
                  AND NOT EXISTS (SELECT 1 FROM execution_attempts a WHERE a.job_id=j.id AND a.delivery_status IN ('delivered','unconfirmed','rejected'))
                  AND (j.progression_event_id IS NULL OR EXISTS (SELECT 1 FROM subscription_progression_events e WHERE e.id=j.progression_event_id AND e.status='pending'))
                ORDER BY last_executed_at,j.id
            """, (budget,max(1,int(max_attempts)))).fetchall()
            for row in rows:
                count = int(row['attempt_count'])
                retry_at = _parse_iso8601(row['last_executed_at']) + timedelta(seconds=max(5,int(base_delay_seconds)) * 2 ** max(0,count-1))
                if retry_at > now_dt:
                    continue
                members = self._delivery_job_ids(conn, row['id'])
                if not unit._delivery_still_allowed(conn, members):
                    continue
                if len(members)>1 and not self._combined_delivery_can_retry(conn,members):
                    continue
                conn.executemany("UPDATE execution_jobs SET status='pending',execute_after=?,retry_eligible=0,error_message=NULL,updated_at=? WHERE id=? AND status='failed'",
                                 [(now,now,member) for member in members])
                requeued.append({'job_id':row['id'],'attempt_count':count,'retry_at':_format_iso8601(retry_at),
                                 'execute_after':now,'expire_at':row['expire_at']})
                if len(requeued)>=max(1,min(int(limit),500)):
                    break
        return requeued

    @staticmethod
    def _delivery_identity(conn, target, account_id):
        account = conn.execute('SELECT session_path FROM telegram_accounts WHERE id=?',(account_id,)).fetchone() if account_id else None
        return {'target_key':target['target_key'] if target else None,
                'target_account_id':target['telegram_account_id'] if target else None,
                'account_id':account_id, 'session_path':account['session_path'] if account else None,
                'protocol':normalize_protocol(_safe_json_loads(target['betting_protocol_json'])) if target else {}}

    def _delivery_still_allowed(self, conn, members, *, allow_unattempted_placed=False):
        reference=_utc_now_iso()
        for member in members:
            row = conn.execute("SELECT * FROM execution_jobs WHERE id=?", (member,)).fetchone()
            if not row or row['status'] not in ('pending','failed','sending'):
                return False
            target = conn.execute('SELECT * FROM delivery_targets WHERE id=?', (row['delivery_target_id'],)).fetchone()
            if not target or target['status'] != 'active':
                return False
            event = conn.execute('SELECT * FROM subscription_progression_events WHERE id=?',
                                 (row['progression_event_id'],)).fetchone() if row['progression_event_id'] else None
            from_rule = bool(event and event['auto_trigger_rule_id'])
            if row['subscription_id'] and target['dispatch_mode'] not in ('shared','rule_only' if from_rule else 'direct_only'):
                return False
            if row['subscription_id'] and not from_rule:
                unit=copy.copy(self);unit._transaction_connection=conn
                if not unit.subscription_allows_direct_dispatch(subscription_id=row['subscription_id'],user_id=row['user_id']):
                    return False
            identity = _safe_json_loads(row['delivery_identity_json'])
            if identity and identity != DatabaseRepository._delivery_identity(conn,target,row['telegram_account_id']):
                return False
            if row['telegram_account_id']:
                account = conn.execute('SELECT status FROM telegram_accounts WHERE id=?', (row['telegram_account_id'],)).fetchone()
                if not account or account['status'] != 'active':
                    return False
            if row['progression_event_id']:
                event = conn.execute("SELECT * FROM subscription_progression_events WHERE id=?", (row['progression_event_id'],)).fetchone()
                if not event:
                    return False
                if event['auto_trigger_rule_id']:
                    from pc28touzhu.services.execution_observation import trial_verdict
                    if not trial_verdict(conn,user_id=event['user_id'],rule_id=event['auto_trigger_rule_id'],now=reference)['allowed']:
                        return False
                if event['status'] != 'pending':
                    if not (allow_unattempted_placed and event['status'] == 'placed'
                            and not conn.execute('SELECT 1 FROM execution_attempts WHERE job_id=? LIMIT 1',(member,)).fetchone()):
                        return False
                if event['auto_trigger_rule_run_id']:
                    run = conn.execute('SELECT status FROM auto_trigger_rule_runs WHERE id=?',(event['auto_trigger_rule_run_id'],)).fetchone()
                    if not run or run['status']!='active':
                        return False
                if event['auto_trigger_runtime_run_id']:
                    table=('subscription_runtime_runs' if event['execution_contract_version']==2 and event['auto_trigger_route_id'] is None
                           else 'auto_trigger_route_subscription_runtime_runs')
                    run = conn.execute('SELECT status FROM '+table+' WHERE id=?',(event['auto_trigger_runtime_run_id'],)).fetchone()
                    if not run or run['status']!='active':
                        return False
                if event['execution_contract_version']==2:
                    unit=copy.copy(self);unit._transaction_connection=conn
                    verdict=unit.execution_admission(user_id=event['user_id'],rule_id=event['auto_trigger_rule_id'],
                        route_id=int(event['auto_trigger_route_id'] or 0),subscription_id=event['subscription_id'],
                        issue_no=event['issue_no'],decision_at=reference,exclude_event_ids=[event['id']],
                        rule_run_id=event['auto_trigger_rule_run_id'],risk_group_id=event['risk_group_id'],
                        dispatch_batch=_safe_json_loads(event['execution_snapshot_json']).get('dispatch_batch_id'))
                    if not verdict['allowed']:return False
                    permission=dict(checked_at=reference,admission_stat_date=verdict['admission_day'],
                                    risk_revisions=verdict['risk_revisions'])
                    conn.execute('UPDATE subscription_progression_events SET execution_permission_json=? WHERE id=?',
                                 (_safe_json_dumps(permission),event['id']))
            if row['auto_trigger_route_id']:
                route = conn.execute('SELECT status FROM auto_trigger_rule_routes WHERE id=?',(row['auto_trigger_route_id'],)).fetchone()
                if not route or route['status']!='active':
                    return False
            elif row['subscription_id']:
                subscription = conn.execute('SELECT status FROM user_subscriptions WHERE id=?',(row['subscription_id'],)).fetchone()
                if not subscription or subscription['status']!='active':
                    return False
        return True

    def list_dispatch_candidates(self, signal_id: int) -> list[Dict[str, Any]]:
        query = """
            SELECT
                s.id AS signal_id,
                s.source_id,
                s.issue_no,
                s.bet_type,
                s.bet_value,
                s.lottery_type,
                s.normalized_payload,
                s.published_at,
                us.id AS subscription_id,
                us.user_id,
                us.strategy_json,
                dt.id AS delivery_target_id,
                dt.telegram_account_id,
                dt.template_id,
                dt.executor_type,
                dt.target_key,
                dt.target_name
            FROM normalized_signals s
            JOIN user_subscriptions us ON us.source_id = s.source_id
            JOIN delivery_targets dt ON dt.user_id = us.user_id
            LEFT JOIN telegram_accounts ta ON ta.id = dt.telegram_account_id
            LEFT JOIN subscription_financial_state sfs ON sfs.subscription_id = us.id
            WHERE s.id = ?
              AND s.status = 'ready'
              AND us.status = 'active'
              AND us.launch_mode IN ('legacy','direct','manual_once')
              AND s.id > us.direct_after_signal_id
              AND (
                  COALESCE(sfs.threshold_status, '') = ''
                  OR COALESCE(sfs.threshold_scope, 'subscription') <> 'subscription'
              )
              AND dt.status = 'active'
              AND (dt.telegram_account_id IS NULL OR ta.status = 'active')
            ORDER BY us.user_id ASC, dt.id ASC
        """
        rows = self._fetch_all(query, (int(signal_id),))
        items = []
        for row in rows:
            row["normalized_payload"] = _safe_json_loads(row.get("normalized_payload"))
            row["strategy_json"] = _safe_json_loads(row.get("strategy_json"))
            items.append(row)
        return items

    def list_active_auto_trigger_route_dispatch_candidates(self, signal_id: int) -> list[Dict[str, Any]]:
        query = """
            SELECT
                r.*,
                dt.target_key,
                dt.target_name,
                dt.status AS target_status,
                dt.executor_type,
                dt.template_id AS target_template_id,
                dt.telegram_account_id,
                ta.label AS telegram_account_label,
                ta.status AS telegram_account_status,
                s.id AS signal_id,
                s.source_id,
                s.issue_no,
                s.bet_type,
                s.bet_value,
                s.lottery_type,
                s.normalized_payload,
                s.published_at,
                us.id AS subscription_id,
                us.strategy_json,
                run.id AS runtime_run_id,
                run.started_signal_id AS runtime_started_signal_id,
                run.play_filter_json AS runtime_play_filter_json,
                started_signal.bet_type AS started_signal_bet_type,
                rr.id AS rule_run_id,
                rr.stat_date AS stat_date,
                rule.action_json AS rule_action_json
            FROM normalized_signals s
            JOIN user_subscriptions us ON us.source_id = s.source_id
            JOIN auto_trigger_route_subscription_runtime_runs run
              ON run.subscription_id = us.id
             AND run.user_id = us.user_id
             AND run.status = 'active'
            JOIN auto_trigger_rule_routes r
              ON r.id = run.route_id
             AND r.rule_id = run.rule_id
             AND r.user_id = run.user_id
            JOIN auto_trigger_rules rule
              ON rule.id = r.rule_id
             AND rule.user_id = r.user_id
            JOIN delivery_targets dt ON dt.id = r.delivery_target_id
            LEFT JOIN telegram_accounts ta ON ta.id = dt.telegram_account_id
            LEFT JOIN normalized_signals started_signal ON started_signal.id = run.started_signal_id
            LEFT JOIN auto_trigger_route_subscription_financial_state route_financial
              ON route_financial.route_id = r.id
             AND route_financial.subscription_id = us.id
            JOIN auto_trigger_rule_runs rr
              ON rr.id = COALESCE(run.auto_trigger_rule_run_id, (
                SELECT latest_run.id
                FROM auto_trigger_rule_runs latest_run
                WHERE latest_run.rule_id = r.rule_id
                  AND latest_run.subscription_id = us.id
                  AND latest_run.user_id = us.user_id
                  AND latest_run.status <> 'blocked'
                  AND latest_run.started_at <= run.started_at
                ORDER BY latest_run.started_at DESC, latest_run.id DESC
                LIMIT 1
              ))
            WHERE s.id = ?
              AND s.status = 'ready'
              AND us.status IN ('active', 'standby')
              AND us.launch_mode IN ('legacy','automatic')
              AND rule.status = 'active'
              AND rr.status = 'active'
              AND r.status = 'active'
              AND dt.status = 'active'
              AND (dt.telegram_account_id IS NULL OR ta.status = 'active')
              AND COALESCE(route_financial.threshold_status, '') = ''
            ORDER BY us.user_id ASC, r.sort_order ASC, r.id ASC
        """
        rows = self._fetch_all(query, (int(signal_id),))
        items: list[Dict[str, Any]] = []
        for row in rows:
            route = self._serialize_auto_trigger_rule_route_row(row)
            starter = row.get("runtime_started_signal_id")
            if starter is None:
                # 只开轮尚无首单的会话，允许之后的新一期进入重试扫描；不把启动时
                # 已开奖的旧信号补成首单。真实started_signal_id在首次建leg时再写入。
                session = self.get_auto_trigger_cycle_session(
                    rule_id=int(route["rule_id"]), subscription_id=int(row["subscription_id"]), user_id=int(route["user_id"]),
                ) or {}
                if session.get("status") == "running" and int(session.get("active_run_id") or 0) == int(row.get("rule_run_id") or 0):
                    if self._cycle_issue_not_newer(row.get("issue_no"), session.get("last_start_issue")):
                        continue
                    starter = int(row["signal_id"])
            items.append(
                {
                    "signal_id": int(row["signal_id"]),
                    "source_id": int(row["source_id"]),
                    "issue_no": str(row.get("issue_no") or ""),
                    "bet_type": str(row.get("bet_type") or ""),
                    "bet_value": str(row.get("bet_value") or ""),
                    "lottery_type": str(row.get("lottery_type") or ""),
                    "normalized_payload": _safe_json_loads(row.get("normalized_payload")),
                    "published_at": row.get("published_at"),
                    "subscription_id": int(row["subscription_id"]),
                    "user_id": int(route["user_id"]),
                    "strategy_json": _safe_json_loads(row.get("strategy_json")),
                    "route": route,
                    "runtime_run_id": int(row["runtime_run_id"]),
                    "runtime_started_signal_id": starter,
                    "runtime_play_filter": _safe_json_loads(row.get("runtime_play_filter_json")),
                    "started_signal_bet_type": str(row.get("started_signal_bet_type") or ""),
                    "rule_run_id": int(row["rule_run_id"]) if row.get("rule_run_id") is not None else None,
                    "stat_date": str(row.get("stat_date") or ""),
                    "rule_action": _safe_json_loads(row.get("rule_action_json")),
                }
            )
        return items

    def list_pending_auto_trigger_route_signals(self, *, created_after: str, limit: int = 50) -> list[int]:
        # 只扫描已启动路由的最新信号；一个目标已发送，不妨碍另一个目标等待结算后补派。
        rows = self._fetch_all(
            """
            SELECT DISTINCT s.id
            FROM auto_trigger_route_subscription_runtime_runs run
            JOIN user_subscriptions us ON us.id = run.subscription_id AND us.user_id = run.user_id
            JOIN signal_sources src ON src.id = us.source_id AND src.status = 'active'
            JOIN auto_trigger_rule_routes r ON r.id = run.route_id AND r.rule_id = run.rule_id
            JOIN auto_trigger_rules rule ON rule.id = run.rule_id AND rule.status = 'active'
            JOIN normalized_signals s ON s.source_id = us.source_id
            WHERE run.status = 'active'
              AND us.status IN ('active', 'standby')
              AND us.launch_mode IN ('legacy','automatic') AND r.status = 'active'
              AND s.status = 'ready' AND s.lottery_type = 'pc28'
              AND s.created_at >= ? AND s.id >= COALESCE(run.started_signal_id, 0)
              AND NOT EXISTS (
                  SELECT 1 FROM normalized_signals newer
                  WHERE newer.source_id = s.source_id AND newer.bet_type = s.bet_type
                    AND newer.status = 'ready' AND newer.id > s.id
              )
              AND NOT EXISTS (
                  SELECT 1 FROM execution_jobs j
                  WHERE j.signal_id = s.id AND j.subscription_id = us.id
                    AND j.delivery_target_id = r.delivery_target_id
              )
            ORDER BY s.id DESC LIMIT ?
            """,
            (str(created_after), max(1, min(int(limit), 500))),
        )
        return [int(row["id"]) for row in rows]

    def list_dispatch_candidates_for_subscription(self, signal_id: int, *, subscription_id: int) -> list[Dict[str, Any]]:
        query = """
            SELECT
                s.id AS signal_id,
                s.source_id,
                s.issue_no,
                s.bet_type,
                s.bet_value,
                s.lottery_type,
                s.normalized_payload,
                s.published_at,
                us.id AS subscription_id,
                us.user_id,
                us.strategy_json,
                dt.id AS delivery_target_id,
                dt.telegram_account_id,
                dt.template_id,
                dt.executor_type,
                dt.target_key,
                dt.target_name
            FROM normalized_signals s
            JOIN user_subscriptions us ON us.source_id = s.source_id
            JOIN delivery_targets dt ON dt.user_id = us.user_id
            LEFT JOIN telegram_accounts ta ON ta.id = dt.telegram_account_id
            LEFT JOIN subscription_financial_state sfs ON sfs.subscription_id = us.id
            WHERE s.id = ?
              AND us.id = ?
              AND s.status = 'ready'
              AND us.status = 'active'
              AND us.launch_mode IN ('legacy','direct','manual_once')
              AND s.id > us.direct_after_signal_id
              AND (
                  COALESCE(sfs.threshold_status, '') = ''
                  OR COALESCE(sfs.threshold_scope, 'subscription') <> 'subscription'
              )
              AND dt.status = 'active'
              AND (dt.telegram_account_id IS NULL OR ta.status = 'active')
            ORDER BY dt.id ASC
        """
        rows = self._fetch_all(query, (int(signal_id), int(subscription_id)))
        items = []
        for row in rows:
            row["normalized_payload"] = _safe_json_loads(row.get("normalized_payload"))
            row["strategy_json"] = _safe_json_loads(row.get("strategy_json"))
            items.append(row)
        return items

    def execution_job_exists_for_target(
        self,
        *,
        signal_id: int,
        subscription_id: int,
        delivery_target_id: int,
        from_route: bool,
    ) -> bool:
        # 所有派单路径共享同一个 claim；from_route 保留在接口中兼容旧调用方。
        row = self._fetch_one(
            """
            SELECT 1 FROM execution_jobs
            WHERE signal_id = ? AND subscription_id = ? AND delivery_target_id = ?
            LIMIT 1
            """,
            (int(signal_id), int(subscription_id), int(delivery_target_id)),
        )
        return row is not None

    def mark_signal_dispatch_blocked(
        self,
        signal_id: int,
        *,
        reason: str,
        verdict: Optional[dict] = None,
    ) -> None:
        # 被封盘闸拦截的信号留标记：重试扫描据此补派，verdict 快照留作核查凭据
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE normalized_signals
                SET dispatch_blocked_at = ?,
                    dispatch_block_reason = ?,
                    dispatch_block_verdict_json = ?
                WHERE id = ?
                """,
                (
                    now,
                    str(reason or ""),
                    _safe_json_dumps(verdict if isinstance(verdict, dict) else {}),
                    int(signal_id),
                ),
            )

    def clear_signal_dispatch_blocked(self, signal_id: int) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE normalized_signals
                SET dispatch_blocked_at = NULL,
                    dispatch_block_reason = NULL,
                    dispatch_block_verdict_json = NULL
                WHERE id = ? AND dispatch_blocked_at IS NOT NULL
                """,
                (int(signal_id),),
            )

    def list_blocked_dispatch_signals(
        self,
        *,
        published_after: str,
        limit: int = 50,
    ) -> list[int]:
        rows = self._fetch_all(
            """
            SELECT ns.id
            FROM normalized_signals ns
            WHERE ns.status = 'ready'
              AND ns.dispatch_blocked_at IS NOT NULL
              AND ns.published_at >= ?
              AND NOT EXISTS (
                  SELECT 1 FROM execution_jobs j WHERE j.signal_id = ns.id
              )
            ORDER BY ns.id ASC
            LIMIT ?
            """,
            (str(published_after or ""), max(1, int(limit))),
        )
        return [int(row["id"]) for row in rows]

    def get_latest_ready_signal_for_source(
        self,
        *,
        source_id: int,
        issue_no: Optional[str] = None,
        bet_type: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        normalized_bet_type = str(bet_type or "").strip()
        if issue_no and normalized_bet_type:
            row = self._fetch_one(
                """
                SELECT * FROM normalized_signals
                WHERE source_id = ? AND issue_no = ? AND bet_type = ? AND status = 'ready'
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(source_id), str(issue_no), normalized_bet_type),
            )
        elif issue_no:
            row = self._fetch_one(
                """
                SELECT * FROM normalized_signals
                WHERE source_id = ? AND issue_no = ? AND status = 'ready'
                ORDER BY id DESC
                LIMIT 1
                """,
                (int(source_id), str(issue_no)),
            )
        elif normalized_bet_type:
            row = self._fetch_one(
                """
                SELECT * FROM normalized_signals
                WHERE source_id = ? AND bet_type = ? AND status = 'ready'
                ORDER BY CAST(COALESCE(NULLIF(issue_no, ''), '0') AS INTEGER) DESC, id DESC
                LIMIT 1
                """,
                (int(source_id), normalized_bet_type),
            )
        else:
            row = self._fetch_one(
                """
                SELECT * FROM normalized_signals
                WHERE source_id = ? AND status = 'ready'
                ORDER BY CAST(COALESCE(NULLIF(issue_no, ''), '0') AS INTEGER) DESC, id DESC
                LIMIT 1
                """,
                (int(source_id),),
            )
        return self._serialize_signal_row(row) if row else None

    def create_execution_job_record(
        self,
        *,
        user_id: int,
        signal_id: int,
        subscription_id: Optional[int] = None,
        progression_event_id: Optional[int] = None,
        auto_trigger_route_id: Optional[int] = None,
        delivery_target_id: int,
        telegram_account_id: Optional[int] = None,
        executor_type: str,
        idempotency_key: str,
        planned_message_text: str,
        stake_plan: Optional[dict],
        execute_after: str,
        expire_at: str,
        status: str = "pending",
        leg_key: Optional[str] = None,
    ) -> Dict[str, Any]:
        existing = self._fetch_one(
            "SELECT * FROM execution_jobs WHERE user_id = ? AND idempotency_key = ?",
            (int(user_id), idempotency_key),
        )
        if existing:
            return {"created": False, "job": self.get_execution_job(int(existing["id"])) or {}}

        job_id = self.create_execution_job(
            user_id=user_id,
            signal_id=signal_id,
            subscription_id=subscription_id,
            progression_event_id=progression_event_id,
            auto_trigger_route_id=auto_trigger_route_id,
            delivery_target_id=delivery_target_id,
            telegram_account_id=telegram_account_id,
            executor_type=executor_type,
            idempotency_key=idempotency_key,
            planned_message_text=planned_message_text,
            stake_plan=stake_plan,
            execute_after=execute_after,
            expire_at=expire_at,
            status=status,
            leg_key=leg_key,
        )
        return {"created": True, "job": self.get_execution_job(job_id) or {}}

    def combine_roll_execution_jobs(self, job_ids: list[int]) -> None:
        """绑定尚未发送的过关两腿；必须与派单处于同一事务。历史任务不自动合并。"""
        if self._transaction_connection is None:
            raise ValueError("合并过关任务必须在派单事务内完成")
        conn = self._transaction_connection
        if len(job_ids) != 2 or len(set(job_ids)) != 2:
            raise ValueError("合并过关任务需要完整的主注和辅助注")
        rows = conn.execute("SELECT * FROM execution_jobs WHERE id IN (?, ?)", tuple(job_ids)).fetchall()
        legs = {row["leg_key"]: dict(row) for row in rows}
        if set(legs) != {"main", "aux"}:
            raise ValueError("合并过关任务需要完整的主注和辅助注")
        main, aux = legs["main"], legs["aux"]
        for key in ("user_id", "signal_id", "subscription_id", "auto_trigger_route_id",
                    "delivery_target_id", "telegram_account_id", "executor_type", "execute_after", "expire_at"):
            if main[key] != aux[key]:
                raise ValueError("合并过关任务归属或发送窗口不一致")
        if main["send_with_job_id"] is None and aux["send_with_job_id"] == main["id"]:
            return
        if any(row["status"] != "pending" or row["send_with_job_id"] is not None
               or _safe_json_loads(row["stake_plan_json"]).get("mode") != "win_streak_roll" for row in rows):
            raise ValueError("只能合并尚未发送的过关任务")
        if conn.execute("SELECT 1 FROM execution_attempts WHERE job_id IN (?, ?) LIMIT 1", tuple(job_ids)).fetchone():
            raise ValueError("已有发送记录的任务不能合并")
        conn.execute("UPDATE execution_jobs SET send_with_job_id = ? WHERE id = ?", (main["id"], aux["id"]))

    @staticmethod
    def _combined_delivery_can_retry(conn: sqlite3.Connection, job_ids: list[int]) -> bool:
        rows = conn.execute(
            """SELECT j.status, e.status AS event_status FROM execution_jobs j
               JOIN subscription_progression_events e ON e.id = j.progression_event_id
               WHERE j.id IN (?, ?)""", tuple(job_ids),
        ).fetchall()
        # 结束、停止或重置轮次后不能再发送该轮的失败投注。
        return len(rows) == 2 and all(row["status"] == "failed" and row["event_status"] == "pending" for row in rows)

    @staticmethod
    def _delivery_job_ids(conn: sqlite3.Connection, job_id: int) -> list[int]:
        """一次 Telegram 发送对应的账务任务；从任意一腿都定位到同一组。"""
        row = conn.execute("SELECT COALESCE(send_with_job_id, id) AS leader FROM execution_jobs WHERE id = ?", (job_id,)).fetchone()
        if not row:
            return [job_id]
        return [int(item["id"]) for item in conn.execute(
            "SELECT id FROM execution_jobs WHERE id = ? OR send_with_job_id = ? ORDER BY id",
            (row["leader"], row["leader"]),
        ).fetchall()]

    # ====== Executor-facing APIs ======

    def validate_execution_claim(self, job_id, executor_id, token):
        strict_pc28 = trusted_issue_enabled()
        draw_clock = None
        if strict_pc28:
            try:
                draw_clock = get_pc28_draw_clock()
            except Exception:
                draw_clock = None
        with self._connect() as conn:
            row = conn.execute(
                """SELECT j.*, s.source_id AS signal_source_id, s.issue_no AS signal_issue_no,
                          s.lottery_type AS signal_lottery_type, src.source_type AS signal_source_type
                   FROM execution_jobs j
                   JOIN normalized_signals s ON s.id=j.signal_id
                   JOIN signal_sources src ON src.id=s.source_id
                   WHERE j.id=?""",
                (int(job_id),),
            ).fetchone()
            if not row or not token or row['claim_token'] != token or row['claim_executor'] != executor_id:
                return {'allowed': False, 'reason': 'claim_mismatch'}
            now = datetime.now(timezone.utc)
            valid = (
                row['status'] == 'sending' and row['claim_until']
                and _parse_iso8601(row['claim_until']) > now
                and _parse_iso8601(row['expire_at']) > now
                and self._delivery_still_allowed(
                    conn, self._delivery_job_ids(conn, int(job_id)), allow_unattempted_placed=True,
                )
            )
            if valid and strict_pc28 and guarded_source(
                {'source_type': row['signal_source_type']}, str(row['signal_lottery_type'] or ''),
            ):
                verdict = execution_issue_window(
                    issue_no=row['signal_issue_no'], draw_clock=draw_clock, now=now, strict=True,
                )
                if not verdict.get('allowed'):
                    reason = str(verdict.get('reason') or 'issue_not_current')
                    members = self._delivery_job_ids(conn, int(job_id))
                    if reason == 'trusted_draw_unavailable':
                        conn.executemany(
                            "UPDATE execution_jobs SET status='pending', claim_token=NULL, claim_until=NULL, "
                            "claim_executor=NULL, error_message='等待可信 PC28 开奖时钟', updated_at=? "
                            "WHERE id=? AND status='sending'",
                            [(_format_iso8601(now), member) for member in members],
                        )
                    else:
                        conn.executemany(
                            "UPDATE execution_jobs SET status='expired', retry_eligible=0, claim_token=NULL, "
                            "claim_until=NULL, claim_executor=NULL, error_message='PC28 目标期已不再是当前可执行期', "
                            "updated_at=? WHERE id=? AND status IN ('sending','pending','failed')",
                            [(_format_iso8601(now), member) for member in members],
                        )
                        event_ids = conn.execute(
                            f"SELECT DISTINCT progression_event_id FROM execution_jobs "
                            f"WHERE id IN ({','.join('?' for _ in members)}) AND progression_event_id IS NOT NULL",
                            members,
                        ).fetchall() if members else []
                        for event in event_ids:
                            self._sync_progression_event_delivery_status(
                                conn, progression_event_id=int(event['progression_event_id']),
                                now=_format_iso8601(now), void_reason='pc28_issue_no_longer_current',
                            )
                    return {'allowed': False, 'reason': reason, 'issue_window': verdict}
            return {'allowed': bool(valid), 'reason': 'ok' if valid else 'job_no_longer_executable'}


    def claim_ready_jobs(self, executor_id, limit=10):
        instance = self._fetch_one('SELECT capabilities FROM executor_instances WHERE executor_id=?',(executor_id,))
        if not instance or not _safe_json_loads(instance['capabilities']).get('betting_acceptance_v1'):
            return [item for item in self.pull_ready_jobs(executor_id,limit)
                    if (item['target']['metadata']['betting_protocol'].get('mode') or 'legacy')=='legacy']
        claimed=[]
        with self.transaction() as unit:
            conn=unit._transaction_connection
            now=datetime.now(timezone.utc)
            expired=conn.execute("SELECT id,progression_event_id FROM execution_jobs WHERE status='sending' AND claim_until<=?",(_format_iso8601(now),)).fetchall()
            for row in expired:
                conn.execute("UPDATE execution_jobs SET status='unconfirmed',acceptance_status='unconfirmed',error_message='执行领取超时，需核对是否已发送',updated_at=? WHERE id=?",(_format_iso8601(now),row['id']))
                if row['progression_event_id']:
                    unit._sync_progression_event_delivery_status(conn,progression_event_id=row['progression_event_id'],now=_format_iso8601(now))
            for item in unit.pull_ready_jobs(executor_id,100):
                leader=int(item['job_id']);members=self._delivery_job_ids(conn,leader)
                if not unit._delivery_still_allowed(conn,members,allow_unattempted_placed=True):
                    conn.executemany("UPDATE execution_jobs SET status='expired',error_message='业务已停止，禁止发送',updated_at=? WHERE id=?", [(_format_iso8601(now),m) for m in members])
                    for member in members:
                        event = conn.execute('SELECT progression_event_id FROM execution_jobs WHERE id=?',(member,)).fetchone()
                        if event['progression_event_id']:
                            unit._sync_progression_event_delivery_status(conn,progression_event_id=event['progression_event_id'],now=_format_iso8601(now))
                    continue
                current=conn.execute('SELECT * FROM execution_jobs WHERE id=?',(leader,)).fetchone()
                fingerprint=hashlib.sha256(_safe_json_dumps([item['telegram_account'],item['target'],item['issue_no'],item['message_text']]).encode()).hexdigest()
                if current['send_fingerprint'] and current['send_fingerprint']!=fingerprint:
                    conn.executemany("UPDATE execution_jobs SET status='unconfirmed',error_message='发送目标或内容变化，需核对原任务' WHERE id=?",[(m,) for m in members])
                    continue
                token=secrets.token_hex(16)
                random_id=current['telegram_random_id'] or str(secrets.randbits(63) or 1)
                attempt_no=conn.execute('SELECT COALESCE(MAX(attempt_no),0)+1 FROM execution_attempts WHERE job_id=?',(leader,)).fetchone()[0]
                conn.executemany("UPDATE execution_jobs SET status='sending',claim_token=?,claim_until=?,claim_executor=?,telegram_random_id=?,send_fingerprint=? WHERE id=? AND status='pending'",
                    [(token,_format_iso8601(now+timedelta(seconds=60)),executor_id,random_id,fingerprint,m) for m in members])
                item.update(attempt_token=token,attempt_no=attempt_no,telegram_random_id=random_id)
                from pc28touzhu.services.execution_observation import record_delivery
                for member in members:
                    record_delivery(conn,job_id=member,now=_format_iso8601(now),identity='claim:%s:%s'%(member,attempt_no),attempt_no=attempt_no)
                claimed.append(item)
                if len(claimed) >= max(1,min(int(limit),100)):
                    break
        return claimed

    def pull_ready_jobs(self, executor_id: str, limit: int = 10) -> list[Dict[str, Any]]:
        strict_pc28 = trusted_issue_enabled()
        draw_clock = None
        if strict_pc28:
            try:
                draw_clock = get_pc28_draw_clock()
            except Exception:
                draw_clock = None
        self.expire_due_jobs()
        now = _utc_now_iso()
        limit = max(1, min(int(limit or 10), 100))
        query = """
            SELECT
                j.id AS job_id,
                s.id AS signal_id,
                s.source_id,
                src.source_type,
                s.lottery_type,
                s.issue_no,
                s.bet_type,
                s.bet_value,
                j.planned_message_text || CASE WHEN companion.id IS NOT NULL
                    THEN ' ' || companion.planned_message_text ELSE '' END AS message_text,
                j.stake_plan_json AS stake_plan_json,
                companion.stake_plan_json AS companion_stake_plan_json,
                j.idempotency_key,
                j.execute_after,
                j.expire_at,
                j.betting_protocol_json,
                t.executor_type AS target_type,
                t.target_key AS target_key,
                t.target_name AS target_name,
                a.id AS telegram_account_id,
                a.label AS telegram_account_label,
                a.phone AS telegram_account_phone,
                a.session_path AS telegram_account_session_path
            FROM execution_jobs j
            JOIN normalized_signals s ON s.id = j.signal_id
            JOIN signal_sources src ON src.id = s.source_id
            JOIN delivery_targets t ON t.id = j.delivery_target_id
            LEFT JOIN telegram_accounts a ON a.id = j.telegram_account_id
            LEFT JOIN execution_jobs companion ON companion.send_with_job_id = j.id
            WHERE j.status = 'pending'
              AND j.send_with_job_id IS NULL
              AND (companion.id IS NULL OR (companion.status = 'pending'
                   AND companion.execute_after <= ? AND companion.expire_at > ?))
              AND j.execute_after <= ?
              AND j.expire_at > ?
              AND t.status = 'active'
              AND (j.telegram_account_id IS NULL OR a.status = 'active')
            ORDER BY j.execute_after ASC, j.id ASC
            LIMIT ?
        """
        with self._connect() as conn:
            rows = conn.execute(query, (now, now, now, now, limit)).fetchall()
            items: list[Dict[str, Any]] = []
            for row in rows:
                progression = conn.execute('SELECT e.execution_contract_version,e.auto_trigger_rule_id,e.user_id FROM execution_jobs j '
                    'LEFT JOIN subscription_progression_events e ON e.id=j.progression_event_id WHERE j.id=?',
                    (row['job_id'],)).fetchone()
                if progression and progression['auto_trigger_rule_id']:
                    from pc28touzhu.services.execution_observation import trial_verdict
                    if not trial_verdict(conn,user_id=progression['user_id'],rule_id=progression['auto_trigger_rule_id'],now=now)['allowed']:
                        continue
                if progression and progression['execution_contract_version']==2 and not self._delivery_still_allowed(
                        conn,self._delivery_job_ids(conn,int(row['job_id'])),allow_unattempted_placed=True):
                    continue
                if strict_pc28 and guarded_source(
                    {"source_type": row["source_type"]}, str(row["lottery_type"] or "")
                ):
                    verdict = execution_issue_window(
                        issue_no=row["issue_no"], draw_clock=draw_clock, strict=True,
                    )
                    if not verdict.get("allowed"):
                        # Never send a stale/mismatched simulator task. Keep it retryable
                        # only when the independent clock is temporarily unavailable.
                        if verdict.get("reason") != "trusted_draw_unavailable":
                            members = self._delivery_job_ids(conn, int(row["job_id"]))
                            conn.executemany(
                                "UPDATE execution_jobs SET status='expired', "
                                "error_message='PC28 目标期已不再是当前可执行期', updated_at=? "
                                "WHERE id=? AND status='pending'",
                                [(now, member) for member in members],
                            )
                        continue
                stake_plan = _safe_json_loads(row["stake_plan_json"])
                if row["companion_stake_plan_json"]:
                    companion_stake = _safe_json_loads(row["companion_stake_plan_json"])
                    stake_plan["amount"] = round(float(stake_plan.get("amount") or 0) + float(companion_stake.get("amount") or 0), 2)
                items.append(
                    {
                        "job_id": str(row["job_id"]),
                        "signal_id": str(row["signal_id"]),
                        "lottery_type": str(row["lottery_type"]),
                        "issue_no": str(row["issue_no"]),
                        "bet_type": str(row["bet_type"]),
                        "bet_value": str(row["bet_value"]),
                        "message_text": str(row["message_text"] or ""),
                        "stake_plan": stake_plan,
                        "target": {
                            "type": str(row["target_type"]),
                            "key": str(row["target_key"]),
                            "name": str(row["target_name"] or ""),
                            "metadata": {"betting_protocol": normalize_protocol(_safe_json_loads(row['betting_protocol_json']))},
                        },
                        "telegram_account": (
                            {
                                "id": int(row["telegram_account_id"]),
                                "label": str(row["telegram_account_label"] or ""),
                                "phone": str(row["telegram_account_phone"] or ""),
                                "session_path": str(row["telegram_account_session_path"] or ""),
                            }
                            if row["telegram_account_id"] is not None
                            else None
                        ),
                        "idempotency_key": str(row["idempotency_key"]),
                        "execute_after": str(row["execute_after"]),
                        "expire_at": str(row["expire_at"]),
                    }
                )
            return items

    def retry_execution_job(self, *, job_id: int, user_id: int) -> Dict[str, Any]:
        with self.transaction() as unit:
            return unit._retry_execution_job(job_id=job_id, user_id=user_id)

    def _retry_execution_job(self, *, job_id, user_id):
        self.expire_due_jobs()
        with self._connect() as conn:
            row = conn.execute('SELECT * FROM execution_jobs WHERE id=? AND user_id=?',(int(job_id),int(user_id))).fetchone()
            if not row:
                raise ValueError('execution_job 不存在')
            members = self._delivery_job_ids(conn,int(job_id))
            now = datetime.now(timezone.utc)
            if (row['status']!='failed' or not row['retry_eligible'] or row['retry_policy_version']!=1
                    or (_parse_iso8601(row['expire_at'])-now).total_seconds()<10
                    or not self._delivery_still_allowed(conn,members)):
                raise ValueError('任务不支持安全重试：已过期、结果未确认、旧任务或业务已结束')
            if len(members)>1 and not self._combined_delivery_can_retry(conn,members):
                raise ValueError('合并任务必须完整且仍在原发送窗口内')
            for member in members:
                count=conn.execute('SELECT COUNT(*) FROM execution_attempts WHERE job_id=?',(member,)).fetchone()[0]
                if count >= max(1,int(os.getenv('AUTO_RETRY_MAX_ATTEMPTS','3'))):
                    raise ValueError('任务已达到最大尝试次数')
                if conn.execute("SELECT 1 FROM execution_attempts WHERE job_id=? AND delivery_status IN ('delivered','unconfirmed','rejected')",(member,)).fetchone():
                    raise ValueError('已有成功或未确认的回执，禁止重发')
            conn.executemany("UPDATE execution_jobs SET status='pending',retry_eligible=0,execute_after=?,updated_at=?,error_message=NULL WHERE id=? AND status='failed'",
                             [(_format_iso8601(now),_format_iso8601(now),member) for member in members])
        return self.get_execution_job(int(job_id)) or {}

    def report_job_result(
        self,
        job_id: str,
        executor_id: str,
        attempt_no: int,
        delivery_status: str,
        remote_message_id: Optional[str],
        executed_at: str,
        raw_result: Optional[Dict[str, Any]],
        error_message: Optional[str],
    ) -> Dict[str, Any]:
        normalized_job_id = str(job_id).strip()
        if not normalized_job_id.isdigit():
            raise ValueError('job_id 不合法')
        now = _utc_now_iso()
        raw = dict(raw_result or {})
        observation_reported_status=delivery_status
        token = raw.get('attempt_token')
        with self.transaction() as unit:
            conn=unit._transaction_connection
            members=self._delivery_job_ids(conn,int(job_id))
            leader=conn.execute('SELECT * FROM execution_jobs WHERE id=(SELECT COALESCE(send_with_job_id,id) FROM execution_jobs WHERE id=?)',(int(job_id),)).fetchone()
            if not leader:
                raise ValueError('execution_job 不存在')
            if token and conn.execute('SELECT 1 FROM execution_attempts WHERE job_id=? AND attempt_token=? AND executor_instance_id=?',(leader['id'],token,executor_id)).fetchone():
                return {'job_id':normalized_job_id,'executor_id':executor_id,'delivery_status':leader['status'],'duplicate':True}
            if token and conn.execute('SELECT 1 FROM execution_deferred_reports WHERE job_id=? AND attempt_token=? AND executor_id=?',(leader['id'],token,executor_id)).fetchone():
                return {'job_id':normalized_job_id,'executor_id':executor_id,'delivery_status':leader['status'],'duplicate':True}
            if leader['claim_token']:
                if token != leader['claim_token'] or executor_id != leader['claim_executor']:
                    raise ValueError('执行领取标识不匹配')
            if conn.execute('''SELECT 1 FROM execution_ignored_reports
                    WHERE leader_job_id=? AND executor_id=? AND attempt_token=? AND attempt_no=?''',
                    (leader['id'],executor_id,str(token or ''),int(attempt_no))).fetchone():
                return {'job_id':normalized_job_id,'executor_id':executor_id,'delivery_status':leader['status'],'duplicate':True,'ignored':True}
            verified_reconciliation=conn.execute('''SELECT 1 FROM execution_reconciliation_audits
                WHERE leader_job_id=? AND delivery_status IN ('delivered','rejected')
                  AND outcome IN ('transport_confirmed','accepted','rejected') LIMIT 1''',(leader['id'],)).fetchone()
            if verified_reconciliation and leader['status'] in ('delivered','rejected'):
                # The original attempt can finish after a lease-expiry reconciliation.
                # Keep it outside effective attempts: a stale reported 'delivered'
                # must not override verified rejection in later aggregate queries.
                conn.execute('''INSERT INTO execution_ignored_reports
                    (leader_job_id,executor_id,attempt_token,attempt_no,reported_status,effective_status,
                     remote_message_id,raw_result_json,error_message,executed_at,created_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?)''',
                    (leader['id'],executor_id,str(token or ''),int(attempt_no),delivery_status,leader['status'],
                     remote_message_id,_safe_json_dumps(raw),error_message,executed_at,now))
                from pc28touzhu.services.execution_observation import record_delivery
                record_delivery(conn,job_id=leader['id'],now=now,identity='ignored:%s:%s'%(leader['id'],attempt_no),
                    reported_status=delivery_status,executed_at=executed_at,ignored=True,attempt_no=attempt_no)
                return {'job_id':normalized_job_id,'executor_id':executor_id,'delivery_status':leader['status'],'ignored':True}
            if conn.execute("SELECT 1 FROM execution_attempts WHERE job_id IN (%s) AND delivery_status='delivered' LIMIT 1" % ','.join('?' for _ in members),members).fetchone() and delivery_status!='delivered':
                from pc28touzhu.services.execution_observation import record_delivery
                record_delivery(conn,job_id=leader['id'],now=now,identity='ignored:%s:%s:%s'%(leader['id'],attempt_no,delivery_status),
                    reported_status=delivery_status,executed_at=executed_at,ignored=True,attempt_no=attempt_no)
                return {'job_id':normalized_job_id,'executor_id':executor_id,'delivery_status':'delivered','ignored':True}
            if delivery_status=='pending':
                if token and raw.get('deferred') and leader['status'] in ('pending','expired'):
                    return {'job_id':normalized_job_id,'executor_id':executor_id,'delivery_status':'pending','duplicate':True}
                if not token or not raw.get('deferred') or leader['status']!='sending':
                    raise ValueError('只有未开始发送的领取可以延期')
                conn.execute('INSERT INTO execution_deferred_reports VALUES (?,?,?)',(leader['id'],token,executor_id))
                conn.executemany("UPDATE execution_jobs SET status='pending',execute_after=?,claim_until=NULL,error_message=?,updated_at=? WHERE id=?",
                    [(_format_iso8601(datetime.now(timezone.utc)+timedelta(seconds=5)),error_message,now,m) for m in members])
                return {'job_id':normalized_job_id,'executor_id':executor_id,'delivery_status':'pending'}
            protocol=normalize_protocol(_safe_json_loads(leader['betting_protocol_json']))
            acceptance = raw.get('acceptance') or {}
            if not isinstance(acceptance, dict):
                raise ValueError('acceptance 必须是对象')
            signal = conn.execute('SELECT issue_no FROM normalized_signals WHERE id=?',(leader['signal_id'],)).fetchone()
            acceptance_valid = bool(acceptance.get('reply_message_id') and remote_message_id
                                   and str(acceptance.get('reply_to')) == str(remote_message_id))
            if protocol['mode']!='legacy' and delivery_status=='delivered' and not (
                    acceptance.get('state')=='accepted' and acceptance_valid
                    and str(acceptance.get('issue_no'))==str(signal['issue_no'])
                    and acceptance.get('target_round_id')):
                delivery_status='unconfirmed'
                error_message='消息已送达，但投注受理尚未确认'
                acceptance = {**acceptance, 'state':'unconfirmed', 'reason':'invalid_acceptance_evidence'}
            elif protocol['mode']!='legacy' and delivery_status=='rejected' and not acceptance_valid:
                delivery_status='unconfirmed'
                error_message='收到拒单状态，但无法核对其对应消息'
                acceptance = {**acceptance, 'state':'unconfirmed', 'reason':'invalid_rejection_evidence'}
            retryable=bool(delivery_status=='failed' and raw.get('retryable') is True
                           and raw.get('failure_stage') in ('connect','send_rpc')
                           and (raw['failure_stage']=='connect' or str(raw.get('telegram_random_id'))==leader['telegram_random_id'])
                           and token and leader['retry_policy_version']==1)
            for member in members:
                count=conn.execute('SELECT COUNT(*) FROM execution_attempts WHERE job_id=?',(member,)).fetchone()[0]
                remaining=(_parse_iso8601(leader['expire_at'])-datetime.now(timezone.utc)).total_seconds()
                max_attempts=max(1,int(os.getenv('AUTO_RETRY_MAX_ATTEMPTS','3')))
                delay=max(5,int(os.getenv('AUTO_RETRY_BASE_DELAY_SECONDS','30'))) * 2 ** count
                eligible=retryable and count+1<max_attempts and remaining>delay+10
                conn.execute("UPDATE execution_jobs SET status=?,retry_eligible=?,acceptance_status=?,delivery_evidence_json=?,error_message=?,updated_at=? WHERE id=?",
                    (delivery_status,int(eligible),acceptance.get('state','unconfirmed' if delivery_status=='unconfirmed' else ''),_safe_json_dumps(raw),error_message,now,member))
                conn.execute("INSERT INTO execution_attempts(job_id,executor_instance_id,attempt_no,delivery_status,remote_message_id,raw_result,error_message,executed_at,attempt_token) VALUES (?,?,?,?,?,?,?,?,?)",
                    (member,executor_id,int(attempt_no),delivery_status,remote_message_id,_safe_json_dumps(raw),error_message,executed_at,token))
            # Aggregate only after every member has changed; a combined group
            # never temporarily looks partially accepted or partially rejected.
            for event in conn.execute('SELECT DISTINCT progression_event_id FROM execution_jobs WHERE id IN (%s)' % ','.join('?' for _ in members),members):
                if event['progression_event_id']:
                    unit._sync_progression_event_delivery_status(conn,progression_event_id=event['progression_event_id'],now=now)
            from pc28touzhu.services.execution_observation import record_report
            record_report(conn,members=members,now=now,reported_status=observation_reported_status,
                executed_at=executed_at,attempt_no=attempt_no,funding_repository=unit)
        return {'job_id':normalized_job_id,'executor_id':executor_id,'delivery_status':delivery_status}

    def upsert_executor_heartbeat(
        self,
        executor_id: str,
        version: str,
        capabilities: Optional[Dict[str, Any]],
        status: str,
        last_seen_at: str,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        capabilities_text = _safe_json_dumps(capabilities or {})
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO executor_instances (
                    executor_id, version, capabilities, status, last_seen_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(executor_id) DO UPDATE SET
                    version = excluded.version,
                    capabilities = excluded.capabilities,
                    status = excluded.status,
                    last_seen_at = excluded.last_seen_at,
                    updated_at = excluded.updated_at
                """,
                (
                    executor_id,
                    version,
                    capabilities_text,
                    status,
                    last_seen_at,
                    now,
                ),
            )

        return {
            "executor_id": executor_id,
            "version": version,
            "capabilities": capabilities or {},
            "status": status,
            "last_seen_at": last_seen_at,
            "updated_at": now,
        }
