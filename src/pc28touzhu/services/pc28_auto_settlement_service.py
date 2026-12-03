"""PC28 自动结算后台轮询服务。"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from pc28touzhu.domain.win_streak_roll import apply_period_outcome, resolve_day_close_action
from pc28touzhu.services.pc28_draw_service import Fetcher, fetch_pc28_recent_draws_deep
from pc28touzhu.services.platform_service import (
    collect_pending_pc28_progressions,
    estimate_pc28_draw_fetch_limit,
    resolve_pending_pc28_progressions_from_draws,
)


# 一条腿只有到了终态，才能拿它的净盈亏推进玩法周期。
# 关键：placed 表示消息已发出、开奖还没到（此时 net_delta 还是 0），
# 早期版本在这里只排除 pending，导致周期在开奖前就结账，净盈亏恒按 0 记，
# 连赢计数、滚仓注码、止盈止损全部失效。
TERMINAL_CYCLE_LEG_STATUSES = ("settled", "void")


def _apply_auto_cycle_stop_evidence(repository: Any, row: dict, state: dict,
                                   settlement_stat_date: str = '', leg_events=None) -> dict:
    """Close an automatic roll state from its owning financial/day ledger.

    The roll algorithm owns streak/balance stops. Automatic route/rule risk owns
    additional stops, so the cycle mirror must read their persisted evidence
    before finishing the shared run. Daily evidence takes precedence over a
    same-issue roll outcome; an unexplained stopped run stays manual/blocked.
    """
    owner = {key: int(row[key]) for key in ("rule_id", "subscription_id", "user_id")}
    route_id = int(row.get("route_id") or 0)
    run = repository.get_auto_trigger_rule_run(int(row.get("rule_run_id") or 0)) or {}
    stat_date = str(run.get("stat_date") or row.get("stat_date") or "")
    rule = repository.get_auto_trigger_rule(owner["rule_id"]) or {}
    daily_control = rule.get("daily_risk_control") if isinstance(rule.get("daily_risk_control"), dict) else {}
    v2=daily_control.get('execution_contract_version')==2
    if run.get('stop_reason')=='manual_stop':
        state.update(status='stopped',stop_reason='manual_stop',stop_scope='manual');return state
    if daily_control.get("stat_date_basis") in ('settlement','draw') and settlement_stat_date:
        stat_date = settlement_stat_date
    if stat_date:
        rule_day = repository.get_auto_trigger_rule_daily_stat(
            rule_id=owner["rule_id"], user_id=owner["user_id"], stat_date=stat_date,
            **({'contract_version':2} if v2 else {}))
        if rule_day.get("status") == "stopped":
            reason = str(rule_day.get("stopped_reason") or "daily_risk_stopped")
            if (not v2 and state.get('status')=='stopped' and
                    {'win_streak_target':'cycle_target_hit','balance_depleted':'cycle_balance_depleted'}.get(state.get('stop_reason'))==reason):
                return state  # Preserve the cycle cause when its own close-day marker is mirrored back.
            if reason in {"profit_target_hit", "loss_limit_hit"}:
                reason += "_day"
            state.update(status="stopped", stop_reason=reason,
                         **({'blocked_stat_date':stat_date,'stop_scope':'rule'} if v2 else {}))
            return state
        if route_id:
            route_day = repository.get_auto_trigger_route_daily_stat(
                route_id=route_id, user_id=owner["user_id"], stat_date=stat_date,
                **({'contract_version':2} if v2 else {}))
            if route_day.get("status") == "stopped":
                reason = str(route_day.get("stopped_reason") or "daily_risk_stopped")
                if (not v2 and state.get('status')=='stopped' and
                        {'win_streak_target':'cycle_target_hit','balance_depleted':'cycle_balance_depleted'}.get(state.get('stop_reason'))==reason):
                    return state
                if reason in {"profit_target_hit", "loss_limit_hit"}:
                    reason += "_day"
                state.update(status="stopped", stop_reason=reason,
                             **({'blocked_stat_date':stat_date,'stop_scope':'route'} if v2 else {}))
                return state
    if state.get("status") == "stopped":
        return state
    if v2 and leg_events:
        runtime = repository.get_execution_runtime_for_event(
            user_id=owner['user_id'], progression_event_id=leg_events[0]['id'])
        if (runtime and runtime.get('stop_scope') == 'round' and
                runtime.get('end_reason') in ('profit_target_hit', 'loss_limit_hit')):
            suffix = 'profit_target' if runtime['end_reason'] == 'profit_target_hit' else 'loss_limit'
            state.update(status='stopped', stop_reason=('route_round_' if route_id else 'round_') + suffix,
                         stop_scope='round', cause_event_id=runtime.get('cause_event_id'))
            return state
    if not v2 and route_id and hasattr(repository, "get_auto_trigger_route_subscription_financial_state"):
        financial = repository.get_auto_trigger_route_subscription_financial_state(
            route_id=route_id, subscription_id=owner["subscription_id"], user_id=owner["user_id"])
        threshold = str(financial.get("threshold_status") or "")
        if threshold in {"profit_target_hit", "loss_limit_hit"}:
            suffix = "profit_target" if threshold == "profit_target_hit" else "loss_limit"
            state.update(status="stopped", stop_reason="route_round_" + suffix)
            return state
    if run.get("status") == "stopped":
        reason = str(run.get("stop_reason") or "manual_stop")
        state.update(status="stopped", stop_reason=reason)
    return state


def _first_leg_value(leg_events: List[Dict[str, Any]], key: str) -> Any:
    for event in leg_events:
        value = (event or {}).get(key)
        if value not in (None, "", 0):
            return value
    return None


def _close_cycle_day(repository: Any, *, action: Dict[str, Any], leg_events: List[Dict[str, Any]], pending: Dict[str, Any]) -> Dict[str, Any]:
    """过关达标 / 爆仓收工：把停止写到规则（或路由）当日统计，复用既有派单与评估闸门。"""
    rule_id = int(pending.get("rule_id") or 0) or int(_first_leg_value(leg_events, "auto_trigger_rule_id") or 0)
    route_id = int(pending.get("route_id") or 0) or int(_first_leg_value(leg_events, "auto_trigger_route_id") or 0)
    rule_stat_date = str(pending.get("rule_stat_date") or "") or str(_first_leg_value(leg_events, "auto_trigger_stat_date") or "")
    user_id = int(pending.get("user_id") or 0) or int(_first_leg_value(leg_events, "user_id") or 0)
    reason = str(action.get("reason") or "cycle_stopped")
    outcome = {"closed": False, "scope": str(action.get("scope") or "rule"), "reason": reason}
    if not rule_stat_date:
        outcome["skipped_reason"] = "no_stat_date"
        return outcome
    try:
        if str(action.get("scope") or "rule") == "route" and route_id and hasattr(repository, "stop_auto_trigger_route_day"):
            repository.stop_auto_trigger_route_day(
                route_id=int(route_id), user_id=user_id, stat_date=rule_stat_date, reason=reason,
            )
            outcome.update({"closed": True, "route_id": int(route_id), "stat_date": rule_stat_date})
            return outcome
        if rule_id and hasattr(repository, "stop_auto_trigger_rule_day_for_cycle"):
            repository.stop_auto_trigger_rule_day_for_cycle(
                rule_id=int(rule_id), user_id=user_id, stat_date=rule_stat_date, reason=reason,
            )
            outcome.update({"closed": True, "rule_id": int(rule_id), "stat_date": rule_stat_date})
            return outcome
        outcome["skipped_reason"] = "no_rule_day_target"
    except Exception as exc:  # 收工失败不能影响周期状态推进
        outcome["error"] = str(exc) or exc.__class__.__name__
    return outcome


def _resolve_pending_win_streak_cycles(repository: Any) -> Dict[str, Any]:
    """过关滚仓玩法：两腿都到终态（settled / void）后，推进玩法周期状态（余额/连赢/止盈止损）。

    只有全部腿终态才结账，并带上规则 / 路由信息，收工时按 stop_policy 决定是否当天收口。
    """
    if not hasattr(repository, "list_pending_win_streak_cycles"):
        return {"resolved_count": 0, "waiting_count": 0, "closed_day_count": 0, "items": []}
    items: List[Dict[str, Any]] = []
    waiting_count = 0
    closed_day_count = 0
    for candidate in repository.list_pending_win_streak_cycles():
        if candidate.get("scope") == "blocked":
            waiting_count += 1
            continue  # 迁移归属不明的原始快照不能被当作手动周期结算覆盖。
        with repository.transaction() as unit:
            automatic = candidate.get("scope") == "auto"
            owner = {key: int(candidate[key]) for key in ("rule_id", "subscription_id", "user_id", "route_id")} if automatic else {}
            row = unit.get_auto_trigger_cycle_state(**owner) if automatic else unit.get_subscription_cycle_state(subscription_id=int(candidate["subscription_id"]))
            if not row or not row.get("pending_plan"):
                continue
            pending = row.get("pending_plan") or {}
            leg_event_ids = [int(i) for i in (pending.get("leg_event_ids") or [])]
            if not leg_event_ids:
                continue
            leg_events = [unit.get_progression_event(event_id) for event_id in leg_event_ids]
            if any(event is None for event in leg_events):
                waiting_count += 1
                continue
            if any(not unit.is_terminal_cycle_event(event) if hasattr(unit, 'is_terminal_cycle_event')
                   else str(event.get("status") or "pending") not in TERMINAL_CYCLE_LEG_STATUSES for event in leg_events):
                waiting_count += 1
                continue
            policy = row.get("policy") or {}
            snapshot_state = pending.get("state") or {}
            stake_total = float(pending.get("stake_total") or 0)
            # net_delta 对 hit/miss/refund 都满足：返还额 = 注码 + 净盈亏；
            # void（消息过期未发出）净盈亏为 0，等于该腿退本、没有真正上注。
            payout_total = round(sum(
                float(event.get("stake_amount") or 0) + float(event.get("net_delta") or 0)
                for event in leg_events
            ), 2)
            all_void = all(event['status'] in ('void','cancelled') for event in leg_events)
            new_state = dict(snapshot_state) if all_void else apply_period_outcome(policy, snapshot_state, stake_total=stake_total, payout_total=payout_total)
            day_close = resolve_day_close_action(policy, new_state)
            close_result: Dict[str, Any] = {"closed": False}
            if day_close.get("close_day") and (not automatic or (policy.get("_cycle_policy") or {}).get("mode", "legacy") == "legacy"):
                payload = dict(pending)
                payload.setdefault("user_id", int(row["user_id"]))
                close_result = _close_cycle_day(
                    unit, action=day_close, leg_events=leg_events, pending=payload,
                )
                if close_result.get("closed"):
                    closed_day_count += 1
            if automatic:
                settlement_dates = []
                for event in leg_events:
                    if (event or {}).get('execution_contract_version')==2:
                        if event.get('accounting_stat_date'):settlement_dates.append(event['accounting_stat_date'])
                        continue
                    value = (event or {}).get("settled_at")
                    if value:
                        from pc28touzhu.services import auto_trigger_service as ats
                        resolved_day = ats._stat_date_from_iso(value)
                        if resolved_day:
                            settlement_dates.append(resolved_day)
                settlement_stat_date = max(settlement_dates) if settlement_dates else ""
                new_state = _apply_auto_cycle_stop_evidence(
                    unit, row, new_state, settlement_stat_date=settlement_stat_date, leg_events=leg_events)
                if any(event.get('execution_contract_version')==2 for event in leg_events):
                    new_state['last_accounting_stat_date']=settlement_stat_date
                unit.upsert_auto_trigger_cycle_state(**owner, rule_run_id=row.get("rule_run_id"),
                    state=new_state, policy=policy, pending_plan=None)
                from pc28touzhu.services.auto_trigger_cycle_service import finish_roll_session
                close_result = finish_roll_session(unit, {**row, **new_state}, completed_issue_no=str(pending.get("issue_no") or ""))
            else:
                unit.upsert_subscription_cycle_state(
                    subscription_id=int(row["subscription_id"]), user_id=int(row["user_id"]),
                    state=new_state, policy=policy, pending_plan=None,
                )
            items.append({
                "subscription_id": int(row["subscription_id"]),
                "issue_no": str(pending.get("issue_no") or ""),
                "net_pnl": round(payout_total - stake_total, 2),
                "balance": new_state.get("balance"),
                "win_streak": new_state.get("win_streak"),
                "status": new_state.get("status"),
                "stop_reason": new_state.get("stop_reason"),
                "cycles_today": new_state.get("cycles_today"),
                "day_closed": bool(new_state.get("day_closed")),
                "day_close": close_result,
            })
    return {
        "resolved_count": len(items),
        "waiting_count": waiting_count,
        "closed_day_count": closed_day_count,
        "items": items,
    }


def _pending_progression_entries(repository: Any, *, user_id: int) -> List[Dict[str, Any]]:
    return collect_pending_pc28_progressions(repository, user_id=int(user_id))


def run_pc28_auto_settlement_cycle(
    repository: Any,
    *,
    draw_limit: int = 60,
    fetcher: Optional[Fetcher] = None,
) -> Dict[str, Any]:
    from pc28touzhu.services.cycle_recovery_service import detach_expired_delivery_cycles, resolve_archived_cycles
    recovery = detach_expired_delivery_cycles(repository)
    archive_resolution = resolve_archived_cycles(repository)
    users = repository.list_users() if hasattr(repository, "list_users") else []
    pending_users: List[Dict[str, Any]] = []
    pending_count = 0
    pending_entries_all: List[Dict[str, Any]] = []
    for user in users:
        user_id = int(user.get("id") or 0)
        if user_id <= 0:
            continue
        user_pending_entries = _pending_progression_entries(repository, user_id=user_id)
        user_pending_count = len(user_pending_entries)
        if user_pending_count <= 0:
            continue
        pending_users.append({"id": user_id, "pending_count": user_pending_count, "username": str(user.get("username") or "")})
        pending_count += user_pending_count
        pending_entries_all.extend(user_pending_entries)

    cycle_resolution = _resolve_pending_win_streak_cycles(repository)
    if pending_count <= 0:
        return {
            "skipped": True,
            "reason": "no_pending_progressions",
            "summary": {
                "user_count": 0,
                "pending_count": 0,
                "resolved_count": 0,
                "hit_count": 0,
                "refund_count": 0,
                "miss_count": 0,
                "unmatched_count": 0,
                "cycle_resolved_count": cycle_resolution.get("resolved_count", 0),
                "cycle_waiting_count": cycle_resolution.get("waiting_count", 0),
                "cycle_closed_day_count": cycle_resolution.get("closed_day_count", 0),
            },
            "users": [],
            "cycle_items": list(cycle_resolution.get("items") or []),
            "draw_source": "",
            "cycle_recovery": recovery,
            "archive_resolution": archive_resolution,
        }

    fetch_result = fetch_pc28_recent_draws_deep(
        limit=estimate_pc28_draw_fetch_limit(pending_entries_all, base_limit=max(10, int(draw_limit or 60))),
        fetcher=fetcher,
    )
    draw_items = list(fetch_result.get("items") or [])
    draw_source = str(fetch_result.get("source") or "")
    results = []
    summary = {
        "user_count": len(pending_users),
        "pending_count": pending_count,
        "resolved_count": 0,
        "hit_count": 0,
        "refund_count": 0,
        "miss_count": 0,
        "unmatched_count": 0,
        "cycle_resolved_count": int(cycle_resolution.get("resolved_count") or 0),
        "cycle_waiting_count": int(cycle_resolution.get("waiting_count") or 0),
        "cycle_closed_day_count": int(cycle_resolution.get("closed_day_count") or 0),
    }
    for user in pending_users:
        resolved = resolve_pending_pc28_progressions_from_draws(
            repository,
            user_id=int(user["id"]),
            draw_items=draw_items,
            draw_source=draw_source,
            observed_at=fetch_result.get('observed_at'),
        )
        result_summary = resolved.get("summary") if isinstance(resolved.get("summary"), dict) else {}
        summary["resolved_count"] += int(result_summary.get("resolved_count") or 0)
        summary["hit_count"] += int(result_summary.get("hit_count") or 0)
        summary["refund_count"] += int(result_summary.get("refund_count") or 0)
        summary["miss_count"] += int(result_summary.get("miss_count") or 0)
        summary["unmatched_count"] += int(result_summary.get("unmatched_count") or 0)
        results.append(
            {
                "user_id": int(user["id"]),
                "username": str(user.get("username") or ""),
                "summary": result_summary,
                "items": list(resolved.get("items") or []),
                "unmatched": list(resolved.get("unmatched") or []),
            }
        )
    return {
        "skipped": False,
        "reason": "",
        "summary": summary,
        "users": results,
        "cycle_items": list(cycle_resolution.get("items") or []),
        "draw_source": draw_source,
        "cycle_recovery": recovery,
        "archive_resolution": resolve_archived_cycles(repository),
    }
