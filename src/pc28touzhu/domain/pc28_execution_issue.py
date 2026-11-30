"""Current-issue guard scoped to the simulator's PC28 execution feed."""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

from pc28touzhu.domain.pc28_issue_window import (
    PC28_ISSUE_INTERVAL_SECONDS,
    _parse_iso_z,
    evaluate_pc28_issue_dispatch_window,
)

SIMULATOR_SOURCE_TYPE = 'ai_trading_simulator_export'


def trusted_issue_enabled() -> bool:
    return os.getenv('PC28_TRUSTED_SIMULATOR_EXECUTION', '').strip().lower() in {'1', 'true', 'yes', 'on'}


def guarded_source(source: dict | None, lottery_type: str = 'pc28') -> bool:
    return (
        trusted_issue_enabled()
        and lottery_type == 'pc28'
        and (source or {}).get('source_type') == SIMULATOR_SOURCE_TYPE
    )


def trusted_target_issue(clock: dict | None, *, now: datetime | None = None) -> str:
    if not clock or clock.get('verified_pc28') is not True or clock.get('stale'):
        return ''
    now = now or datetime.now(timezone.utc)
    latest = str(clock.get('latest_issue_no') or '')
    opened = _parse_iso_z(clock.get('latest_open_time'))
    if not latest.isascii() or not latest.isdigit() or not opened:
        return ''
    elapsed = (now - opened).total_seconds()
    if not 0 <= elapsed < PC28_ISSUE_INTERVAL_SECONDS:
        return ''
    return str(int(latest) + 1)


def execution_issue_window(*, issue_no: Any, draw_clock: dict | None, now=None, strict=False) -> dict:
    verdict = evaluate_pc28_issue_dispatch_window(issue_no=issue_no, draw_clock=draw_clock, now=now)
    if not strict:
        return verdict
    expected = trusted_target_issue(draw_clock, now=now)
    if not expected:
        return {**verdict, 'allowed': False, 'reason': 'trusted_draw_unavailable'}
    if str(issue_no or '') != expected:
        reason = 'issue_already_drawn' if verdict.get('reason') == 'issue_already_drawn' else 'issue_not_current'
        return {**verdict, 'allowed': False, 'reason': reason, 'expected_issue_no': expected}
    return verdict
