#!/usr/bin/env python3
"""Archive one known bad simulator issue and expire its unsent tasks. Dry-run unless --apply."""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path
from datetime import datetime, timezone

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))

from pc28touzhu.executor.db_repository import DatabaseRepository

TABLE = 'pc28_quarantined_execution_signals'
SOURCE_TYPE = 'ai_trading_simulator_export'
IN_FLIGHT = {'sending', 'unconfirmed', 'delivered', 'rejected'}


def _signals(conn, issue):
    return [dict(row) for row in conn.execute(
        '''SELECT s.*, src.source_type
           FROM normalized_signals s
           JOIN signal_sources src ON src.id=s.source_id
           WHERE s.lottery_type='pc28' AND s.issue_no=?
             AND src.source_type=? AND s.status <> 'quarantined'
           ORDER BY s.id''',
        (issue, SOURCE_TYPE),
    )]


def _related(conn, signal_ids):
    if not signal_ids:
        return [], [], []
    placeholders = ','.join('?' for _ in signal_ids)
    jobs = [dict(row) for row in conn.execute(
        f'SELECT * FROM execution_jobs WHERE signal_id IN ({placeholders}) ORDER BY id',
        signal_ids,
    )]
    ids = [int(job['id']) for job in jobs]
    attempts = []
    if ids:
        jp = ','.join('?' for _ in ids)
        attempts = [dict(row) for row in conn.execute(
            f'SELECT * FROM execution_attempts WHERE job_id IN ({jp}) ORDER BY id', ids,
        )]
    raw_ids = sorted({
        int(row['source_raw_item_id']) for row in conn.execute(
            f'SELECT source_raw_item_id FROM normalized_signals WHERE id IN ({placeholders}) '
            f'AND source_raw_item_id IS NOT NULL', signal_ids,
        )
    })
    raw = []
    if raw_ids:
        rp = ','.join('?' for _ in raw_ids)
        raw = [dict(row) for row in conn.execute(
            f'SELECT * FROM source_raw_items WHERE id IN ({rp}) ORDER BY id', raw_ids,
        )]
    return jobs, attempts, raw


def plan_quarantine(db_path: str, *, issue: str) -> dict:
    with sqlite3.connect(db_path, timeout=10) as conn:
        conn.row_factory = sqlite3.Row
        signals = _signals(conn, issue)
        ids = [int(row['id']) for row in signals]
        jobs, attempts, raw = _related(conn, ids)
        unsafe = sorted(
            {str(job['status']) for job in jobs if job['status'] in IN_FLIGHT}
            | {str(attempt['delivery_status']) for attempt in attempts
               if attempt['delivery_status'] in IN_FLIGHT}
        )
        return {
            'apply': False, 'issue': issue, 'signal_ids': ids,
            'raw_item_ids': [int(row['id']) for row in raw],
            'signal_count': len(signals),
            'execution_jobs_by_status': _job_status_counts(jobs),
            'attempt_count': len(attempts), 'in_flight_states': unsafe,
            'source_rows_preserved_in_quarantine': True,
        }


def _job_status_counts(jobs):
    counts = {}
    for row in jobs:
        status = str(row['status'])
        counts[status] = counts.get(status, 0) + 1
    return counts


def apply_quarantine(db_path: str, *, issue: str) -> dict:
    repository = DatabaseRepository(db_path)
    conn = sqlite3.connect(db_path, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute('BEGIN IMMEDIATE')
        signals = _signals(conn, issue)
        ids = [int(row['id']) for row in signals]
        jobs, attempts, raw = _related(conn, ids)
        if any(job['status'] in IN_FLIGHT for job in jobs) or any(
            attempt['delivery_status'] in IN_FLIGHT for attempt in attempts
        ):
            raise ValueError('相关任务存在 sending/unconfirmed 状态，先完成人工对账')
        conn.execute(f'''CREATE TABLE IF NOT EXISTS {TABLE} (
            entity TEXT NOT NULL,
            original_id INTEGER NOT NULL,
            issue_no TEXT NOT NULL,
            reason TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            quarantined_at TEXT NOT NULL,
            PRIMARY KEY(entity, original_id)
        )''')
        stamp = datetime.now(timezone.utc).isoformat()
        records = [{
            'entity': 'normalized_signals', 'id': row['id'], 'payload': row,
            'reason': 'issue_no_not_current_or_next',
        } for row in signals]
        records.extend({
            'entity': 'source_raw_items', 'id': row['id'], 'payload': row,
            'reason': 'contains_quarantined_pc28_issue',
        } for row in raw)
        conn.executemany(
            f'''INSERT OR IGNORE INTO {TABLE}
                (entity, original_id, issue_no, reason, payload_json, quarantined_at)
                VALUES (:entity, :id, :issue, :reason, :payload, :stamp)''',
            [{
                'entity': row['entity'], 'id': row['id'], 'issue': issue, 'reason': row['reason'],
                'payload': json.dumps(row['payload'], ensure_ascii=False, default=str), 'stamp': stamp,
            } for row in records],
        )
        if ids:
            progression_events = sorted({
                int(job['progression_event_id'])
                for job in jobs if job.get('progression_event_id')
            })
            marks = ','.join('?' for _ in ids)
            conn.execute(
                f'''UPDATE normalized_signals SET status='quarantined',
                    dispatch_blocked_at=NULL, dispatch_block_reason=NULL,
                    dispatch_block_verdict_json=NULL
                    WHERE id IN ({marks})''', ids,
            )
            conn.execute(
                f'''UPDATE execution_jobs SET status='expired', retry_eligible=0,
                    error_message='PC28 信号期号已隔离', updated_at=?
                    WHERE signal_id IN ({marks}) AND status IN ('pending','failed')''',
                [stamp, *ids],
            )
            for event_id in progression_events:
                repository._sync_progression_event_delivery_status(
                    conn, progression_event_id=event_id, now=stamp, void_reason='pc28_signal_quarantined',
                )
        raw_ids = [int(row['id']) for row in raw]
        if raw_ids:
            marks = ','.join('?' for _ in raw_ids)
            conn.execute(
                f'''UPDATE source_raw_items SET parse_status='quarantined',
                    parse_error='PC28 信号期号已隔离'
                    WHERE id IN ({marks})''', raw_ids,
            )
        conn.commit()
        return {
            'apply': True, 'issue': issue, 'quarantined_signal_ids': ids,
            'quarantined_raw_item_ids': raw_ids,
            'expired_job_ids': [int(job['id']) for job in jobs if job['status'] in {'pending', 'failed'}],
            'quarantine_table': TABLE,
        }
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', required=True)
    parser.add_argument('--issue', required=True)
    parser.add_argument('--apply', action='store_true', help='Archive raw evidence and expire only unsent tasks')
    args = parser.parse_args()
    try:
        result = (
            apply_quarantine(args.db, issue=args.issue)
            if args.apply else plan_quarantine(args.db, issue=args.issue)
        )
    except (ValueError, sqlite3.Error) as exc:
        print(json.dumps({'error': str(exc), 'apply': bool(args.apply)}))
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, default=str))
    return 0


if __name__ == '__main__':
    sys.exit(main())
