from __future__ import annotations

import time

from pc28touzhu.config import get_runtime_config
from pc28touzhu.main import build_repository
from pc28touzhu.services.pc28_draw_service import get_pc28_draw_clock
from pc28touzhu.services.source_sync_service import run_source_sync_cycle
from pc28touzhu.services.rule_lab_consensus_feed import sync as sync_consensus_lab_inputs
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore


def main() -> int:
    config = get_runtime_config()
    repo = build_repository()
    lab_source, lab_store = RuleLabSource(), RuleLabStore()

    while True:
        if not config.source_sync.enabled:
            print("source sync worker disabled")
            if config.source_sync.once:
                return 0
            time.sleep(max(5, int(config.source_sync.interval_seconds or 5)))
            continue

        result = run_source_sync_cycle(repo, draw_clock=get_pc28_draw_clock())
        # Only explicit lab continuations are mirrored. This publishes existing
        # normalized inputs; it never invokes prediction or dispatch operations.
        try:
            lab_result=sync_consensus_lab_inputs(lab_source,lab_store,repo.db_path)
            if lab_result['failed']:
                print('consensus lab input sync failed=%s' % lab_result['failed'],flush=True)
        except Exception:
            print('consensus lab input sync unavailable; retrying next cycle',flush=True)
        summary = result.get("summary") if isinstance(result.get("summary"), dict) else {}
        print(
            "source sync cycle sources=%s processed=%s fetched=%s normalized=%s candidates=%s created_jobs=%s existing_jobs=%s skipped=%s failed=%s retry_checked=%s retry_created=%s route_retry_checked=%s route_retry_created=%s not_modified=%s"
            % (
                int(summary.get("source_count") or 0),
                int(summary.get("processed_count") or 0),
                int(summary.get("fetched_count") or 0),
                int(summary.get("normalized_signal_count") or 0),
                int(summary.get("dispatch_candidate_count") or 0),
                int(summary.get("created_job_count") or 0),
                int(summary.get("existing_job_count") or 0),
                int(summary.get("skipped_duplicate_count") or 0),
                int(summary.get("failed_count") or 0),
                int(summary.get("blocked_retry_checked_count") or 0),
                int(summary.get("blocked_retry_created_job_count") or 0),
                int(summary.get("route_retry_checked_count") or 0),
                int(summary.get("route_retry_created_job_count") or 0),
                int(summary.get("not_modified_count") or 0),
            ),
            flush=True,
        )
        if config.source_sync.once:
            return 1 if int(summary.get("failed_count") or 0) > 0 else 0
        time.sleep(max(5, int(config.source_sync.interval_seconds or 5)))


if __name__ == "__main__":
    raise SystemExit(main())
