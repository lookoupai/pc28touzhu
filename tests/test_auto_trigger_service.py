from __future__ import annotations

import os
import json
import sqlite3
import tempfile
import unittest
import importlib.util
from pathlib import Path
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from tests.launch_fixtures import create_legacy_rule
from pc28touzhu.executor.db_repository import DatabaseRepository
from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.services.auto_trigger_service import (
    clear_auto_trigger_performance_cache,
    delete_auto_trigger_rule,
    list_auto_trigger_rules,
    resume_auto_trigger_rule_day,
    run_auto_trigger_cycle,
    stop_auto_trigger_rule_current_run,
    update_auto_trigger_rule,
    update_auto_trigger_rule_status,
    _pick_signal_for_subscription_on_rule,
)


class AutoTriggerServiceTests(unittest.TestCase):
    def setUp(self):
        clear_auto_trigger_performance_cache()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test.db")
        self.repo = DatabaseRepository(self.db_path)
        self.repo.initialize_database()
        self.user_id = self.repo.create_user("auto-trigger-user")
        self.source = self.repo.create_source_record(
            owner_user_id=self.user_id,
            source_type="ai_trading_simulator_export",
            name="AI 方案 #5",
            status="active",
            config={
                "fetch": {
                    "url": "https://example.com/api/export/predictors/5/signals?view=execution",
                    "headers": {"Accept": "application/json"},
                    "timeout": 10,
                }
            },
        )
        self.subscription = self.repo.create_subscription_record(
            user_id=self.user_id,
            source_id=self.source["id"],
            status="active",
            strategy={
                "play_filter": {"mode": "selected", "selected_keys": ["big_small:大", "big_small:小"]},
                "staking_policy": {"mode": "fixed", "fixed_amount": 10},
            },
        )
        self.repo.create_delivery_target_record(
            user_id=self.user_id,
            executor_type="telegram_group",
            target_key="-100123456",
            target_name="测试群",
            status="active",
        )
        self.signal = self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418001",
            bet_type="big_small",
            bet_value="大",
            normalized_payload={"message_text": "大10"},
            published_at="2026-04-18T09:30:00Z",
        )

    def tearDown(self):
        clear_auto_trigger_performance_cache()
        self.tmpdir.cleanup()

    def _performance_payload(
        self,
        issue_no="20260418000",
        big_small_rate=38.0,
        big_small_recent_20_rate=None,
        combo_rate=19.0,
        odd_even_rate=50.0,
        odd_even_recent_20_rate=None,
        big_small_miss_streak=0,
        odd_even_miss_streak=0,
        combo_miss_streak=0,
    ):
        big_small_metric = {
            "label": "大小",
            "recent_100": {"hit_rate": big_small_rate, "sample_count": 100, "hit_count": int(big_small_rate)},
            "streaks": {"current_miss_streak": big_small_miss_streak},
        }
        if big_small_recent_20_rate is not None:
            big_small_metric["recent_20"] = {
                "hit_rate": big_small_recent_20_rate,
                "sample_count": 20,
                "hit_count": int(big_small_recent_20_rate * 20 / 100),
            }
        odd_even_metric = {
            "label": "单双",
            "recent_100": {"hit_rate": odd_even_rate, "sample_count": 100, "hit_count": int(odd_even_rate)},
            "streaks": {"current_miss_streak": odd_even_miss_streak},
        }
        if odd_even_recent_20_rate is not None:
            odd_even_metric["recent_20"] = {
                "hit_rate": odd_even_recent_20_rate,
                "sample_count": 20,
                "hit_count": int(odd_even_recent_20_rate * 20 / 100),
            }
        return {
            "schema_version": "1.0",
            "predictor_id": 5,
            "predictor_name": "AI 方案 #5",
            "lottery_type": "pc28",
            "latest_settled_issue": issue_no,
            "metrics": {
                "big_small": big_small_metric,
                "odd_even": odd_even_metric,
                "combo": {
                    "label": "组合",
                    "recent_100": {"hit_rate": combo_rate, "sample_count": 100, "hit_count": int(combo_rate)},
                    "streaks": {"current_miss_streak": combo_miss_streak},
                },
            },
        }

    def _schedule_payload(self, *, weekdays=None):
        return {
            "name": "定时规则",
            "scope_mode": "selected_subscriptions",
            "subscription_ids": [self.subscription["id"]],
            "trigger_mode": "schedule",
            "schedule": {
                "timezone": "Asia/Shanghai",
                "weekdays": weekdays if weekdays is not None else ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"],
                "windows": [
                    {"id": "primary", "start": "18:00", "end": "18:30"},
                    {"id": "fallback", "start": "20:00", "end": "20:30"},
                ],
                "max_starts_per_local_day": 1,
                "signal_max_age_seconds": 300,
            },
            "action": {"dispatch_latest_signal": True},
        }

    def _multi_window_payload(self, *, cooldown_issues=0):
        payload = self._schedule_payload()
        payload["cooldown_issues"] = cooldown_issues
        payload["schedule"]["windows"] = [
            {"id": "w1", "start": "08:00", "end": "08:30"},
            {"id": "w2", "start": "15:00", "end": "15:30"},
        ]
        # 不实际派单，聚焦窗口语义：轮次是否在跑由规则轮次本身表示。
        payload["action"] = {"dispatch_latest_signal": False}
        return payload

    def test_schedule_primary_window_dispatches_without_performance_fetch(self):
        fresh = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:04:30Z",
        )
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        with patch("pc28touzhu.services.auto_trigger_service._http_json_fetch") as fetch:
            result = run_auto_trigger_cycle(
                self.repo, user_id=self.user_id, rule_id=rule["id"],
                now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc),
            )
        fetch.assert_not_called()
        self.assertEqual(result["rules"][0]["summary"]["triggered_count"], 1)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["reason"], "schedule_started")
        self.assertEqual(event["snapshot"]["window_id"], "primary")
        self.assertEqual(event["snapshot"]["signal_issue_no"], "20260418002")

    def test_schedule_primary_claim_prevents_fallback_duplicate(self):
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:04:30Z",
        )
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc))
        second = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 12, 5, tzinfo=timezone.utc))
        self.assertEqual(first["rules"][0]["summary"]["triggered_count"], 1)
        self.assertEqual(second["rules"][0]["summary"]["skipped_count"], 1)
        reasons = [item["reason"] for item in self.repo.list_auto_trigger_events(user_id=self.user_id, limit=10)]
        # 主窗口开的轮次仍在运行：备用窗口不再另开一轮，等旧轮结束。
        self.assertIn("schedule_previous_run_active", reasons)

    def test_schedule_multi_window_starts_each_window_once(self):
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T00:04:30Z",
        )
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._multi_window_payload())["item"]
        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 0, 5, tzinfo=timezone.utc))
        self.assertEqual(first["rules"][0]["summary"]["triggered_count"], 1)
        started_event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(started_event["snapshot"]["window_id"], "w1")

        # 15:00 窗口到达时，8:00 开的轮次仍在运行：不再重复触发。
        waiting = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 7, 5, tzinfo=timezone.utc))
        self.assertEqual(waiting["rules"][0]["summary"]["triggered_count"], 0)
        waiting_event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(waiting_event["reason"], "schedule_previous_run_active")
        runs = self.repo.list_auto_trigger_rule_runs_for_subscription_date(
            rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-02",
        )
        self.assertEqual([run["window_id"] for run in runs], ["w1"])

        # 结束在跑轮次后，15:00 窗口开新一轮。
        stop_auto_trigger_rule_current_run(self.repo, rule_id=rule["id"], user_id=self.user_id)
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418003",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T07:04:30Z",
        )
        restarted = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 7, 6, tzinfo=timezone.utc))
        self.assertEqual(restarted["rules"][0]["summary"]["triggered_count"], 1)
        restarted_event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(restarted_event["snapshot"]["window_id"], "w2")

        # 同一窗口内再次评估：每个窗口每天最多一轮。
        duplicate = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 7, 10, tzinfo=timezone.utc))
        self.assertEqual(duplicate["rules"][0]["summary"]["triggered_count"], 0)
        duplicate_event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(duplicate_event["reason"], "schedule_day_already_started")

    def test_trusted_simulator_rule_picker_selects_clock_issue_not_numeric_maximum(self):
        stale = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="9000100",
            bet_type="big_small", bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-09-04T10:00:00Z",
        )
        future = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="3477885",
            bet_type="big_small", bet_value="大",
            normalized_payload={"message_text": "大10"},
            published_at="2026-09-04T10:00:10Z",
        )
        clock = {
            "latest_issue_no": "3477884", "latest_open_time": "2026-09-04T10:00:30Z",
            "stale": False, "verified_pc28": True,
        }
        with patch.dict(os.environ, {"PC28_TRUSTED_SIMULATOR_EXECUTION": "1"}):
            selected = _pick_signal_for_subscription_on_rule(
                self.repo, subscription=self.subscription, rule={}, bet_types=["big_small"],
                draw_clock=clock, now=datetime(2026, 9, 4, 10, 1, 0, tzinfo=timezone.utc),
            )
        self.assertEqual(stale["issue_no"], "9000100")
        self.assertEqual(future["issue_no"], "3477885")
        self.assertEqual(selected["issue_no"], "3477885")

    def test_untrusted_simulator_signal_does_not_enter_retry_queue(self):
        stale = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="9000100",
            bet_type="big_small", bet_value="小", normalized_payload={"message_text": "小10"},
        )
        clock = {
            "latest_issue_no": "3477884", "latest_open_time": "2026-09-04T10:00:30Z",
            "stale": False, "verified_pc28": True,
        }
        with (
            patch.dict(os.environ, {"PC28_TRUSTED_SIMULATOR_EXECUTION": "1"}),
            patch("pc28touzhu.services.dispatch_service._utc_now", return_value=datetime(2026, 9, 4, 10, 1, 0, tzinfo=timezone.utc)),
        ):
            result = dispatch_signal(self.repo, stale["id"], draw_clock=clock)
        self.assertTrue(result["blocked"])
        self.assertEqual(result["block_reason"], "issue_not_current")
        persisted = self.repo.get_signal(stale["id"])
        self.assertIsNone(persisted.get("dispatch_blocked_at"))

    def test_executor_pull_expires_preexisting_wrong_issue_task(self):
        from pc28touzhu.executor import db_repository

        current_job = dispatch_signal(self.repo, self.signal["id"])["jobs"][0]
        stale = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="9000100",
            bet_type="big_small", bet_value="小", normalized_payload={"message_text": "小10"},
        )
        with self.repo._connect() as conn:
            conn.execute(
                "UPDATE execution_jobs SET signal_id=? WHERE id=?",
                (int(stale["id"]), int(current_job["id"])),
            )
        now = datetime.now(timezone.utc)
        clock = {
            "latest_issue_no": "20260418000",
            "latest_open_time": (now - timedelta(seconds=30)).isoformat(),
            "stale": False, "verified_pc28": True,
        }
        with (
            patch.dict(os.environ, {"PC28_TRUSTED_SIMULATOR_EXECUTION": "1"}),
            patch.object(db_repository, "get_pc28_draw_clock", return_value=clock),
        ):
            ready = self.repo.pull_ready_jobs("test-executor")
        self.assertEqual(ready, [])
        self.assertEqual(self.repo.get_execution_job(int(current_job["id"]))["status"], "expired")

    def test_quarantine_requires_preview_then_preserves_and_disables_raw_signal(self):
        script = Path(__file__).resolve().parents[1] / "scripts" / "maintenance" / "quarantine_pc28_execution_signals.py"
        spec = importlib.util.spec_from_file_location("quarantine_pc28_execution_signals", script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        raw = self.repo.create_raw_item_record(
            source_id=self.source["id"], issue_no="9000100", parse_status="parsed",
            raw_payload={"issue_no": "9000100", "bet_type": "big_small", "bet_value": "小"},
        )
        signal = self.repo.create_signal_record(
            source_id=self.source["id"], source_raw_item_id=raw["id"], lottery_type="pc28",
            issue_no="9000100", bet_type="big_small", bet_value="小",
            normalized_payload={"message_text": "小10"},
        )
        preview = module.plan_quarantine(self.db_path, issue="9000100")
        self.assertFalse(preview["apply"])
        self.assertEqual(preview["signal_ids"], [signal["id"]])
        applied = module.apply_quarantine(self.db_path, issue="9000100")
        self.assertEqual(applied["quarantined_signal_ids"], [signal["id"]])
        self.assertEqual(self.repo.get_signal(signal["id"])["status"], "quarantined")
        self.assertEqual(self.repo.get_raw_item(raw["id"])["parse_status"], "quarantined")
        latest = self.repo.get_latest_ready_signal_for_source(source_id=self.source["id"])
        self.assertNotEqual(latest["id"], signal["id"])
        self.assertNotEqual(latest["issue_no"], "9000100")

        raw2 = self.repo.create_raw_item_record(
            source_id=self.source["id"], issue_no="9000101", parse_status="parsed",
            raw_payload={"issue_no": "9000101", "bet_type": "big_small", "bet_value": "大"},
        )
        signal2 = self.repo.create_signal_record(
            source_id=self.source["id"], source_raw_item_id=raw2["id"], lottery_type="pc28",
            issue_no="9000101", bet_type="big_small", bet_value="大",
            normalized_payload={"message_text": "大10"},
        )
        target = self.repo.create_delivery_target_record(
            user_id=self.user_id, executor_type="telegram_group", target_key="-100000002",
            target_name="in-flight test", status="active",
        )
        now = datetime.now(timezone.utc)
        job = self.repo.create_execution_job_record(
            user_id=self.user_id, signal_id=signal2["id"], delivery_target_id=target["id"],
            executor_type="telegram_group", idempotency_key="quarantine-in-flight-test",
            planned_message_text="大10", stake_plan={"mode": "fixed", "amount": 10},
            execute_after=now.isoformat(), expire_at=(now + timedelta(minutes=3)).isoformat(),
            status="sending",
        )["job"]
        blocked = module.plan_quarantine(self.db_path, issue="9000101")
        self.assertIn("sending", blocked["in_flight_states"])
        with self.assertRaisesRegex(ValueError, "sending/unconfirmed"):
            module.apply_quarantine(self.db_path, issue="9000101")
        self.assertEqual(self.repo.get_signal(signal2["id"])["status"], "ready")
        self.assertEqual(self.repo.get_execution_job(job["id"])["status"], "sending")

    def test_claim_validation_expires_signal_after_trusted_clock_advances(self):
        from pc28touzhu.executor import db_repository

        now = datetime.now(timezone.utc)
        clock = {
            "latest_issue_no": "20260418000",
            "latest_open_time": (now - timedelta(seconds=30)).isoformat(),
            "stale": False, "verified_pc28": True,
        }
        with (
            patch.dict(os.environ, {"PC28_TRUSTED_SIMULATOR_EXECUTION": "1"}),
            patch("pc28touzhu.services.dispatch_service._utc_now", return_value=now),
            patch.object(db_repository, "get_pc28_draw_clock", return_value=clock),
        ):
            dispatch = dispatch_signal(self.repo, self.signal["id"], draw_clock=clock)
            self.repo.upsert_executor_heartbeat(
                executor_id="trusted-clock-test", version="test",
                capabilities={"betting_acceptance_v1": True}, status="online",
                last_seen_at=now.isoformat(),
            )
            claim = self.repo.claim_ready_jobs("trusted-clock-test", 1)[0]
            self.assertTrue(self.repo.validate_execution_claim(
                claim["job_id"], "trusted-clock-test", claim["attempt_token"],
            )["allowed"])
            advanced = {
                "latest_issue_no": "20260418001",
                "latest_open_time": (now - timedelta(seconds=1)).isoformat(),
                "stale": False, "verified_pc28": True,
            }
            with patch.object(db_repository, "get_pc28_draw_clock", return_value=advanced):
                checked = self.repo.validate_execution_claim(
                    claim["job_id"], "trusted-clock-test", claim["attempt_token"],
                )
        self.assertFalse(checked["allowed"])
        self.assertEqual(checked["reason"], "issue_already_drawn")
        self.assertEqual(self.repo.get_execution_job(int(claim["job_id"]))["status"], "expired")

    def test_schedule_normalizes_and_sorts_multiple_windows(self):
        payload = self._multi_window_payload()
        payload["schedule"]["windows"] = [
            {"start": "15:00", "end": "15:30"},
            {"id": "w1", "start": "08:00", "end": "08:30"},
        ]
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=payload)["item"]
        windows = rule["schedule"]["windows"]
        self.assertEqual([item["id"] for item in windows], ["w1", "w2"])
        self.assertEqual([item["start"] for item in windows], ["08:00", "15:00"])
        self.assertNotIn("max_starts_per_local_day", rule["schedule"])

    def test_schedule_rejects_duplicate_window_ids(self):
        payload = self._multi_window_payload()
        payload["schedule"]["windows"] = [
            {"id": "w1", "start": "08:00", "end": "08:30"},
            {"id": "w1", "start": "15:00", "end": "15:30"},
        ]
        with self.assertRaises(ValueError):
            create_legacy_rule(self.repo, user_id=self.user_id, payload=payload)

    def test_schedule_status_surfaces_disabled_subscription(self):
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"], user_id=self.user_id, status="inactive",
        )
        listed = list_auto_trigger_rules(self.repo, user_id=self.user_id, stat_date="2026-09-02")["items"]
        target = next(item for item in listed if int(item["id"]) == int(rule["id"]))
        self.assertEqual(target["schedule_status"], "跟单方案未启用，定时无法启动")

        # 恢复方案后不再显示阻塞原因。
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"], user_id=self.user_id, status="standby",
        )
        listed = list_auto_trigger_rules(self.repo, user_id=self.user_id, stat_date="2026-09-02")["items"]
        target = next(item for item in listed if int(item["id"]) == int(rule["id"]))
        self.assertNotEqual(target["schedule_status"], "跟单方案未启用，定时无法启动")

    def test_schedule_status_surfaces_disabled_source(self):
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        self.repo.update_source_status(
            source_id=self.source["id"], owner_user_id=self.user_id, status="inactive",
        )
        listed = list_auto_trigger_rules(self.repo, user_id=self.user_id, stat_date="2026-09-02")["items"]
        target = next(item for item in listed if int(item["id"]) == int(rule["id"]))
        self.assertEqual(target["schedule_status"], "信号来源未启用，定时无法启动")

    def test_migration_adds_window_id_and_per_window_daily_claim(self):
        db_path = os.path.join(self.tmpdir.name, "legacy-run-schema.db")
        with sqlite3.connect(db_path) as conn:
            conn.execute(
                """
                CREATE TABLE auto_trigger_rule_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    rule_id INTEGER NOT NULL,
                    user_id INTEGER NOT NULL,
                    subscription_id INTEGER NOT NULL,
                    stat_date TEXT NOT NULL,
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
                    UNIQUE(rule_id, subscription_id, stat_date)
                )
                """
            )
            conn.execute(
                """
                INSERT INTO auto_trigger_rule_runs(
                    rule_id, user_id, subscription_id, stat_date, started_issue_no, status, started_at
                ) VALUES (1, 1, 1, '2026-09-01', 'legacy', 'active', '2026-09-01T10:00:00Z')
                """
            )
        repo = DatabaseRepository(db_path)
        repo.initialize_database()
        with sqlite3.connect(db_path) as conn:
            columns = {row[1] for row in conn.execute("PRAGMA table_info(auto_trigger_rule_runs)").fetchall()}
            self.assertIn("window_id", columns)
            unique_columns = []
            for index in conn.execute("PRAGMA index_list(auto_trigger_rule_runs)").fetchall():
                if int(index[2]) == 1 and str(index[3]) == "u":
                    unique_columns = [row[2] for row in conn.execute("PRAGMA index_info(%s)" % index[1]).fetchall()]
            self.assertEqual(unique_columns, ["rule_id", "subscription_id", "stat_date", "window_id"])
            legacy_row = conn.execute(
                "SELECT window_id, status, started_issue_no FROM auto_trigger_rule_runs WHERE stat_date = '2026-09-01'"
            ).fetchone()
        self.assertEqual(legacy_row, ("", "active", "legacy"))

        # 同一天不同窗口各可认领一次；同窗口二次认领失败。
        user_id = repo.create_user("legacy-mig-user")
        source = repo.create_source_record(
            owner_user_id=user_id,
            source_type="ai_trading_simulator_export",
            name="迁移来源",
            status="active",
            config={"fetch": {"url": "https://example.com/api/export/predictors/5/signals"}},
        )
        subscription = repo.create_subscription_record(
            user_id=user_id,
            source_id=source["id"],
            status="active",
            strategy={},
        )
        rule = repo.create_auto_trigger_rule_record(
            user_id=user_id,
            name="迁移规则",
            status="active",
            scope_mode="selected_subscriptions",
            subscription_ids=[subscription["id"]],
            trigger_mode="schedule",
            schedule={
                "timezone": "Asia/Shanghai",
                "weekdays": ["Mon"],
                "windows": [{"id": "w1", "start": "08:00", "end": "08:30"}],
                "signal_max_age_seconds": 300,
            },
        )
        first = repo.claim_auto_trigger_daily_start(
            rule_id=rule["id"], user_id=user_id, subscription_id=subscription["id"],
            stat_date="2026-09-02", started_issue_no="a", window_id="w1",
        )
        self.assertTrue(first["claimed"])
        second = repo.claim_auto_trigger_daily_start(
            rule_id=rule["id"], user_id=user_id, subscription_id=subscription["id"],
            stat_date="2026-09-02", started_issue_no="b", window_id="w2",
        )
        self.assertTrue(second["claimed"])
        again = repo.claim_auto_trigger_daily_start(
            rule_id=rule["id"], user_id=user_id, subscription_id=subscription["id"],
            stat_date="2026-09-02", started_issue_no="c", window_id="w1",
        )
        self.assertFalse(again["claimed"])

    def test_schedule_stale_primary_signal_can_be_replaced_in_fallback(self):
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:00:30Z",
        )
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        primary = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 10, 10, tzinfo=timezone.utc))
        self.assertEqual(primary["rules"][0]["summary"]["triggered_count"], 0)
        self.assertEqual(self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]["reason"], "schedule_signal_stale")
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418003",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T12:04:30Z",
        )
        fallback = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 12, 5, tzinfo=timezone.utc))
        self.assertEqual(fallback["rules"][0]["summary"]["triggered_count"], 1)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=10)[0]
        self.assertEqual(event["snapshot"]["window_id"], "fallback")

    def test_schedule_rejects_signal_published_before_window_start(self):
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902101",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T09:58:00Z",
        )
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        carried_over = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id, rule_id=rule["id"],
            now=datetime(2026, 9, 2, 10, 0, 30, tzinfo=timezone.utc),
        )
        self.assertEqual(carried_over["rules"][0]["summary"]["triggered_count"], 0)
        blocked = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(blocked["reason"], "schedule_signal_before_window")
        self.assertEqual(blocked["snapshot"]["window_start_local"], "18:00:00")
        self.assertEqual(blocked["snapshot"]["signal_published_local"], "17:58:00")
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902102",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:01:30Z",
        )
        fresh = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id, rule_id=rule["id"],
            now=datetime(2026, 9, 2, 10, 2, tzinfo=timezone.utc),
        )
        self.assertEqual(fresh["rules"][0]["summary"]["triggered_count"], 1)
        started = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(started["reason"], "schedule_started")
        self.assertEqual(started["snapshot"]["signal_issue_no"], "20260902102")

    def test_schedule_weekday_and_cross_day_wait_without_daily_claim(self):
        weekday_rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload(weekdays=["Mon", "Tue", "Thu", "Fri", "Sat", "Sun"]))["item"]
        blocked = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=weekday_rule["id"], now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc))
        self.assertEqual(blocked["rules"][0]["summary"]["skipped_count"], 1)
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        self.repo.ensure_auto_trigger_rule_run(rule_id=rule["id"], user_id=self.user_id, subscription_id=self.subscription["id"], stat_date="2026-09-01", started_issue_no="old")
        cross_day = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc))
        self.assertEqual(cross_day["rules"][0]["summary"]["skipped_count"], 1)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["reason"], "schedule_previous_run_active")
        self.assertIsNone(self.repo.get_auto_trigger_rule_run_for_subscription_date(
            rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-02",
        ))

    def test_schedule_without_routes_can_start_after_overnight_stop(self):
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        old_run = self.repo.ensure_auto_trigger_rule_run(
            rule_id=rule["id"], user_id=self.user_id, subscription_id=self.subscription["id"],
            stat_date="2026-09-07", started_issue_no="20260907001",
        )
        with self.repo._connect() as conn:
            conn.execute(
                """UPDATE auto_trigger_rule_runs SET status='stopped', stop_reason='profit_target_hit',
                   started_at='2026-09-07T10:02:18Z', stopped_at='2026-09-07T16:09:38Z' WHERE id=?""",
                (old_run["id"],),
            )
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260908001",
            bet_type="big_small", bet_value="大", published_at="2026-09-08T10:01:30Z",
        )
        result = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id, rule_id=rule["id"],
            now=datetime(2026, 9, 8, 10, 2, tzinfo=timezone.utc),
        )
        self.assertEqual(result["summary"]["triggered_count"], 1)

    def test_manual_stop_current_run_reopens_today_window(self):
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        self.repo.ensure_auto_trigger_rule_run(
            rule_id=rule["id"], user_id=self.user_id,
            subscription_id=self.subscription["id"], stat_date="2026-09-01", started_issue_no="old",
        )
        blocked = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id, rule_id=rule["id"],
            now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc),
        )
        self.assertEqual(blocked["rules"][0]["summary"]["skipped_count"], 1)
        blocked_run = self.repo.get_auto_trigger_rule_run_for_subscription_date(
            rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-02",
        )
        self.assertIsNone(blocked_run)
        # 旧版遗留的空占位仍可随手动停轮清理。
        with self.repo._connect() as conn:
            conn.execute(
                """INSERT INTO auto_trigger_rule_runs(
                    rule_id, user_id, subscription_id, stat_date, status, started_at
                ) VALUES (?, ?, ?, '2026-09-02', 'blocked', '2026-09-02T10:05:00Z')""",
                (rule["id"], self.user_id, self.subscription["id"]),
            )

        result = stop_auto_trigger_rule_current_run(
            self.repo, rule_id=rule["id"], user_id=self.user_id, payload={"note": "测试手动结束"},
        )
        self.assertTrue(result["stopped"])
        self.assertEqual(len(result["stopped_runs"]), 1)
        self.assertEqual(result["released_blocked_day_count"], 1)
        self.assertEqual(result["runs"], [])
        stopped_run = self.repo.get_auto_trigger_rule_run_for_subscription_date(
            rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-01",
        )
        self.assertEqual(stopped_run["status"], "stopped")
        self.assertEqual(stopped_run["stop_reason"], "manual_stop")
        self.assertIsNone(self.repo.get_auto_trigger_rule_run_for_subscription_date(
            rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-02",
        ))
        self.assertEqual(self.repo.get_auto_trigger_rule(rule["id"])["status"], "active")

        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902301",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:04:30Z",
        )
        reopened = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id, rule_id=rule["id"],
            now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc),
        )
        self.assertEqual(reopened["rules"][0]["summary"]["triggered_count"], 1)
        started = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(started["reason"], "schedule_started")
        new_run = self.repo.get_auto_trigger_rule_run_for_subscription_date(
            rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-02",
        )
        self.assertEqual(new_run["status"], "active")

    def test_manual_stop_closes_route_run_and_stops_passive_dispatch(self):
        target = self.repo.list_delivery_targets(self.user_id)[0]
        payload = self._schedule_payload()
        payload["routes"] = [{"delivery_target_id": target["id"], "name": "定时路由"}]
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=payload)["item"]
        route_id = rule["routes"][0]["id"]
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902401",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:04:30Z",
        )
        started = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id, rule_id=rule["id"],
            now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc),
        )
        self.assertEqual(started["rules"][0]["summary"]["triggered_count"], 1)
        self.assertIsNotNone(self.repo.get_active_auto_trigger_route_subscription_runtime_run(
            route_id=route_id, subscription_id=self.subscription["id"], user_id=self.user_id,
        ))

        result = stop_auto_trigger_rule_current_run(
            self.repo, rule_id=rule["id"], user_id=self.user_id,
            payload={"subscription_id": self.subscription["id"], "note": "测试结束路由轮次"},
        )
        self.assertTrue(result["stopped"])
        self.assertEqual(result["closed_route_run_count"], 1)
        self.assertIsNone(self.repo.get_active_auto_trigger_route_subscription_runtime_run(
            route_id=route_id, subscription_id=self.subscription["id"], user_id=self.user_id,
        ))

        follow_up = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902402",
            bet_type="big_small", bet_value="小", normalized_payload={"message_text": "小1"},
            published_at="2026-09-02T10:08:00Z",
        )
        direct_result = dispatch_signal(self.repo, follow_up["id"])
        self.assertEqual(direct_result["created_count"], 1)
        self.assertIsNone(direct_result["jobs"][0]["auto_trigger_route_id"])
        self.assertIsNone(self.repo.get_progression_event(direct_result["jobs"][0]["progression_event_id"])["auto_trigger_rule_id"])

    def test_manual_stop_without_active_run_is_noop(self):
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        result = stop_auto_trigger_rule_current_run(self.repo, rule_id=rule["id"], user_id=self.user_id)
        self.assertFalse(result["stopped"])
        self.assertEqual(result["runs"], [])
        self.assertEqual(result["released_blocked_day_count"], 0)
        self.assertEqual(self.repo.get_auto_trigger_rule(rule["id"])["status"], "active")

    def test_manual_stop_rejects_foreign_rule(self):
        other_user_id = self.repo.create_user("auto-trigger-other")
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        with self.assertRaises(ValueError):
            stop_auto_trigger_rule_current_run(self.repo, rule_id=rule["id"], user_id=other_user_id)

    def test_list_auto_trigger_rules_exposes_active_runs(self):
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        self.repo.ensure_auto_trigger_rule_run(
            rule_id=rule["id"], user_id=self.user_id,
            subscription_id=self.subscription["id"], stat_date="2026-09-01", started_issue_no="old",
        )
        listed = list_auto_trigger_rules(self.repo, user_id=self.user_id, stat_date="2026-09-02")["items"]
        target = next(item for item in listed if int(item["id"]) == int(rule["id"]))
        self.assertEqual([run["stat_date"] for run in target["active_runs"]], ["2026-09-01"])
        stop_auto_trigger_rule_current_run(self.repo, rule_id=rule["id"], user_id=self.user_id)
        after = list_auto_trigger_rules(self.repo, user_id=self.user_id, stat_date="2026-09-02")["items"]
        target_after = next(item for item in after if int(item["id"]) == int(rule["id"]))
        self.assertEqual(target_after["active_runs"], [])

    def test_route_run_closure_closes_orphaned_rule_run(self):
        rule, route_id = self._start_schedule_route_round()
        self.assertEqual(
            [run["stat_date"] for run in self.repo.list_active_auto_trigger_rule_runs(
                rule_id=rule["id"], user_id=self.user_id)],
            ["2026-09-02"],
        )

        self._mark_route_financial_threshold(route_id, "loss_limit_hit")
        # route 侧惰性收口：这一步既关 route 轮，也要连带把规则轮收口
        self.assertIsNone(self.repo.get_active_auto_trigger_route_subscription_runtime_run(
            route_id=route_id, subscription_id=self.subscription["id"], user_id=self.user_id,
        ))
        run = self.repo.get_auto_trigger_rule_run_for_subscription_date(
            rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-02",
        )
        self.assertEqual(run["status"], "closed")
        self.assertEqual(run["stop_reason"], "route_run_closed")
        self.assertEqual(self.repo.get_auto_trigger_rule(rule["id"])["status"], "active")

    def test_stale_rule_run_closed_lazily_when_listing_active_runs(self):
        rule, route_id = self._start_schedule_route_round()
        # 模拟历史脏数据：route 轮已经收口，规则轮却还挂着 active。时间戳钉死，避免依赖系统时钟。
        with self.repo._connect() as conn:
            conn.execute(
                "UPDATE auto_trigger_rule_runs SET started_at = ? WHERE rule_id = ? AND stat_date = ?",
                ("2026-09-02T10:05:00Z", rule["id"], "2026-09-02"),
            )
            conn.execute(
                """
                UPDATE auto_trigger_route_subscription_runtime_runs
                SET status = 'closed', started_at = ?, ended_at = ?, end_reason = 'loss_limit_hit'
                WHERE route_id = ? AND subscription_id = ? AND status = 'active'
                """,
                ("2026-09-02T10:05:02Z", "2026-09-02T12:00:00Z", route_id, self.subscription["id"]),
            )
        self.assertEqual(
            self.repo.list_active_auto_trigger_rule_runs(rule_id=rule["id"], user_id=self.user_id),
            [],
        )
        run = self.repo.get_auto_trigger_rule_run_for_subscription_date(
            rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-02",
        )
        self.assertEqual(run["status"], "closed")
        self.assertEqual(run["stop_reason"], "route_run_closed")
        # 收口时间保留 route 轮的实际结束时间，不使用页面读取时间。
        self.assertEqual(run["stopped_at"], "2026-09-02T12:00:00Z")

        # 新一轮刚建好、自己的 route 轮还没起来时，不能被历史 route 轮误判成脏数据
        self.repo.ensure_auto_trigger_rule_run(
            rule_id=rule["id"], user_id=self.user_id,
            subscription_id=self.subscription["id"], stat_date="2026-09-03", started_issue_no="new",
        )
        with self.repo._connect() as conn:
            conn.execute(
                "UPDATE auto_trigger_rule_runs SET started_at = ? WHERE rule_id = ? AND stat_date = ?",
                ("2026-09-03T10:05:00Z", rule["id"], "2026-09-03"),
            )
        self.assertEqual(
            [item["stat_date"] for item in self.repo.list_active_auto_trigger_rule_runs(
                rule_id=rule["id"], user_id=self.user_id)],
            ["2026-09-03"],
        )

    def test_rule_run_survives_while_another_route_run_active(self):
        second_target = self.repo.create_delivery_target_record(
            user_id=self.user_id, executor_type="telegram_group",
            target_key="-100654399", target_name="定时群 B", status="active",
        )
        rule, route_id = self._start_schedule_route_round(extra_targets=[second_target["id"]])
        other_route_id = rule["routes"][1]["id"]

        self._mark_route_financial_threshold(route_id, "loss_limit_hit")
        self.assertIsNone(self.repo.get_active_auto_trigger_route_subscription_runtime_run(
            route_id=route_id, subscription_id=self.subscription["id"], user_id=self.user_id,
        ))
        self.assertIsNotNone(self.repo.get_active_auto_trigger_route_subscription_runtime_run(
            route_id=other_route_id, subscription_id=self.subscription["id"], user_id=self.user_id,
        ))
        # 只要还有一条 route 轮在跑，规则轮就得继续算在跑
        self.assertEqual(
            [run["stat_date"] for run in self.repo.list_active_auto_trigger_rule_runs(
                rule_id=rule["id"], user_id=self.user_id)],
            ["2026-09-02"],
        )

    def test_disabled_rule_stale_run_does_not_block_direct_dispatch(self):
        rule, route_id = self._start_schedule_route_round()
        stopped = stop_auto_trigger_rule_current_run(
            self.repo, rule_id=rule["id"], user_id=self.user_id,
            payload={"subscription_id": self.subscription["id"]},
        )
        self.assertTrue(stopped["stopped"])
        follow_up = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902421",
            bet_type="big_small", bet_value="小", normalized_payload={"message_text": "小1"},
            published_at="2026-09-02T10:08:00Z",
        )
        # 规则仍启用或已停用，都不能让它的历史轮次接管独立直派。
        self.assertEqual(dispatch_signal(self.repo, follow_up["id"])["created_count"], 1)

        update_auto_trigger_rule(
            self.repo, rule_id=rule["id"], user_id=self.user_id, payload={"status": "inactive"},
        )
        later = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902422",
            bet_type="big_small", bet_value="小", normalized_payload={"message_text": "小1"},
            published_at="2026-09-02T10:12:00Z",
        )
        # 规则停用后，它的历史轮次不该继续卡住订阅直派
        result = dispatch_signal(self.repo, later["id"])
        self.assertEqual(result["created_count"], 1)
        event = self.repo.get_progression_event(result["jobs"][0]["progression_event_id"])
        self.assertIsNone(event["auto_trigger_rule_id"])

    def _start_schedule_route_round(self, extra_targets=None):
        """建一条带 route 的定时规则并跑出 2026-09-02 这一轮，返回 (规则, 首个 route_id)。"""
        target = self.repo.list_delivery_targets(self.user_id)[0]
        payload = self._schedule_payload()
        payload["routes"] = [{"delivery_target_id": target["id"], "name": "定时路由"}] + [
            {"delivery_target_id": item, "name": "定时路由 %s" % index}
            for index, item in enumerate(extra_targets or [], start=2)
        ]
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=payload)["item"]
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902401",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:04:30Z",
        )
        started = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id, rule_id=rule["id"],
            now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc),
        )
        self.assertEqual(started["rules"][0]["summary"]["triggered_count"], 1)
        return rule, rule["routes"][0]["id"]

    def _mark_route_financial_threshold(self, route_id, threshold_status):
        with self.repo._connect() as conn:
            conn.execute(
                """
                INSERT INTO auto_trigger_route_subscription_financial_state(
                    route_id, rule_id, subscription_id, user_id,
                    realized_profit, realized_loss, net_profit,
                    threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                    last_settled_event_id, last_settled_at, updated_at
                ) VALUES (
                    ?, (SELECT rule_id FROM auto_trigger_rule_routes WHERE id = ?), ?, ?,
                    0, 10, -10, ?, '测试阈值', NULL, '', NULL, ?, ?
                )
                ON CONFLICT(route_id, subscription_id) DO UPDATE SET
                    threshold_status = excluded.threshold_status,
                    stopped_reason = excluded.stopped_reason,
                    last_settled_at = excluded.last_settled_at,
                    updated_at = excluded.updated_at
                """,
                (
                    route_id, route_id, self.subscription["id"], self.user_id,
                    threshold_status, "2026-09-02T11:00:00Z", "2026-09-02T11:00:00Z",
                ),
            )

    def test_schedule_dispatch_failure_releases_daily_claim_for_retry(self):
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260902002",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:04:30Z",
        )
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        with patch("pc28touzhu.services.auto_trigger_service.dispatch_signal", return_value={"created_count": 0, "existing_count": 0, "jobs": []}):
            failed_dispatch = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc))
        self.assertEqual(failed_dispatch["rules"][0]["summary"]["skipped_count"], 1)
        self.assertIsNone(self.repo.get_auto_trigger_rule_run_for_subscription_date(rule_id=rule["id"], subscription_id=self.subscription["id"], stat_date="2026-09-02"))
        retry = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc))
        self.assertEqual(retry["rules"][0]["summary"]["triggered_count"], 1)

    def test_default_performance_fetcher_reuses_successful_cache(self):
        for name in ["规则 A", "规则 B"]:
            create_legacy_rule(
                self.repo,
                user_id=self.user_id,
                payload={
                    "name": name,
                    "scope_mode": "selected_subscriptions",
                    "subscription_ids": [self.subscription["id"]],
                    "cooldown_issues": 0,
                    "conditions": [
                        {"metric": "big_small", "operator": "lt", "threshold": 1, "min_sample_count": 100}
                    ],
                    "action": {"dispatch_latest_signal": False},
                },
            )

        with patch(
            "pc28touzhu.services.auto_trigger_service._http_json_fetch",
            return_value=self._performance_payload(big_small_rate=50.0),
        ) as fetch:
            first = run_auto_trigger_cycle(self.repo, user_id=self.user_id)
            second = run_auto_trigger_cycle(self.repo, user_id=self.user_id)

        self.assertEqual(first["summary"]["checked_count"], 2)
        self.assertEqual(second["summary"]["checked_count"], 2)
        self.assertEqual(fetch.call_count, 1)
        self.assertIn("/api/export/predictors/5/performance", fetch.call_args[0][0])

    def test_default_performance_fetcher_retries_transient_failure(self):
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "临时失败重试",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "gt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )

        with patch("pc28touzhu.services.auto_trigger_service.time.sleep") as sleep:
            with patch(
                "pc28touzhu.services.auto_trigger_service._http_json_fetch",
                side_effect=[TimeoutError("timed out"), self._performance_payload(big_small_rate=50.0)],
            ) as fetch:
                result = run_auto_trigger_cycle(self.repo, user_id=self.user_id)

        self.assertEqual(result["summary"]["triggered_count"], 1)
        self.assertEqual(fetch.call_count, 2)
        sleep.assert_called_once()
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["snapshot"]["performance_fetch"]["attempts"], 2)
        self.assertEqual(event["snapshot"]["performance_fetch"]["source"], "network")

    def test_default_performance_fetcher_uses_recent_success_when_fetch_fails(self):
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "最近成功兜底",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "gt", "threshold": 60, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )

        with patch(
            "pc28touzhu.services.auto_trigger_service._http_json_fetch",
            return_value=self._performance_payload(big_small_rate=50.0),
        ):
            with patch("pc28touzhu.services.auto_trigger_service.PERFORMANCE_CACHE_TTL_SECONDS", 0):
                first = run_auto_trigger_cycle(self.repo, user_id=self.user_id)
        rule = self.repo.list_auto_trigger_rules(user_id=self.user_id)[0]
        update_auto_trigger_rule(
            self.repo,
            rule_id=rule["id"],
            user_id=self.user_id,
            payload={
                **rule,
                "conditions": [
                    {"metric": "big_small", "operator": "gt", "threshold": 40, "min_sample_count": 100}
                ],
            },
        )
        with patch("pc28touzhu.services.auto_trigger_service.time.sleep"):
            with patch(
                "pc28touzhu.services.auto_trigger_service._http_json_fetch",
                side_effect=TimeoutError("timed out"),
            ) as fetch:
                second = run_auto_trigger_cycle(self.repo, user_id=self.user_id)

        self.assertEqual(first["summary"]["triggered_count"], 0)
        self.assertEqual(second["summary"]["triggered_count"], 1)
        self.assertEqual(fetch.call_count, 2)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["snapshot"]["performance_fetch"]["source"], "stale_cache")
        self.assertTrue(event["snapshot"]["performance_fetch"]["stale"])
        self.assertEqual(event["snapshot"]["performance_fetch"]["error"], "timed out")

    def test_default_performance_fetcher_skips_network_during_failure_cooldown(self):
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "失败冷却",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "gt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )

        with patch("pc28touzhu.services.auto_trigger_service.time.sleep"):
            with patch(
                "pc28touzhu.services.auto_trigger_service._http_json_fetch",
                side_effect=TimeoutError("timed out"),
            ) as fetch:
                first = run_auto_trigger_cycle(self.repo, user_id=self.user_id)
                second = run_auto_trigger_cycle(self.repo, user_id=self.user_id)

        self.assertEqual(first["summary"]["failed_count"], 1)
        self.assertEqual(second["summary"]["failed_count"], 1)
        self.assertEqual(fetch.call_count, 2)
        failed_events = self.repo.list_auto_trigger_events(user_id=self.user_id, status="failed", limit=10)
        self.assertEqual(len(failed_events), 1)
        self.assertEqual(failed_events[0]["reason"], "timed out")

    def test_rule_restarts_subscription_and_dispatches_latest_signal(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "低命中自动跟单",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 10,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
            },
        )["item"]

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(result["summary"]["triggered_count"], 1)
        self.assertEqual(result["rules"][0]["events"][0]["status"], "triggered")
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["subscription_id"], self.subscription["id"])
        updated_rule = self.repo.get_auto_trigger_rule(rule["id"])
        self.assertEqual(updated_rule["last_triggered_issue_no"], "20260418000")

    def test_hit_rate_condition_uses_configured_recent_window(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "近20期高命中自动跟单",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {
                        "metric": "odd_even",
                        "operator": "gt",
                        "threshold": 55,
                        "window_size": 20,
                        "min_sample_count": 20,
                    }
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(odd_even_rate=40.0, odd_even_recent_20_rate=60.0),
        )

        event = result["rules"][0]["events"][0]
        self.assertEqual(event["status"], "triggered")
        self.assertEqual(event["matched_conditions"][0]["window"], "recent_20")
        self.assertEqual(event["matched_conditions"][0]["window_size"], 20)
        self.assertEqual(event["matched_conditions"][0]["actual_hit_rate"], 60.0)

    def test_hit_rate_condition_does_not_fallback_to_recent_100_when_window_missing(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "缺少近20期不触发",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {
                        "metric": "odd_even",
                        "operator": "gt",
                        "threshold": 55,
                        "window_size": 20,
                        "min_sample_count": 20,
                    }
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(odd_even_rate=80.0),
        )

        self.assertEqual(result["summary"]["triggered_count"], 0)
        self.assertEqual(result["rules"][0]["events"], [])

    def test_manual_stop_during_condition_fetch_does_not_reset_route_financials(self):
        target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload={
            "name": "条件查询期间停轮", "scope_mode": "selected_subscriptions",
            "subscription_ids": [self.subscription["id"]], "cooldown_issues": 0,
            "conditions": [{"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}],
            "daily_risk_control": {"enabled": False},
            "routes": [{"delivery_target_id": target["id"], "route_risk_mode": "disabled", "subscription_risk_mode": "disabled"}],
        })["item"]
        stat_date = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
        run = self.repo.ensure_auto_trigger_rule_run(
            rule_id=rule["id"], user_id=self.user_id, subscription_id=self.subscription["id"], stat_date=stat_date,
        )
        job = dispatch_signal(self.repo, self.signal["id"], subscription_id=self.subscription["id"], auto_trigger_context={
            "rule_id": rule["id"], "rule_run_id": run["id"], "stat_date": stat_date, "routes": rule["routes"],
        })["jobs"][0]
        with self.repo._connect() as conn:
            conn.execute("UPDATE execution_jobs SET status='delivered' WHERE id=?", (job["id"],))
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"], user_id=self.user_id,
            progression_event_id=job["progression_event_id"], result_type="miss",
        )
        before = self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=rule["routes"][0]["id"], subscription_id=self.subscription["id"], user_id=self.user_id,
        )

        def stop_while_fetching(_):
            stop_auto_trigger_rule_current_run(self.repo, rule_id=rule["id"], user_id=self.user_id)
            return self._performance_payload()

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, rule_id=rule["id"], fetcher=stop_while_fetching)
        self.assertEqual(result["summary"]["triggered_count"], 0)
        self.assertEqual(result["summary"]["skipped_count"], 1)
        self.assertEqual(result["rules"][0]["events"][0]["reason"], "manual_stop")
        self.assertEqual(self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=rule["routes"][0]["id"], subscription_id=self.subscription["id"], user_id=self.user_id,
        ), before)

    def test_route_trigger_dispatches_signal_for_matched_metric(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        target = self.repo.list_delivery_targets(self.user_id)[0]
        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418002",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418002",
            bet_type="combo",
            bet_value="小双",
            normalized_payload={"message_text": "小双10"},
            published_at="2026-04-18T09:35:00Z",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "匹配玩法发单",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True, "play_filter_action": "matched_metric"},
                "routes": [{"delivery_target_id": target["id"], "name": "测试路由"}],
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418001"),
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        event = result["rules"][0]["events"][0]
        self.assertEqual(event["snapshot"]["dispatch_result"]["created_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        signal = self.repo.get_signal(jobs[0]["signal_id"])
        self.assertEqual(signal["bet_type"], "big_small")
        self.assertEqual(jobs[0]["planned_message_text"], "小10")
        self.assertEqual(self.repo.get_subscription(self.subscription["id"])["status"], "standby")
        self.assertEqual(self.repo.list_dispatch_candidates(jobs[0]["signal_id"]), [])

    def test_route_rule_daily_risk_blocks_restart_and_active_continuation(self):
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由结算触发规则日风控",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 9, "loss_limit": 0},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "route_risk_mode": "disabled",
                        "subscription_risk_mode": "disabled",
                    },
                ],
            },
        )["item"]
        route_id = rule["routes"][0]["id"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        event = self.repo.get_progression_event(job["progression_event_id"])

        settled = self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event["id"],
        )

        self.assertTrue(settled["auto_trigger_daily_risk"]["stopped"])
        self.assertEqual(settled["auto_trigger_daily_risk"]["scope"], "rule")
        stat = self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule["id"],
            user_id=self.user_id,
            stat_date=event["auto_trigger_stat_date"],
        )
        self.assertEqual(stat["status"], "stopped")
        self.assertEqual(stat["stopped_reason"], "profit_target_hit")

        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )
        self.assertEqual(second["summary"]["triggered_count"], 0)
        self.assertEqual(second["summary"]["skipped_count"], 1)
        self.assertEqual(second["rules"][0]["events"][0]["reason"], "daily_risk_stopped")

        next_signal = self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        dispatch_result = dispatch_signal(self.repo, next_signal["id"])
        self.assertEqual(dispatch_result["created_count"], 1)
        self.assertIsNone(dispatch_result["jobs"][0]["auto_trigger_route_id"])
        next_event = self.repo.get_progression_event_by_signal(
            subscription_id=self.subscription["id"],
            signal_id=next_signal["id"],
            auto_trigger_route_id=route_id,
        )
        self.assertIsNone(next_event)

    def test_daily_profit_target_stops_rule_and_blocks_following_dispatch(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "日止盈自动跟单",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 9, "loss_limit": 0},
            },
        )["item"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        event = self.repo.get_progression_event(job["progression_event_id"])
        self.assertEqual(event["auto_trigger_rule_id"], rule["id"])
        self.assertTrue(event["auto_trigger_rule_run_id"])
        self.assertTrue(event["auto_trigger_stat_date"])

        settled = self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event["id"],
        )
        self.assertTrue(settled["auto_trigger_daily_risk"]["stopped"])
        stat = self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule["id"],
            user_id=self.user_id,
            stat_date=event["auto_trigger_stat_date"],
        )
        self.assertEqual(stat["status"], "stopped")
        self.assertEqual(stat["stopped_reason"], "profit_target_hit")

        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )
        self.assertEqual(second["summary"]["triggered_count"], 0)
        self.assertEqual(second["summary"]["skipped_count"], 1)
        self.assertEqual(second["rules"][0]["events"][0]["reason"], "daily_risk_stopped")

        next_signal = self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        dispatch_result = dispatch_signal(self.repo, next_signal["id"])
        self.assertEqual(dispatch_result["candidate_count"], 0)
        self.assertEqual(dispatch_result["skipped_count"], 0)
        self.assertEqual(dispatch_result["created_count"], 0)
        subscription = self.repo.get_subscription(self.subscription["id"])
        self.assertEqual(subscription["financial"]["threshold_status"], "profit_target_hit")
        self.assertEqual(subscription["financial"]["stopped_reason"], "自动触发达到日止盈阈值，当前轮次已停止")
        runtime_history = self.repo.list_subscription_runtime_runs(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            limit=5,
        )
        self.assertEqual(runtime_history[0]["status"], "closed")
        self.assertEqual(runtime_history[0]["end_reason"], "profit_target_hit")

    def test_update_profit_target_requires_explicit_resume_when_threshold_allows(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "提高止盈继续触发",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 9, "loss_limit": 0},
            },
        )["item"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        event = self.repo.get_progression_event(job["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event["id"],
        )
        self.repo.report_job_result(
            job_id=str(job["id"]),
            executor_id="test-executor",
            attempt_no=1,
            delivery_status="sent",
            remote_message_id="remote-1",
            executed_at="2026-04-18T09:40:00Z",
            raw_result={},
            error_message=None,
        )
        self.assertEqual(first["summary"]["triggered_count"], 1)

        updated = update_auto_trigger_rule(
            self.repo,
            rule_id=rule["id"],
            user_id=self.user_id,
            payload={
                **rule,
                "daily_risk_control": {"enabled": True, "profit_target": 40, "loss_limit": 0},
            },
        )

        self.assertFalse(updated["daily_risk_resume"]["resumed"])
        self.assertEqual(self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule['id'], user_id=self.user_id, stat_date=event['auto_trigger_stat_date'])['status'], 'stopped')
        resume_auto_trigger_rule_day(self.repo, rule_id=rule['id'], user_id=self.user_id,
                                    stat_date=event['auto_trigger_stat_date'])
        stat = self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule["id"],
            user_id=self.user_id,
            stat_date=event["auto_trigger_stat_date"],
        )
        self.assertEqual(stat["status"], "active")
        self.assertEqual(stat["stopped_reason"], "")

        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )
        self.assertEqual(second["summary"]["triggered_count"], 1)

    def test_manual_resume_rejects_when_current_threshold_still_hit(self):
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "仍达阈值不可继续",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "daily_risk_control": {"enabled": True, "profit_target": 10, "loss_limit": 0},
            },
        )["item"]
        today = datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
        with self.repo._connect() as conn:
            self.repo.upsert_auto_trigger_rule_daily_stat(
                conn,
                rule_id=rule["id"],
                user_id=self.user_id,
                stat_date=today,
                profit_delta=10,
                loss_delta=0,
                net_delta=10,
                result_type="hit",
                updated_at="2026-04-18T09:00:00Z",
            )
        self.repo.stop_auto_trigger_rule_day(
            rule_id=rule["id"],
            user_id=self.user_id,
            stat_date=today,
            reason="profit_target_hit",
        )

        with self.assertRaises(ValueError):
            resume_auto_trigger_rule_day(self.repo, rule_id=rule["id"], user_id=self.user_id, stat_date=today)

    def test_update_disabling_daily_risk_requires_explicit_resume(self):
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "取消日风控恢复路由日",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 9, "loss_limit": 0},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "继承风控路由",
                        "subscription_risk_mode": "disabled",
                    },
                ],
            },
        )["item"]
        route_id = rule["routes"][0]["id"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        event = self.repo.get_progression_event(job["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event["id"],
        )
        stat_date = event["auto_trigger_stat_date"]
        rule_stat = self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule["id"], user_id=self.user_id, stat_date=stat_date,
        )
        route_stat = self.repo.get_auto_trigger_route_daily_stat(
            route_id=route_id, user_id=self.user_id, stat_date=stat_date,
        )
        self.assertEqual(rule_stat["status"], "stopped")
        self.assertEqual(route_stat["status"], "stopped")

        updated = update_auto_trigger_rule(
            self.repo,
            rule_id=rule["id"],
            user_id=self.user_id,
            payload={
                **rule,
                "daily_risk_control": {"enabled": False, "profit_target": 0, "loss_limit": 0},
            },
        )
        self.assertFalse(updated["daily_risk_resume"]["resumed"])
        self.assertEqual(self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule['id'], user_id=self.user_id, stat_date=event['auto_trigger_stat_date'])['status'], 'stopped')
        resume_auto_trigger_rule_day(self.repo, rule_id=rule['id'], user_id=self.user_id,
                                    stat_date=event['auto_trigger_stat_date'])
        self.assertEqual(
            self.repo.get_auto_trigger_rule_daily_stat(
                rule_id=rule["id"], user_id=self.user_id, stat_date=stat_date,
            )["status"],
            "active",
        )
        self.assertEqual(
            self.repo.get_auto_trigger_route_daily_stat(
                route_id=route_id, user_id=self.user_id, stat_date=stat_date,
            )["status"],
            "active",
        )

        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )
        self.assertEqual(second["summary"]["triggered_count"], 1)

    def test_manual_resume_clears_route_only_daily_stop(self):
        second_target = self.repo.create_delivery_target_record(
            user_id=self.user_id,
            executor_type="telegram_group",
            target_key="-100654323",
            target_name="正式群 B",
            status="active",
        )
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由独立触顶后手动恢复",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 100, "loss_limit": 0},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "A 路由",
                        "route_risk_mode": "override",
                        "route_risk_control": {"enabled": True, "profit_target": 9, "loss_limit": 0},
                        "subscription_risk_mode": "disabled",
                    },
                    {
                        "delivery_target_id": second_target["id"],
                        "name": "B 路由",
                        "route_risk_mode": "inherit_rule",
                        "subscription_risk_mode": "disabled",
                    },
                ],
            },
        )["item"]
        route_a_id = rule["routes"][0]["id"]
        route_b_id = rule["routes"][1]["id"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        job_a = next(job for job in jobs if job["auto_trigger_route_id"] == route_a_id)
        event_a = self.repo.get_progression_event(job_a["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event_a["id"],
        )
        stat_date = event_a["auto_trigger_stat_date"]
        self.assertEqual(
            self.repo.get_auto_trigger_route_daily_stat(
                route_id=route_a_id, user_id=self.user_id, stat_date=stat_date,
            )["status"],
            "stopped",
        )
        self.assertEqual(
            self.repo.get_auto_trigger_rule_daily_stat(
                rule_id=rule["id"], user_id=self.user_id, stat_date=stat_date,
            )["status"],
            "active",
        )

        resumed = resume_auto_trigger_rule_day(self.repo, rule_id=rule["id"], user_id=self.user_id, stat_date=stat_date)
        self.assertTrue(resumed["resumed"])
        self.assertEqual(
            self.repo.get_auto_trigger_route_daily_stat(
                route_id=route_a_id, user_id=self.user_id, stat_date=stat_date,
            )["status"],
            "active",
        )

        job_b = next(job for job in jobs if job["auto_trigger_route_id"] == route_b_id)
        event_b = self.repo.get_progression_event(job_b["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="miss",
            progression_event_id=event_b["id"],
        )
        self.repo.report_job_result(
            job_id=str(job_b["id"]),
            executor_id="test-executor",
            attempt_no=1,
            delivery_status="sent",
            remote_message_id="remote-b-1",
            executed_at="2026-04-18T09:40:00Z",
            raw_result={},
            error_message=None,
        )

        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )
        self.assertEqual(second["summary"]["triggered_count"], 1)
        all_jobs = self.repo.list_execution_jobs(user_id=self.user_id, limit=10)
        route_a_jobs = [job for job in all_jobs if job["auto_trigger_route_id"] == route_a_id]
        route_b_jobs = [job for job in all_jobs if job["auto_trigger_route_id"] == route_b_id]
        self.assertEqual(len(route_a_jobs), 2)
        self.assertEqual(len(route_b_jobs), 2)

    def test_auto_trigger_profit_uses_event_stat_date_when_settled_after_midnight(self):
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "跨天统计",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": False},
                "daily_risk_control": {"enabled": True, "profit_target": 100, "loss_limit": 0},
            },
        )["item"]
        run = self.repo.ensure_auto_trigger_rule_run(
            rule_id=rule["id"],
            user_id=self.user_id,
            subscription_id=self.subscription["id"],
            stat_date="2026-04-18",
            started_issue_no="20260418099",
        )
        event = self.repo.create_progression_event_record(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            signal_id=self.signal["id"],
            issue_no="20260418099",
            progression_step=1,
            stake_amount=10,
            base_stake=10,
            multiplier=1,
            max_steps=1,
            refund_action="hold",
            cap_action="reset",
            auto_trigger_rule_id=rule["id"],
            auto_trigger_rule_run_id=run["id"],
            auto_trigger_stat_date="2026-04-18",
            status="pending",
        )

        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event["id"],
        )

        previous_day = self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule["id"],
            user_id=self.user_id,
            stat_date="2026-04-18",
        )
        self.assertEqual(previous_day["settled_event_count"], 1)
        self.assertEqual(previous_day["net_profit"], 10)

    def test_list_auto_trigger_rules_supports_selected_stat_date(self):
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "今日盈亏展示",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )["item"]
        stat_date = datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
        run = self.repo.ensure_auto_trigger_rule_run(
            rule_id=rule["id"],
            user_id=self.user_id,
            subscription_id=self.subscription["id"],
            stat_date=stat_date,
            started_issue_no="20260418001",
        )
        event = self.repo.create_progression_event_record(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            signal_id=self.signal["id"],
            issue_no="20260418001",
            progression_step=1,
            stake_amount=10,
            base_stake=10,
            multiplier=1,
            max_steps=1,
            refund_action="hold",
            cap_action="reset",
            auto_trigger_rule_id=rule["id"],
            auto_trigger_rule_run_id=run["id"],
            auto_trigger_stat_date=stat_date,
            status="pending",
        )

        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event["id"],
        )

        payload = list_auto_trigger_rules(self.repo, user_id=self.user_id, stat_date=stat_date)

        current = next(item for item in payload["items"] if item["id"] == rule["id"])
        self.assertEqual(current["stat_date"], stat_date)
        self.assertEqual(current["daily_stat"]["stat_date"], stat_date)
        self.assertEqual(current["daily_stat"]["settled_event_count"], 1)
        self.assertEqual(current["daily_stat"]["net_profit"], 10)

    def test_rule_activates_standby_subscription_when_conditions_match(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "待命自动跟单",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 10,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
            },
        )

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(result["summary"]["triggered_count"], 1)
        self.assertEqual(self.repo.get_subscription(self.subscription["id"])["status"], "active")
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["subscription_id"], self.subscription["id"])

    def test_standby_subscription_does_not_join_normal_dispatch_candidates(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )

        candidates = self.repo.list_dispatch_candidates(self.signal["id"])

        self.assertEqual(candidates, [])

    def test_rule_triggers_when_metric_miss_streak_reaches_threshold(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "大小连挂触发",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"type": "miss_streak", "metric": "big_small", "operator": "gte", "threshold": 5}
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(big_small_rate=80.0, combo_rate=80.0, big_small_miss_streak=5),
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["status"], "triggered")
        self.assertEqual(event["matched_conditions"][0]["type"], "miss_streak")
        self.assertEqual(event["matched_conditions"][0]["actual_miss_streak"], 5)

    def test_current_hit_streak_supports_unrestricted_and_selected_prediction_direction(self):
        self.repo.update_subscription_status(subscription_id=self.subscription["id"], user_id=self.user_id, status="standby")
        for offset, value in enumerate(("大", "小", "大")):
            self.repo.create_signal_record(source_id=self.source["id"], lottery_type="pc28", issue_no=str(20260418000 - offset),
                                           bet_type="big_small", bet_value=value)
        selected = {"type": "hit_streak", "metric": "big_small", "prediction_value": "大", "operator": "gte", "threshold": 3}
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload={
            "name": "连中方向", "scope_mode": "selected_subscriptions", "subscription_ids": [self.subscription["id"]],
            "conditions": [selected], "cooldown_issues": 0, "action": {"dispatch_latest_signal": False},
        })["item"]
        performance = self._performance_payload()
        performance["metrics"]["big_small"]["streaks"] = {"current_hit_streak": 3, "current_miss_streak": 0}
        self.assertEqual(run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: performance)["summary"]["triggered_count"], 0)
        updated = update_auto_trigger_rule(self.repo, rule_id=rule["id"], user_id=self.user_id,
                                          payload={"conditions": [{**selected, "prediction_value": ""}]})["item"]
        self.assertNotIn("prediction_value", updated["conditions"][0])
        with patch.object(self.repo, "list_source_prediction_streak_signals", side_effect=AssertionError("不限方向无需本地预测记录")):
            self.assertEqual(run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: performance)["summary"]["triggered_count"], 1)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["matched_conditions"][0]["actual_hit_streak"], 3)

    def test_selected_miss_direction_guard_is_scoped_to_source_and_round_trips(self):
        self.repo.update_subscription_status(subscription_id=self.subscription["id"], user_id=self.user_id, status="standby")
        for offset in range(2):
            self.repo.create_signal_record(source_id=self.source["id"], lottery_type="pc28", issue_no=str(20260418000 - offset),
                                           bet_type="big_small", bet_value="大")
        other = self.repo.create_source_record(owner_user_id=self.user_id, source_type="internal_ai", name="另一来源", status="active")
        self.repo.create_signal_record(source_id=other["id"], lottery_type="pc28", issue_no="20260418000", bet_type="big_small", bet_value="小")
        guard = {"type": "miss_streak", "metric": "big_small", "prediction_value": "大", "operator": "gte", "threshold": 2}
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload={
            "name": "指定方向附加条件", "scope_mode": "selected_subscriptions", "subscription_ids": [self.subscription["id"]],
            "conditions": [{"metric": "big_small", "operator": "lt", "threshold": 40}],
            "guard_groups": [{"conditions": [guard]}], "action": {"dispatch_latest_signal": False},
        })["item"]
        updated = update_auto_trigger_rule(self.repo, rule_id=rule["id"], user_id=self.user_id, payload={"name": "改名"})["item"]
        self.assertEqual(updated["guard_groups"][0]["conditions"][0]["prediction_value"], "大")
        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload(big_small_miss_streak=2))
        self.assertEqual(result["summary"]["triggered_count"], 1)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        match = next(c for c in event["matched_conditions"] if c["type"] == "miss_streak")
        self.assertEqual(match["actual_miss_streak"], 2)
        self.assertTrue(match["streak_complete"])

    def test_absence_triggers_regular_subscription_and_rejects_duplicate_draw(self):
        self.repo.update_subscription_status(subscription_id=self.subscription["id"], user_id=self.user_id, status="standby")
        create_legacy_rule(self.repo, user_id=self.user_id, payload={
            "name": "连续不出", "scope_mode": "selected_subscriptions", "subscription_ids": [self.subscription["id"]],
            "conditions": [{"type": "draw_absence", "metric": "combo", "bet_value": "大双", "operator": "gte", "threshold": 3}],
            "cooldown_issues": 0, "action": {"dispatch_latest_signal": False},
        })
        items = [{"issue_no": str(20260418000 - offset), "result_number": value} for offset, value in enumerate((9, 17, 0, 16))]
        clock = {"latest_issue_no": "20260418000", "stale": False}
        def no_prediction_fetch(url):
            self.fail("连续不出不需要预测统计")
        with patch("pc28touzhu.services.auto_trigger_service.fetch_pc28_recent_draws_deep", return_value={"items": items}):
            first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, draw_clock=clock, fetcher=no_prediction_fetch)
            self.assertEqual(first["summary"]["triggered_count"], 1)
            self.repo.update_subscription_status(subscription_id=self.subscription["id"], user_id=self.user_id, status="standby")
            again = run_auto_trigger_cycle(self.repo, user_id=self.user_id, draw_clock=clock, fetcher=no_prediction_fetch)
            self.assertEqual(again["summary"]["triggered_count"], 0)
            self.assertEqual(again["rules"][0]["events"][0]["reason"], "draw_issue_already_triggered")

    def test_condition_trigger_skips_when_signal_already_drawn_then_retries_fresh(self):
        # 信号源逐期发布滞后于开奖结算时（实测差 2~5 秒），条件命中瞬间的最新 ready 信号
        # 正是刚结算那一期。过去这段会被建轮+记 triggered+进冷却，留下一堆永不下单的空壳轮次；
        # 修复后应与派单共用封盘闸预判：不可投则记 skipped 交给下个周期用新信号重试。
        now = datetime(2026, 4, 18, 9, 30, 0, tzinfo=timezone.utc)
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "空壳轮次回归",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"type": "miss_streak", "metric": "big_small", "operator": "gte", "threshold": 5}
                ],
                "action": {"dispatch_latest_signal": True},
            },
        )["item"]
        performance = lambda url: self._performance_payload(
            issue_no="20260418001", big_small_rate=80.0, combo_rate=80.0, big_small_miss_streak=5,
        )
        drawn_clock = {
            "latest_issue_no": "20260418001",
            "latest_open_time": (now - timedelta(seconds=100)).isoformat(),
            "fetched_at": now.isoformat(),
        }
        with patch("pc28touzhu.executor.db_repository._utc_now_iso", return_value=now.isoformat().replace("+00:00", "Z")), patch(
            "pc28touzhu.services.dispatch_service._utc_now", return_value=now
        ):
            first = run_auto_trigger_cycle(
                self.repo, user_id=self.user_id, rule_id=rule["id"],
                fetcher=performance, now=now, draw_clock=drawn_clock,
            )
        self.assertEqual(first["summary"]["triggered_count"], 0)
        self.assertEqual(first["summary"]["skipped_count"], 1)
        event = first["rules"][0]["events"][0]
        self.assertEqual(event["status"], "skipped")
        self.assertEqual(event["reason"], "issue_already_drawn")
        self.assertEqual(event["snapshot"]["dispatch_gate"]["signal_issue_no"], "20260418001")
        self.assertEqual(self.repo.list_execution_jobs(user_id=self.user_id), [])
        # 不得留下空壳轮次，也不得记 triggered 触发冷却
        self.assertEqual(self.repo.list_active_auto_trigger_rule_runs(rule_id=rule["id"], user_id=self.user_id), [])

        # 下一期信号就绪（offset 1）且余量充足后，同条件重试即可正常派单
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-04-18T09:30:30Z",
        )
        fresh_clock = {
            "latest_issue_no": "20260418001",
            "latest_open_time": (now + timedelta(seconds=200)).isoformat(),
            "fetched_at": now.isoformat(),
        }
        with patch("pc28touzhu.executor.db_repository._utc_now_iso", return_value=now.isoformat().replace("+00:00", "Z")), patch(
            "pc28touzhu.services.dispatch_service._utc_now", return_value=now
        ):
            second = run_auto_trigger_cycle(
                self.repo, user_id=self.user_id, rule_id=rule["id"],
                fetcher=performance, now=now, draw_clock=fresh_clock,
            )
        self.assertEqual(second["summary"]["triggered_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["subscription_id"], self.subscription["id"])
        trigger = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(trigger["status"], "triggered")
        run = next(iter(self.repo.list_active_auto_trigger_rule_runs(rule_id=rule["id"], user_id=self.user_id)), None)
        self.assertIsNotNone(run)

    def test_rule_daily_hit_rate_gate_stops_day_after_settlements(self):
        # 只开命中率熔断（不配置盈/损）：当日结算满 N 单且命中率低于阈值 → 当日停止触发，
        # 后续触发按 daily_risk_stopped 跳过，且熔断未恢复时禁止手动恢复当日。
        from pc28touzhu.services.platform_service import update_subscription

        update_subscription(
            self.repo,
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            payload={
                "source_id": self.source["id"],
                "strategy_v2": {
                    "play_filter": {"mode": "selected", "selected_keys": ["big_small:大", "big_small:小"]},
                    "staking_policy": {"mode": "fixed", "fixed_amount": 10},
                    "settlement_policy": {"rule_source": "follow_signal", "settlement_rule_id": None, "fallback_profit_ratio": 1},
                    "risk_control": {"enabled": False},
                    "dispatch": {"expire_after_seconds": 120, "delivery_target_ids": [self.repo.list_delivery_targets(self.user_id)[0]["id"]]},
                },
            },
        )
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "命中率熔断",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {
                    "enabled": True,
                    "profit_target": 0,
                    "loss_limit": 0,
                    "hit_rate_gate": {"enabled": True, "threshold": 50, "min_settled_count": 3},
                },
            },
        )["item"]

        # 第 1 单由规则触发开出；规则轮开跑后，后续单据由直派自动归属当前规则轮。
        first = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418000"),
        )
        self.assertEqual(first["summary"]["triggered_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        for index, signal_issue in enumerate(("20260418002", "20260418003")):
            follow_signal = self.repo.create_signal_record(
                source_id=self.source["id"], lottery_type="pc28", issue_no=signal_issue,
                bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
                published_at="2026-04-18T09:1%d:00Z" % index,
            )
            dispatch_signal(self.repo, follow_signal["id"])
            jobs = self.repo.list_execution_jobs(user_id=self.user_id)
            self.assertEqual(len(jobs), index + 2)

        # 三单全部结算为未中：满 3 单且命中率 0% < 50% → 当日熔断
        for job in jobs:
            self.repo.report_job_result(
                job_id=str(job["id"]), executor_id="test-executor", attempt_no=1,
                delivery_status="delivered", remote_message_id="msg-%s" % job["id"],
                executed_at="2026-04-18T09:30:30Z", raw_result={}, error_message=None,
            )
            self.repo.settle_progression_event(
                subscription_id=self.subscription["id"],
                user_id=self.user_id,
                result_type="miss",
                progression_event_id=job["progression_event_id"],
            )

        rules_payload = list_auto_trigger_rules(self.repo, user_id=self.user_id)
        stat = rules_payload["items"][0]["daily_stat"]
        self.assertEqual(stat["status"], "stopped")
        self.assertEqual(stat["stopped_reason"], "daily_hit_rate_low")
        self.assertEqual(stat["miss_count"], 3)

        blocked = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418003"),
        )
        self.assertEqual(blocked["summary"]["triggered_count"], 0)
        self.assertEqual(blocked["summary"]["skipped_count"], 1)
        self.assertEqual(blocked["rules"][0]["events"][0]["reason"], "daily_risk_stopped")

        after_signal = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418004",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-04-18T09:45:00Z",
        )
        blocked_dispatch = dispatch_signal(self.repo, after_signal["id"])
        self.assertEqual(blocked_dispatch["created_count"], 0)

        rule_id = rules_payload["items"][0]["id"]
        with self.assertRaises(ValueError):
            resume_auto_trigger_rule_day(self.repo, rule_id=rule_id, user_id=self.user_id)

    def test_route_daily_hit_rate_gate_stops_route_day(self):
        target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由命中率熔断",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "routes": [
                    {
                        "delivery_target_id": target["id"],
                        "route_risk_mode": "override",
                        "route_risk_control": {
                            "enabled": True,
                            "profit_target": 0,
                            "loss_limit": 0,
                            "hit_rate_gate": {"enabled": True, "threshold": 50, "min_settled_count": 2},
                        },
                        "subscription_risk_mode": "disabled",
                    },
                ],
            },
        )["item"]
        route_id = rule["routes"][0]["id"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        first_job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        self.repo.report_job_result(
            job_id=str(first_job["id"]), executor_id="test-executor", attempt_no=1,
            delivery_status="delivered", remote_message_id="msg-1",
            executed_at="2026-04-18T09:35:30Z", raw_result={}, error_message=None,
        )
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"], user_id=self.user_id,
            result_type="miss", progression_event_id=first_job["progression_event_id"],
        )
        route_stat = self.repo.get_auto_trigger_route_daily_stat(
            route_id=route_id, user_id=self.user_id, stat_date=first_job and self.repo.get_progression_event(first_job["progression_event_id"])["auto_trigger_stat_date"],
        )
        self.assertEqual(str(route_stat.get("status") or ""), "active")

        second_signal = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-04-18T09:40:00Z",
        )
        dispatch_signal(self.repo, second_signal["id"])
        second_job = [job for job in self.repo.list_execution_jobs(user_id=self.user_id) if job["signal_id"] == second_signal["id"]][0]
        self.repo.report_job_result(
            job_id=str(second_job["id"]), executor_id="test-executor", attempt_no=1,
            delivery_status="delivered", remote_message_id="msg-2",
            executed_at="2026-04-18T09:42:30Z", raw_result={}, error_message=None,
        )
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"], user_id=self.user_id,
            result_type="miss", progression_event_id=second_job["progression_event_id"],
        )
        second_event = self.repo.get_progression_event(second_job["progression_event_id"])
        route_stat = self.repo.get_auto_trigger_route_daily_stat(
            route_id=route_id, user_id=self.user_id, stat_date=second_event["auto_trigger_stat_date"],
        )
        self.assertEqual(route_stat["status"], "stopped")
        self.assertEqual(route_stat["stopped_reason"], "daily_hit_rate_low")

        blocked = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )
        self.assertEqual(blocked["summary"]["triggered_count"], 0)
        self.assertEqual(blocked["rules"][0]["events"][0]["reason"], "route_daily_risk_stopped")

    def test_rule_hit_rate_gate_marks_stopped_at_trigger_time_when_ledger_already_breached(self):
        # 当天中途才开启熔断、账本已不达标：触发评估这一刻就按当日账本判定，
        # 当场落 stopped 并跳过开轮（不必等下一次结算才补标记）。
        from datetime import timedelta
        from pc28touzhu.services.auto_trigger_service import list_auto_trigger_rules

        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "中途开启熔断",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {
                    "enabled": True,
                    "profit_target": 0,
                    "loss_limit": 0,
                    "hit_rate_gate": {"enabled": True, "threshold": 50, "min_settled_count": 2},
                },
            },
        )["item"]
        today = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
        with self.repo._connect() as conn:
            conn.execute(
                """
                INSERT INTO auto_trigger_rule_daily_stats(
                    rule_id, user_id, stat_date, profit_amount, loss_amount, net_profit,
                    settled_event_count, hit_count, miss_count, refund_count, status
                ) VALUES (?, ?, ?, 0, 30, -30, 3, 0, 3, 0, 'active')
                """,
                (rule["id"], self.user_id, today),
            )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(),
        )
        self.assertEqual(result["summary"]["triggered_count"], 0)
        self.assertEqual(result["summary"]["skipped_count"], 1)
        self.assertEqual(result["rules"][0]["events"][0]["reason"], "daily_risk_stopped")

        stat = list_auto_trigger_rules(self.repo, user_id=self.user_id)["items"][0]["daily_stat"]
        self.assertEqual(stat["status"], "stopped")
        self.assertEqual(stat["stopped_reason"], "daily_hit_rate_low")

    def test_subscription_hit_rate_gate_blocks_direct_dispatch(self):
        from datetime import timedelta
        from pc28touzhu.services.platform_service import update_subscription

        update_subscription(
            self.repo,
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            payload={
                "source_id": self.source["id"],
                "strategy_v2": {
                    "play_filter": {"mode": "selected", "selected_keys": ["odd_even:单", "odd_even:双"]},
                    "staking_policy": {"mode": "fixed", "fixed_amount": 10},
                    "settlement_policy": {"rule_source": "follow_signal", "settlement_rule_id": None, "fallback_profit_ratio": 1},
                    "risk_control": {
                        "enabled": True,
                        "profit_target": 0,
                        "loss_limit": 0,
                        "hit_rate_gate": {"enabled": True, "threshold": 50, "min_settled_count": 2},
                    },
                    "dispatch": {"expire_after_seconds": 120, "delivery_target_ids": [self.repo.list_delivery_targets(self.user_id)[0]["id"]]},
                },
            },
        )
        gated = self.subscription
        today = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
        with self.repo._connect() as conn:
            conn.execute(
                """
                INSERT INTO subscription_daily_stats(
                    stat_date, user_id, subscription_id, source_id,
                    profit_amount, loss_amount, net_profit,
                    settled_event_count, hit_count, miss_count, refund_count
                ) VALUES (?, ?, ?, ?, 0, 20, -20, 2, 0, 2, 0)
                """,
                (today, self.user_id, gated["id"], self.source["id"]),
            )

        blocked_signal = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418010",
            bet_type="odd_even", bet_value="双", normalized_payload={"message_text": "双10"},
            published_at="2026-04-18T10:00:00Z",
        )
        blocked = dispatch_signal(self.repo, blocked_signal["id"])
        self.assertEqual(blocked["created_count"], 0)
        self.assertEqual(blocked["skipped_count"], 1)

        # 命中率回到阈值之上（1中1未中=50%）后恢复直派
        with self.repo._connect() as conn:
            conn.execute(
                "UPDATE subscription_daily_stats SET hit_count = 1, miss_count = 1 WHERE subscription_id = ?",
                (gated["id"],),
            )
        allowed_signal = self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418011",
            bet_type="odd_even", bet_value="双", normalized_payload={"message_text": "双10"},
            published_at="2026-04-18T10:03:00Z",
        )
        allowed = dispatch_signal(self.repo, allowed_signal["id"])
        self.assertEqual(allowed["created_count"], 1)

    def test_guard_group_pairs_same_metric_before_cross_metric_conditions(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "同玩法附加条件优先",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "guard_groups": [
                    {
                        "conditions": [
                            {"type": "miss_streak", "metric": "big_small", "operator": "gte", "threshold": 5},
                            {"type": "miss_streak", "metric": "combo", "operator": "gte", "threshold": 5},
                        ]
                    }
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(big_small_rate=38.0, combo_miss_streak=5),
        )

        self.assertEqual(result["summary"]["triggered_count"], 0)
        self.assertEqual(self.repo.list_auto_trigger_events(user_id=self.user_id, limit=10), [])

    def test_guard_group_uses_cross_metric_when_same_metric_is_absent(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "跨玩法附加条件",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "guard_groups": [
                    {
                        "conditions": [
                            {"type": "miss_streak", "metric": "combo", "operator": "gte", "threshold": 5}
                        ]
                    }
                ],
                "action": {
                    "dispatch_latest_signal": False,
                    "play_filter_action": "matched_metric",
                },
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(big_small_rate=38.0, combo_miss_streak=5),
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        updated = self.repo.get_subscription(self.subscription["id"])
        self.assertEqual(updated["strategy_v2"]["play_filter"]["selected_keys"], ["big_small:大", "big_small:小"])
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual([condition["metric"] for condition in event["matched_conditions"]], ["big_small", "combo"])
        self.assertEqual(event["snapshot"]["matched_primary_condition"]["metric"], "big_small")

    def test_all_guard_groups_must_pass(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "多个附加条件区",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "guard_groups": [
                    {"conditions": [{"type": "miss_streak", "metric": "big_small", "operator": "gte", "threshold": 5}]},
                    {"conditions": [{"type": "miss_streak", "metric": "combo", "operator": "gte", "threshold": 3}]},
                ],
                "action": {"dispatch_latest_signal": False},
            },
        )

        failed = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(big_small_rate=38.0, big_small_miss_streak=5, combo_miss_streak=2),
        )
        passed = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418001", big_small_rate=38.0, big_small_miss_streak=5, combo_miss_streak=3),
        )

        self.assertEqual(failed["summary"]["triggered_count"], 0)
        self.assertEqual(passed["summary"]["triggered_count"], 1)

    def test_first_successful_primary_path_controls_matched_metric_action(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "第一条成功路径",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100},
                    {"metric": "combo", "operator": "lt", "threshold": 20, "min_sample_count": 100},
                ],
                "guard_groups": [
                    {
                        "conditions": [
                            {"type": "miss_streak", "metric": "big_small", "operator": "gte", "threshold": 5},
                            {"type": "miss_streak", "metric": "combo", "operator": "gte", "threshold": 5},
                        ]
                    }
                ],
                "action": {
                    "dispatch_latest_signal": False,
                    "play_filter_action": "matched_metric",
                },
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(big_small_rate=38.0, combo_rate=19.0, big_small_miss_streak=0, combo_miss_streak=5),
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        updated = self.repo.get_subscription(self.subscription["id"])
        self.assertEqual(
            updated["strategy_v2"]["play_filter"]["selected_keys"],
            ["combo:大单", "combo:大双", "combo:小单", "combo:小双"],
        )
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["snapshot"]["matched_primary_condition"]["metric"], "combo")

    def test_rule_skips_when_multiple_distinct_metrics_match_if_enabled(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "多指标保护",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100},
                    {"metric": "combo", "operator": "lt", "threshold": 20, "min_sample_count": 100},
                ],
                "action": {
                    "dispatch_latest_signal": False,
                    "skip_multiple_metrics_matched": True,
                },
            },
        )["item"]

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(result["summary"]["triggered_count"], 0)
        self.assertEqual(result["summary"]["skipped_count"], 1)
        self.assertEqual(self.repo.get_subscription(self.subscription["id"])["status"], "standby")
        self.assertEqual(self.repo.list_execution_jobs(user_id=self.user_id), [])
        self.assertEqual(self.repo.get_auto_trigger_rule(rule["id"])["last_triggered_issue_no"], "")
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["status"], "skipped")
        self.assertEqual(event["reason"], "multiple_metrics_matched")
        self.assertEqual({condition["metric"] for condition in event["matched_conditions"]}, {"big_small", "combo"})

    def test_rule_does_not_skip_when_duplicate_conditions_match_same_metric(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "同指标重复条件",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100},
                    {"metric": "big_small", "operator": "lt", "threshold": 45, "min_sample_count": 100},
                ],
                "action": {
                    "dispatch_latest_signal": False,
                    "skip_multiple_metrics_matched": True,
                },
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(combo_rate=99.0),
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        self.assertEqual(result["summary"]["skipped_count"], 0)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["status"], "triggered")
        self.assertEqual(event["reason"], "conditions_matched")
        self.assertEqual([condition["metric"] for condition in event["matched_conditions"]], ["big_small", "big_small"])

    def test_cooldown_prevents_repeated_trigger_for_same_subscription(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "组合低命中",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 10,
                "conditions": [
                    {"metric": "combo", "operator": "lt", "threshold": 20, "min_sample_count": 100}
                ],
            },
        )

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        second = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(first["summary"]["triggered_count"], 1)
        self.assertEqual(second["summary"]["triggered_count"], 0)
        self.assertEqual(second["summary"]["skipped_count"], 1)
        events = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=10)
        self.assertEqual(events[0]["reason"], "subscription_has_open_run")
        skipped_events = self.repo.list_auto_trigger_events(user_id=self.user_id, status="skipped", limit=10)
        self.assertEqual(len(skipped_events), 1)
        self.assertEqual(skipped_events[0]["reason"], "subscription_has_open_run")

    def test_repeated_skipped_event_is_deduplicated(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "跳过去重",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 10,
                "conditions": [
                    {"metric": "combo", "operator": "lt", "threshold": 20, "min_sample_count": 100}
                ],
            },
        )

        run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        second = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        third = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(second["summary"]["skipped_count"], 1)
        self.assertEqual(third["summary"]["skipped_count"], 1)
        skipped_events = self.repo.list_auto_trigger_events(user_id=self.user_id, status="skipped", limit=10)
        self.assertEqual(len(skipped_events), 1)
        self.assertEqual(skipped_events[0]["reason"], "subscription_has_open_run")

    def test_repeated_failed_event_is_deduplicated(self):
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "失败去重",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "combo", "operator": "lt", "threshold": 20, "min_sample_count": 100}
                ],
            },
        )

        def failing_fetcher(_url):
            raise RuntimeError("performance_unavailable")

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=failing_fetcher)
        second = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=failing_fetcher)

        self.assertEqual(first["summary"]["failed_count"], 1)
        self.assertEqual(second["summary"]["failed_count"], 1)
        failed_events = self.repo.list_auto_trigger_events(user_id=self.user_id, status="failed", limit=10)
        self.assertEqual(len(failed_events), 1)
        self.assertEqual(failed_events[0]["reason"], "performance_unavailable")

    def test_auto_trigger_cycle_prunes_expired_events(self):
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "记录保留",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "combo", "operator": "lt", "threshold": 1, "min_sample_count": 100}
                ],
            },
        )["item"]
        old_skipped = self.repo.record_auto_trigger_event(
            rule_id=rule["id"],
            user_id=self.user_id,
            subscription_id=self.subscription["id"],
            source_id=self.source["id"],
            status="skipped",
            reason="cooldown",
        )
        old_triggered = self.repo.record_auto_trigger_event(
            rule_id=rule["id"],
            user_id=self.user_id,
            subscription_id=self.subscription["id"],
            source_id=self.source["id"],
            status="triggered",
            reason="conditions_matched",
        )
        old_failed = self.repo.record_auto_trigger_event(
            rule_id=rule["id"],
            user_id=self.user_id,
            subscription_id=self.subscription["id"],
            source_id=self.source["id"],
            status="failed",
            reason="fetch_failed",
        )
        recent_skipped = self.repo.record_auto_trigger_event(
            rule_id=rule["id"],
            user_id=self.user_id,
            subscription_id=self.subscription["id"],
            source_id=self.source["id"],
            status="skipped",
            reason="source_not_active",
        )
        with self.repo._connect() as conn:
            for item in [old_skipped, old_triggered, old_failed]:
                conn.execute(
                    "UPDATE auto_trigger_events SET created_at = ? WHERE id = ?",
                    ("2000-01-01T00:00:00Z", int(item["id"])),
                )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(combo_rate=99.0, big_small_rate=99.0),
        )

        self.assertEqual(result["cleanup"]["deleted_count"], 3)
        events = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=20)
        event_ids = {item["id"] for item in events}
        self.assertNotIn(old_skipped["id"], event_ids)
        self.assertNotIn(old_triggered["id"], event_ids)
        self.assertNotIn(old_failed["id"], event_ids)
        self.assertIn(recent_skipped["id"], event_ids)

    def test_matched_metric_action_uses_condition_order_as_priority(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "按优先级切换玩法",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "combo", "operator": "lt", "threshold": 20, "min_sample_count": 100},
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100},
                ],
                "action": {
                    "dispatch_latest_signal": False,
                    "play_filter_action": "matched_metric",
                },
            },
        )

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(result["summary"]["triggered_count"], 1)
        updated = self.repo.get_subscription(self.subscription["id"])
        self.assertEqual(updated["strategy_v2"]["play_filter"]["mode"], "selected")
        self.assertEqual(
            updated["strategy_v2"]["play_filter"]["selected_keys"],
            ["combo:大单", "combo:大双", "combo:小单", "combo:小双"],
        )
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["snapshot"]["play_filter_result"]["target_metric"], "combo")

    def test_fixed_metric_action_switches_to_configured_metric(self):
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            status="standby",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "固定切到单双",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "combo", "operator": "lt", "threshold": 20, "min_sample_count": 100},
                ],
                "action": {
                    "dispatch_latest_signal": False,
                    "play_filter_action": "fixed_metric",
                    "fixed_metric": "odd_even",
                },
            },
        )

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(result["summary"]["triggered_count"], 1)
        updated = self.repo.get_subscription(self.subscription["id"])
        self.assertEqual(updated["strategy_v2"]["play_filter"]["selected_keys"], ["odd_even:单", "odd_even:双"])

    def test_active_subscription_without_open_run_can_trigger(self):
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "运行中空闲可触发",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
            },
        )

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(result["summary"]["triggered_count"], 1)
        self.assertEqual(result["summary"]["skipped_count"], 0)
        self.assertEqual(len(self.repo.list_execution_jobs(user_id=self.user_id)), 1)
        event = self.repo.list_auto_trigger_events(user_id=self.user_id, limit=1)[0]
        self.assertEqual(event["status"], "triggered")
        self.assertEqual(event["reason"], "conditions_matched")

    def test_running_round_below_threshold_is_not_restarted_by_rule(self):
        """活跃订阅当前轮次仍在跑（有 active runtime_run、未达止盈止损），即使命中条件也不应被自动开新一轮。"""
        # 模拟"轮次还在跑"：直接植入一条 active 的 subscription_runtime_runs，financial 中 threshold_status 留空
        with self.repo._connect() as conn:
            conn.execute(
                """
                INSERT INTO subscription_runtime_runs(
                    subscription_id, user_id, status, started_issue_no, started_at, start_reason,
                    ended_at, end_reason, last_issue_no, last_result_type,
                    realized_profit, realized_loss, net_profit,
                    settled_event_count, hit_count, miss_count, refund_count,
                    baseline_reset_at, baseline_reset_note, created_at, updated_at
                ) VALUES (?, ?, 'active', ?, ?, 'auto_started', NULL, '', ?, 'miss', 0, 5, -5, 5, 2, 3, 0, NULL, '', ?, ?)
                """,
                (
                    int(self.subscription["id"]),
                    int(self.user_id),
                    "20260418000",
                    "2026-04-18T08:00:00Z",
                    "20260418004",
                    "2026-04-18T08:00:00Z",
                    "2026-04-18T09:00:00Z",
                ),
            )
            conn.execute(
                """
                INSERT INTO subscription_financial_state(
                    subscription_id, user_id, realized_profit, realized_loss, net_profit,
                    threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                    last_settled_event_id, last_settled_at, updated_at
                ) VALUES (?, ?, 0, 5, -5, '', '', NULL, '', NULL, ?, ?)
                """,
                (
                    int(self.subscription["id"]),
                    int(self.user_id),
                    "2026-04-18T09:00:00Z",
                    "2026-04-18T09:00:00Z",
                ),
            )

        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "未达阈值不应打断在跑轮次",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
            },
        )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(),
        )

        # 应被 subscription_has_open_run 拦截，轮次不被打断、信号不下发
        self.assertEqual(result["summary"]["triggered_count"], 0)
        self.assertEqual(result["summary"]["skipped_count"], 1)
        self.assertEqual(len(self.repo.list_execution_jobs(user_id=self.user_id)), 0)
        skipped_events = self.repo.list_auto_trigger_events(user_id=self.user_id, status="skipped", limit=10)
        self.assertEqual(len(skipped_events), 1)
        self.assertEqual(skipped_events[0]["reason"], "subscription_has_open_run")

        # 当前 active runtime_run 应保持不动
        runtime_history = self.repo.list_subscription_runtime_runs(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            limit=5,
        )
        self.assertEqual(runtime_history[0]["status"], "active")

    def test_rule_routes_dispatch_independent_jobs_and_settlement_rules(self):
        second_target = self.repo.create_delivery_target_record(
            user_id=self.user_id,
            executor_type="telegram_group",
            target_key="-100654321",
            target_name="正式群",
            status="active",
        )
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "多路由自动投注",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 20, "loss_limit": 0},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "risk_mode": "inherit",
                        "settlement_mode": "override",
                        "settlement_policy": {"settlement_rule_id": "pc28_netdisk_regular"},
                    },
                    {
                        "delivery_target_id": second_target["id"],
                        "name": "正式群路由",
                        "risk_mode": "inherit",
                        "settlement_mode": "override",
                        "settlement_policy": {"settlement_rule_id": "pc28_high_regular"},
                    },
                ],
            },
        )["item"]

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(result["summary"]["triggered_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 2)
        route_ids = {route["id"] for route in rule["routes"]}
        self.assertEqual({job["auto_trigger_route_id"] for job in jobs}, route_ids)
        events = [self.repo.get_progression_event(job["progression_event_id"]) for job in jobs]
        self.assertEqual({event["auto_trigger_route_id"] for event in events}, route_ids)
        self.assertEqual(
            {event["settlement_rule_id"] for event in events},
            {"pc28_netdisk_regular", "pc28_high_regular"},
        )
        for event in events:
            self.assertEqual(event["auto_trigger_rule_id"], rule["id"])
            self.assertTrue(event["auto_trigger_rule_run_id"])
            self.assertTrue(event["auto_trigger_stat_date"])

    def test_route_settlement_overlay_does_not_affect_inherit_route(self):
        self.repo.update_subscription_record(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            source_id=self.source["id"],
            strategy={
                "play_filter": {"mode": "selected", "selected_keys": ["big_small:大", "big_small:小"]},
                "staking_policy": {"mode": "fixed", "fixed_amount": 10},
                "settlement_policy": {
                    "rule_source": "subscription_fixed",
                    "settlement_rule_id": "pc28_high_regular",
                    "fallback_profit_ratio": 1.0,
                },
            },
            status="active",
        )
        second_target = self.repo.create_delivery_target_record(
            user_id=self.user_id,
            executor_type="telegram_group",
            target_key="-100654322",
            target_name="覆盖赔率群",
            status="active",
        )
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由赔率覆盖",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "继承方案",
                        "risk_mode": "inherit",
                        "settlement_mode": "inherit",
                        "settlement_policy": {
                            "settlement_rule_id": "pc28_fullpay_2_8_regular",
                            "odds_overrides": {"big_small": 2.9, "odd_even": 2.9},
                        },
                    },
                    {
                        "delivery_target_id": second_target["id"],
                        "name": "覆盖满赔2.8",
                        "risk_mode": "inherit",
                        "settlement_mode": "override",
                        "settlement_policy": {
                            "settlement_rule_id": "pc28_fullpay_2_8_regular",
                            "odds_overrides": {
                                "big_small": 2.9,
                                "odd_even": 2.9,
                                "combo": {"小单": 6.79, "大双": 6.79, "大单": 6.4, "小双": 6.4},
                            },
                        },
                    },
                ],
            },
        )["item"]
        inherit_route = next(route for route in rule["routes"] if route["settlement_mode"] == "inherit")
        override_route = next(route for route in rule["routes"] if route["settlement_mode"] == "override")
        self.assertEqual(inherit_route["settlement_policy"], {})
        self.assertEqual(override_route["settlement_policy"]["settlement_rule_id"], "pc28_fullpay_2_8_regular")
        self.assertEqual(
            override_route["settlement_policy"]["odds_overrides"],
            {"big_small": 2.9, "odd_even": 2.9, "combo": {"大单": 6.4, "小双": 6.4}},
        )

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(result["summary"]["triggered_count"], 1)
        events = [
            self.repo.get_progression_event(job["progression_event_id"])
            for job in self.repo.list_execution_jobs(user_id=self.user_id)
        ]
        by_route = {event["auto_trigger_route_id"]: event for event in events}
        inherit_event = by_route[inherit_route["id"]]
        override_event = by_route[override_route["id"]]
        self.assertEqual(inherit_event["settlement_rule_id"], "pc28_high_regular")
        self.assertEqual(inherit_event["settlement_snapshot"]["odds_overrides"], {})
        self.assertEqual(inherit_event["settlement_snapshot"]["implemented_odds"]["big_small"], 2.846)
        self.assertEqual(override_event["settlement_rule_id"], "pc28_fullpay_2_8_regular")
        self.assertEqual(override_event["settlement_snapshot"]["odds_overrides"]["big_small"], 2.9)
        self.assertEqual(override_event["settlement_snapshot"]["resolved_odds"]["big_small"], 2.9)
        self.assertEqual(override_event["settlement_snapshot"]["resolved_odds"]["combo"]["大单"], 6.4)

    def test_route_dispatch_allows_signal_matching_performance_issue(self):
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "同期期号路由自动投注",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "risk_mode": "inherit",
                    },
                ],
            },
        )["item"]

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418001"),
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        event = result["rules"][0]["events"][0]
        self.assertEqual(event["snapshot"]["dispatch_result"]["created_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["auto_trigger_route_id"], rule["routes"][0]["id"])
        progression_event = self.repo.get_progression_event(jobs[0]["progression_event_id"])
        self.assertEqual(progression_event["auto_trigger_route_id"], rule["routes"][0]["id"])

    def test_route_open_run_skip_uses_specific_reason_and_deduplicates(self):
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由在跑时跳过",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "risk_mode": "inherit",
                    },
                ],
            },
        )

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        second = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        third = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(first["summary"]["triggered_count"], 1)
        self.assertEqual(second["summary"]["skipped_count"], 1)
        self.assertEqual(third["summary"]["skipped_count"], 1)
        self.assertEqual(len(self.repo.list_execution_jobs(user_id=self.user_id)), 1)
        skipped_events = self.repo.list_auto_trigger_events(user_id=self.user_id, status="skipped", limit=10)
        self.assertEqual(len(skipped_events), 1)
        self.assertEqual(skipped_events[0]["reason"], "route_has_open_run")
        skipped_routes = skipped_events[0]["snapshot"]["play_filter_result"]["skipped_routes"]
        self.assertEqual(skipped_routes[0]["reason"], "route_has_open_run")

    def test_route_dispatch_ignores_legacy_global_subscription_threshold_state(self):
        with self.repo._connect() as conn:
            conn.execute(
                """
                INSERT INTO subscription_financial_state(
                    subscription_id, user_id, realized_profit, realized_loss, net_profit,
                    threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                    last_settled_event_id, last_settled_at, updated_at
                ) VALUES (?, ?, 0, 10, -10, 'loss_limit_hit', '旧订阅止损状态', NULL, '', NULL, ?, ?)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    threshold_status = excluded.threshold_status,
                    stopped_reason = excluded.stopped_reason,
                    updated_at = excluded.updated_at
                """,
                (self.subscription["id"], self.user_id, "2026-04-18T09:20:00Z", "2026-04-18T09:20:00Z"),
            )
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由初次触发不受全局订阅旧风控影响",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "route_risk_mode": "override",
                        "route_risk_control": {"enabled": True, "profit_target": 20, "loss_limit": 20},
                        "subscription_risk_mode": "override",
                        "subscription_risk_control": {"enabled": True, "profit_target": 20, "loss_limit": 20},
                    },
                ],
            },
        )

        result = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())

        self.assertEqual(result["summary"]["triggered_count"], 1)
        event = result["rules"][0]["events"][0]
        self.assertEqual(event["snapshot"]["dispatch_result"]["created_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(self.repo.get_subscription_financial_state(self.subscription["id"])["threshold_status"], "loss_limit_hit")

    def test_active_route_continues_when_global_subscription_threshold_is_stopped(self):
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由续单不受全局订阅旧风控影响",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "risk_mode": "inherit",
                    },
                ],
            },
        )["item"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        route_id = rule["routes"][0]["id"]
        first_job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        first_event = self.repo.get_progression_event(first_job["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="refund",
            progression_event_id=first_event["id"],
        )
        self.repo.report_job_result(
            job_id=str(first_job["id"]),
            executor_id="test-executor",
            attempt_no=1,
            delivery_status="sent",
            remote_message_id="remote-route-1",
            executed_at="2026-04-18T09:32:00Z",
            raw_result={},
            error_message=None,
        )
        with self.repo._connect() as conn:
            conn.execute(
                """
                INSERT INTO subscription_financial_state(
                    subscription_id, user_id, realized_profit, realized_loss, net_profit,
                    threshold_status, stopped_reason, baseline_reset_at, baseline_reset_note,
                    last_settled_event_id, last_settled_at, updated_at
                ) VALUES (?, ?, 0, 10, -10, 'loss_limit_hit', '旧订阅止损状态', NULL, '', NULL, ?, ?)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    threshold_status = excluded.threshold_status,
                    stopped_reason = excluded.stopped_reason,
                    updated_at = excluded.updated_at
                """,
                (self.subscription["id"], self.user_id, "2026-04-18T09:33:00Z", "2026-04-18T09:33:00Z"),
            )

        next_signal = self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418002",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        second = dispatch_signal(self.repo, next_signal["id"])

        self.assertEqual(second["created_count"], 1)
        self.assertEqual(second["jobs"][0]["auto_trigger_route_id"], route_id)
        second_event = self.repo.get_progression_event(second["jobs"][0]["progression_event_id"])
        self.assertEqual(second_event["auto_trigger_route_id"], route_id)
        self.assertEqual(self.repo.get_subscription_financial_state(self.subscription["id"])["threshold_status"], "loss_limit_hit")

    def test_route_runtime_play_filter_uses_matched_metric_strategy(self):
        current_subscription = self.repo.get_subscription(self.subscription["id"])
        strategy = dict(current_subscription["strategy_v2"])
        strategy["play_filter"] = {
            "mode": "selected",
            "selected_keys": ["combo:大单", "combo:大双", "combo:小单", "combo:小双"],
        }
        self.repo.update_subscription_record(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            source_id=self.subscription["source_id"],
            strategy=strategy,
        )
        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418002",
            bet_type="odd_even",
            bet_value="单",
            normalized_payload={"message_text": "单10"},
            published_at="2026-04-18T09:35:00Z",
        )
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "命中玩法写入路由运行态",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "odd_even", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True, "play_filter_action": "matched_metric"},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "risk_mode": "inherit",
                    },
                ],
            },
        )["item"]

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(
                big_small_rate=50,
                odd_even_rate=38,
                combo_rate=50,
            ),
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["auto_trigger_route_id"], rule["routes"][0]["id"])
        signal = self.repo.get_signal(jobs[0]["signal_id"])
        self.assertEqual(signal["bet_type"], "odd_even")
        with self.repo._connect() as conn:
            row = conn.execute(
                """
                SELECT play_filter_json
                FROM auto_trigger_route_subscription_runtime_runs
                WHERE route_id = ? AND subscription_id = ? AND status = 'active'
                ORDER BY id DESC
                LIMIT 1
                """,
                (rule["routes"][0]["id"], self.subscription["id"]),
            ).fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(
            json.loads(row["play_filter_json"]),
            {"mode": "selected", "selected_keys": ["odd_even:单", "odd_even:双"]},
        )

    def test_route_profit_target_stops_only_that_route(self):
        second_target = self.repo.create_delivery_target_record(
            user_id=self.user_id,
            executor_type="telegram_group",
            target_key="-100654322",
            target_name="正式群 B",
            status="active",
        )
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由独立止盈",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 100, "loss_limit": 0},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "A 路由",
                        "route_risk_mode": "override",
                        "route_risk_control": {"enabled": True, "profit_target": 9, "loss_limit": 0},
                        "subscription_risk_mode": "disabled",
                    },
                    {
                        "delivery_target_id": second_target["id"],
                        "name": "B 路由",
                        "route_risk_mode": "inherit_rule",
                        "subscription_risk_mode": "disabled",
                    },
                ],
            },
        )["item"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 2)
        route_a_id = rule["routes"][0]["id"]
        route_b_id = rule["routes"][1]["id"]
        job_a = next(job for job in jobs if job["auto_trigger_route_id"] == route_a_id)
        event_a = self.repo.get_progression_event(job_a["progression_event_id"])

        settled = self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event_a["id"],
        )

        self.assertTrue(settled["auto_trigger_daily_risk"]["stopped"])
        self.assertEqual(settled["auto_trigger_daily_risk"]["scope"], "route")
        stat_a = self.repo.get_auto_trigger_route_daily_stat(
            route_id=route_a_id,
            user_id=self.user_id,
            stat_date=event_a["auto_trigger_stat_date"],
        )
        stat_b = self.repo.get_auto_trigger_route_daily_stat(
            route_id=route_b_id,
            user_id=self.user_id,
            stat_date=event_a["auto_trigger_stat_date"],
        )
        self.assertEqual(stat_a["status"], "stopped")
        self.assertEqual(stat_a["stopped_reason"], "profit_target_hit")
        self.assertEqual(stat_b["status"], "active")
        subscription = self.repo.get_subscription(self.subscription["id"])
        self.assertEqual(subscription["financial"]["threshold_status"], "")
        job_b = next(job for job in jobs if job["auto_trigger_route_id"] == route_b_id)
        event_b = self.repo.get_progression_event(job_b["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="miss",
            progression_event_id=event_b["id"],
        )
        self.repo.report_job_result(
            job_id=str(job_b["id"]),
            executor_id="test-executor",
            attempt_no=1,
            delivery_status="sent",
            remote_message_id="remote-b-1",
            executed_at="2026-04-18T09:40:00Z",
            raw_result={},
            error_message=None,
        )

        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )

        self.assertEqual(second["summary"]["triggered_count"], 1)
        all_jobs = self.repo.list_execution_jobs(user_id=self.user_id, limit=10)
        route_b_jobs = [job for job in all_jobs if job["auto_trigger_route_id"] == route_b_id]
        route_a_jobs = [job for job in all_jobs if job["auto_trigger_route_id"] == route_a_id]
        self.assertEqual(len(route_b_jobs), 2)
        self.assertEqual(len(route_a_jobs), 1)

    def test_route_subscription_risk_stops_only_that_route_subscription(self):
        current_subscription = self.repo.get_subscription(self.subscription["id"])
        strategy = dict(current_subscription["strategy_v2"])
        strategy["risk_control"] = {"enabled": True, "profit_target": 0, "loss_limit": 10}
        self.repo.update_subscription_record(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            source_id=self.subscription["source_id"],
            strategy=strategy,
        )
        second_target = self.repo.create_delivery_target_record(
            user_id=self.user_id,
            executor_type="telegram_group",
            target_key="-100654323",
            target_name="正式群 C",
            status="active",
        )
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由方案风控",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 20, "loss_limit": 20},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "A 路由",
                        "route_risk_mode": "inherit_rule",
                        "subscription_risk_mode": "inherit_subscription",
                    },
                    {
                        "delivery_target_id": second_target["id"],
                        "name": "B 路由",
                        "route_risk_mode": "disabled",
                        "subscription_risk_mode": "disabled",
                    },
                ],
            },
        )["item"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 2)
        route_a_id = rule["routes"][0]["id"]
        route_b_id = rule["routes"][1]["id"]
        event_a = self.repo.get_progression_event(
            next(job for job in jobs if job["auto_trigger_route_id"] == route_a_id)["progression_event_id"]
        )

        settled = self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="miss",
            progression_event_id=event_a["id"],
        )

        self.assertTrue(settled["auto_trigger_daily_risk"]["stopped"])
        self.assertEqual(settled["auto_trigger_daily_risk"]["reason"], "loss_limit_hit")
        self.assertEqual(settled["auto_trigger_daily_risk"]["subscription_risk_mode"], "inherit_subscription")
        route_financial = self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=route_a_id,
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
        )
        self.assertEqual(route_financial["threshold_status"], "loss_limit_hit")
        self.assertEqual(route_financial["net_profit"], -10.0)
        subscription = self.repo.get_subscription(self.subscription["id"])
        self.assertEqual(subscription["financial"]["threshold_status"], "")
        rule_stat = self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule["id"],
            user_id=self.user_id,
            stat_date=event_a["auto_trigger_stat_date"],
        )
        self.assertEqual(rule_stat["status"], "active")
        route_stat = self.repo.get_auto_trigger_route_daily_stat(
            route_id=route_a_id,
            user_id=self.user_id,
            stat_date=event_a["auto_trigger_stat_date"],
        )
        self.assertEqual(route_stat["status"], "active")
        job_b = next(job for job in jobs if job["auto_trigger_route_id"] == route_b_id)
        event_b = self.repo.get_progression_event(job_b["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="refund",
            progression_event_id=event_b["id"],
        )
        self.repo.report_job_result(
            job_id=str(job_b["id"]),
            executor_id="test-executor",
            attempt_no=1,
            delivery_status="sent",
            remote_message_id="remote-b-1",
            executed_at="2026-04-18T09:40:00Z",
            raw_result={},
            error_message=None,
        )

        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )

        self.assertEqual(second["summary"]["triggered_count"], 1)
        all_jobs = self.repo.list_execution_jobs(user_id=self.user_id, limit=10)
        route_b_jobs = [job for job in all_jobs if job["auto_trigger_route_id"] == route_b_id]
        route_a_jobs = [job for job in all_jobs if job["auto_trigger_route_id"] == route_a_id]
        self.assertEqual(len(route_b_jobs), 2)
        self.assertEqual(len(route_a_jobs), 1)

    def test_route_subscription_risk_hit_can_start_next_cycle_after_job_closed(self):
        current_subscription = self.repo.get_subscription(self.subscription["id"])
        strategy = dict(current_subscription["strategy_v2"])
        strategy["risk_control"] = {"enabled": True, "profit_target": 0, "loss_limit": 10}
        self.repo.update_subscription_record(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            source_id=self.subscription["source_id"],
            strategy=strategy,
        )
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "路由单轮止损后重开",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 20, "loss_limit": 20},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "A 路由",
                        "route_risk_mode": "inherit_rule",
                        "subscription_risk_mode": "inherit_subscription",
                    },
                ],
            },
        )["item"]
        route_id = rule["routes"][0]["id"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        first_job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        first_event = self.repo.get_progression_event(first_job["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="miss",
            progression_event_id=first_event["id"],
        )
        self.repo.report_job_result(
            job_id=str(first_job["id"]),
            executor_id="test-executor",
            attempt_no=1,
            delivery_status="sent",
            remote_message_id="remote-route-risk-1",
            executed_at="2026-04-18T09:32:00Z",
            raw_result={},
            error_message=None,
        )
        stopped_financial = self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=route_id,
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
        )
        self.assertEqual(stopped_financial["threshold_status"], "loss_limit_hit")

        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )

        self.assertEqual(second["summary"]["triggered_count"], 1)
        route_jobs = [
            job
            for job in self.repo.list_execution_jobs(user_id=self.user_id, limit=10)
            if job["auto_trigger_route_id"] == route_id
        ]
        self.assertEqual(len(route_jobs), 2)
        restarted_financial = self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=route_id,
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
        )
        self.assertEqual(restarted_financial["threshold_status"], "")
        self.assertEqual(restarted_financial["net_profit"], 0.0)


    def test_route_runtime_run_blocks_early_restart_until_threshold_hit(self):
        # 跨天延续保护：路由级轮次仍在 active 且未达止盈/止损时，
        # 新一次自动触发不应提前 reset 旧轮、开新一轮（修复"净盈亏为正却被 auto_trigger_restart 打断"）。
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "未达阈值禁止提前重开",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 20, "loss_limit": 20},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "risk_mode": "inherit",
                    },
                ],
            },
        )["item"]
        route_id = rule["routes"][0]["id"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        first_job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        first_event = self.repo.get_progression_event(first_job["progression_event_id"])
        # 命中结算：净盈亏为正，远未到止盈 20，旧轮必须保持 active。
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=first_event["id"],
        )
        self.repo.report_job_result(
            job_id=str(first_job["id"]),
            executor_id="test-executor",
            attempt_no=1,
            delivery_status="sent",
            remote_message_id="remote-route-keep",
            executed_at="2026-04-18T09:32:00Z",
            raw_result={},
            error_message=None,
        )
        route_financial = self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=route_id,
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
        )
        self.assertEqual(route_financial["threshold_status"], "")
        self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418003",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-04-18T09:35:00Z",
        )
        # 第二次触发条件仍满足，旧轮未达阈值 -> 不开新轮（reset 被跨天延续保护挡住），
        # 但允许复用旧轮继续派单（triggered=1、不新增 runtime_run）。
        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418002"),
        )
        self.assertEqual(second["summary"]["triggered_count"], 1)
        # 路由级 runtime_run 仍只有一条，且保持 active（未被 auto_trigger_restart 提前关闭）。
        runs = self.repo.list_auto_trigger_route_subscription_runtime_runs(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            limit=5,
        )
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0]["status"], "active")
        self.assertEqual(runs[0]["end_reason"], "")
        # 财务未被清零，旧轮的净盈亏延续保留。
        route_financial_after = self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=route_id,
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
        )
        self.assertEqual(route_financial_after["threshold_status"], "")
        self.assertGreater(route_financial_after["net_profit"], 0)

    def test_active_route_cycle_keeps_started_stat_date_after_midnight(self):
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "跨日轮次归属日",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {
                    "enabled": True,
                    "profit_target": 20,
                    "loss_limit": 20,
                    "timezone": "Asia/Shanghai",
                },
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "route_risk_mode": "inherit_rule",
                        "subscription_risk_mode": "inherit_subscription",
                    },
                ],
            },
        )["item"]
        route_id = rule["routes"][0]["id"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        first_job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        first_event = self.repo.get_progression_event(first_job["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="refund",
            progression_event_id=first_event["id"],
        )
        self.repo.report_job_result(
            job_id=str(first_job["id"]),
            executor_id="test-executor",
            attempt_no=1,
            delivery_status="sent",
            remote_message_id="remote-cross-day-1",
            executed_at="2026-06-27T15:35:00Z",
            raw_result={},
            error_message=None,
        )
        # 用“上海时间昨天”的深夜时刻模拟跨日轮次；写死日期会被运行数据保留清理任务删掉。
        cross_day_started_at = (
            datetime.now(timezone(timedelta(hours=8))) - timedelta(days=1)
        ).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        cross_day_stat_date = (
            datetime.now(timezone(timedelta(hours=8))) - timedelta(days=1)
        ).strftime("%Y-%m-%d")
        with self.repo._connect() as conn:
            conn.execute(
                """
                UPDATE auto_trigger_route_subscription_runtime_runs
                SET started_at = ?, created_at = ?, updated_at = ?
                WHERE route_id = ? AND subscription_id = ? AND user_id = ? AND status = 'active'
                """,
                (
                    cross_day_started_at,
                    cross_day_started_at,
                    cross_day_started_at,
                    route_id,
                    self.subscription["id"],
                    self.user_id,
                ),
            )

        second_signal = self.repo.create_signal_record(
            source_id=self.source["id"],
            lottery_type="pc28",
            issue_no="20260418002",
            bet_type="big_small",
            bet_value="小",
            normalized_payload={"message_text": "小10"},
            published_at="2026-06-28T00:05:00Z",
        )
        second = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418001"),
        )

        self.assertEqual(second["summary"]["triggered_count"], 1)
        second_event = self.repo.get_progression_event_by_signal(
            subscription_id=self.subscription["id"],
            signal_id=second_signal["id"],
            auto_trigger_route_id=route_id,
        )
        self.assertIsNotNone(second_event)
        self.assertEqual(second_event["auto_trigger_stat_date"], cross_day_stat_date)
        rule_run = self.repo.get_auto_trigger_rule_run(second_event["auto_trigger_rule_run_id"])
        self.assertEqual(rule_run["stat_date"], cross_day_stat_date)

        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="miss",
            progression_event_id=second_event["id"],
        )
        stat = self.repo.get_auto_trigger_rule_daily_stat(
            rule_id=rule["id"],
            user_id=self.user_id,
            stat_date=cross_day_stat_date,
        )
        self.assertEqual(stat["settled_event_count"], 1)
        self.assertEqual(stat["loss_amount"], 10.0)

    def test_stopped_started_route_day_closes_stale_active_run_and_uses_today(self):
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "旧路由轮次残留",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {
                    "enabled": True,
                    "profit_target": 20,
                    "loss_limit": 20,
                    "timezone": "Asia/Shanghai",
                },
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "route_risk_mode": "inherit_rule",
                        "subscription_risk_mode": "inherit_subscription",
                    },
                ],
            },
        )["item"]
        route_id = rule["routes"][0]["id"]
        today = datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")

        with self.repo._connect() as conn:
            conn.execute(
                """
                INSERT INTO auto_trigger_route_subscription_runtime_runs(
                    route_id, rule_id, subscription_id, user_id, status, play_filter_json,
                    started_signal_id, started_issue_no, started_at, start_reason,
                    ended_at, end_reason, last_issue_no, last_result_type,
                    realized_profit, realized_loss, net_profit,
                    settled_event_count, hit_count, miss_count, refund_count,
                    baseline_reset_at, baseline_reset_note, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'active', '{}', ?, ?, ?, 'auto_started', NULL, '', ?, 'hit', ?, 0, ?, 1, 1, 0, 0, NULL, '', ?, ?)
                """,
                (
                    route_id,
                    rule["id"],
                    self.subscription["id"],
                    self.user_id,
                    self.signal["id"],
                    "20260629001",
                    "2026-06-29T03:50:03Z",
                    "20260629001",
                    21.99,
                    21.99,
                    "2026-06-29T03:50:03Z",
                    "2026-06-29T03:50:03Z",
                ),
            )
            conn.execute(
                """
                INSERT INTO auto_trigger_route_daily_stats(
                    route_id, rule_id, user_id, stat_date,
                    profit_amount, loss_amount, net_profit,
                    settled_event_count, hit_count, miss_count, refund_count,
                    status, stopped_reason, stopped_at, created_at, updated_at
                ) VALUES (?, ?, ?, '2026-06-29', 21.99, 0, 21.99, 1, 1, 0, 0, 'stopped', 'profit_target_hit', ?, ?, ?)
                """,
                (
                    route_id,
                    rule["id"],
                    self.user_id,
                    "2026-06-29T04:10:00Z",
                    "2026-06-29T04:10:00Z",
                    "2026-06-29T04:10:00Z",
                ),
            )

        result = run_auto_trigger_cycle(
            self.repo,
            user_id=self.user_id,
            fetcher=lambda url: self._performance_payload(issue_no="20260418000"),
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id, limit=5)
        self.assertEqual(len(jobs), 1)
        event = self.repo.get_progression_event(jobs[0]["progression_event_id"])
        self.assertEqual(event["auto_trigger_route_id"], route_id)
        self.assertEqual(event["auto_trigger_stat_date"], today)

        runs = self.repo.list_auto_trigger_route_subscription_runtime_runs(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            limit=5,
        )
        closed_stale_run = next(run for run in runs if run["started_at"] == "2026-06-29T03:50:03Z")
        self.assertEqual(closed_stale_run["status"], "closed")
        self.assertEqual(closed_stale_run["end_reason"], "profit_target_hit")

    def test_route_runtime_history_lists_route_scoped_runs(self):
        # 方案挂了路由时，轮次历史应读取路由级 runtime_run，并带上 route_name / scope=route。
        first_target = self.repo.list_delivery_targets(self.user_id)[0]
        rule = create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "轮次历史读取路由级",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "big_small", "operator": "lt", "threshold": 40, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True},
                "daily_risk_control": {"enabled": True, "profit_target": 9, "loss_limit": 0},
                "routes": [
                    {
                        "delivery_target_id": first_target["id"],
                        "name": "测试群路由",
                        "risk_mode": "inherit",
                    },
                ],
            },
        )["item"]
        route_id = rule["routes"][0]["id"]

        first = run_auto_trigger_cycle(self.repo, user_id=self.user_id, fetcher=lambda url: self._performance_payload())
        self.assertEqual(first["summary"]["triggered_count"], 1)
        job = self.repo.list_execution_jobs(user_id=self.user_id)[0]
        event = self.repo.get_progression_event(job["progression_event_id"])
        self.repo.settle_progression_event(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            result_type="hit",
            progression_event_id=event["id"],
        )

        runs = self.repo.list_auto_trigger_route_subscription_runtime_runs(
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            limit=5,
        )
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0]["scope"], "route")
        self.assertEqual(runs[0]["route_id"], route_id)
        self.assertEqual(runs[0]["route_name"], "测试群路由")
        self.assertEqual(runs[0]["status"], "closed")
        self.assertEqual(runs[0]["end_reason"], "profit_target_hit")

    def test_delete_rule_requires_archived_and_clears_runtime_tables(self):
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        with self.assertRaises(ValueError) as ctx:
            delete_auto_trigger_rule(self.repo, rule_id=rule["id"], user_id=self.user_id)
        self.assertIn("请先归档", str(ctx.exception))

        update_auto_trigger_rule_status(self.repo, rule_id=rule["id"], user_id=self.user_id, status="archived")
        result = delete_auto_trigger_rule(self.repo, rule_id=rule["id"], user_id=self.user_id)
        self.assertTrue(result["deleted"])
        self.assertEqual(self.repo.list_auto_trigger_rules(user_id=self.user_id), [])

    def test_delete_rule_blocks_when_pending_settlement_exists(self):
        rule = create_legacy_rule(self.repo, user_id=self.user_id, payload=self._schedule_payload())["item"]
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
            bet_type="big_small", bet_value="大", normalized_payload={"message_text": "大1"},
            published_at="2026-09-02T10:04:30Z",
        )
        with patch("pc28touzhu.services.auto_trigger_service._http_json_fetch") as fetch:
            result = run_auto_trigger_cycle(
                self.repo, user_id=self.user_id, rule_id=rule["id"],
                now=datetime(2026, 9, 2, 10, 5, tzinfo=timezone.utc),
            )
        fetch.assert_not_called()
        self.assertEqual(result["rules"][0]["summary"]["triggered_count"], 1)
        update_auto_trigger_rule_status(self.repo, rule_id=rule["id"], user_id=self.user_id, status="archived")
        with self.assertRaises(ValueError) as ctx:
            delete_auto_trigger_rule(self.repo, rule_id=rule["id"], user_id=self.user_id)
        self.assertIn("待结算", str(ctx.exception))

    def _multi_metric_signals_for_issue(self, issue_no, published_at):
        # 信号源逐期发布大小/单双/组合三条，组合最后入库（id 最大，即“最新一条”）。
        for bet_type, bet_value, text in (
            ("big_small", "小", "小1"),
            ("odd_even", "双", "双1"),
            ("combo", "小双", "小双1"),
        ):
            self.repo.create_signal_record(
                source_id=self.source["id"], lottery_type="pc28", issue_no=issue_no,
                bet_type=bet_type, bet_value=bet_value,
                normalized_payload={"message_text": text}, published_at=published_at,
            )

    def test_keep_action_with_fixed_route_picks_route_metric_signal(self):
        # “保持原玩法” + 路由固定单双：最新信号是组合时，应按路由玩法改取同期单双信号，
        # 而不是把组合信号喂给单双路由后永远跳过（历史线上问题）。
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"], user_id=self.user_id, status="standby",
        )
        target = self.repo.list_delivery_targets(self.user_id)[0]
        self._multi_metric_signals_for_issue("20260418002", "2026-04-18T09:35:00Z")
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "保持玩法但路由固定单双",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "odd_even", "operator": "gte", "threshold": 5, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True, "play_filter_action": "keep"},
                "routes": [
                    {"delivery_target_id": target["id"], "name": "单双路由",
                     "play_filter_mode": "fixed_metric", "play_filter": {"fixed_metric": "odd_even"}},
                ],
            },
        )
        performance = self._performance_payload(
            issue_no="20260418001", odd_even_miss_streak=5, odd_even_rate=50.0,
        )

        result = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id,
            fetcher=lambda url: performance,
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        event = result["rules"][0]["events"][0]
        dispatch_result = event["snapshot"]["dispatch_result"]
        self.assertEqual(dispatch_result["created_count"], 1)
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        signal = self.repo.get_signal(jobs[0]["signal_id"])
        self.assertEqual(signal["bet_type"], "odd_even")
        self.assertEqual(signal["bet_value"], "双")
        self.assertEqual(signal["issue_no"], "20260418002")

    def test_route_fixed_metric_substitutes_signal_within_same_issue(self):
        # 多个路由要求不同玩法时选型不收窄（取最新=组合），派单侧按路由固定玩法
        # 在同期号内换选：单双路由换到 odd_even:双 成功出单，大小路由换不到则跳过。
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"], user_id=self.user_id, status="standby",
        )
        target = self.repo.list_delivery_targets(self.user_id)[0]
        other_target = self.repo.create_delivery_target_record(
            user_id=self.user_id,
            executor_type="telegram_group",
            target_key="-100123457",
            target_name="测试群2",
            status="active",
        )
        # 只发单双与组合两条：大小路由在同期无信号可换，覆盖换选失败分支。
        for bet_type, bet_value, text in (
            ("odd_even", "双", "双1"),
            ("combo", "小双", "小双1"),
        ):
            self.repo.create_signal_record(
                source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
                bet_type=bet_type, bet_value=bet_value,
                normalized_payload={"message_text": text}, published_at="2026-04-18T09:35:00Z",
            )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "双路由各自换选",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "odd_even", "operator": "gte", "threshold": 5, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True, "play_filter_action": "keep"},
                "routes": [
                    {"delivery_target_id": target["id"], "name": "单双路由",
                     "play_filter_mode": "fixed_metric", "play_filter": {"fixed_metric": "odd_even"}},
                    {"delivery_target_id": other_target["id"], "name": "大小路由",
                     "play_filter_mode": "fixed_metric", "play_filter": {"fixed_metric": "big_small"}},
                ],
            },
        )
        performance = self._performance_payload(
            issue_no="20260418001", odd_even_miss_streak=5, odd_even_rate=50.0,
        )

        result = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id,
            fetcher=lambda url: performance,
        )

        self.assertEqual(result["summary"]["triggered_count"], 1)
        event = result["rules"][0]["events"][0]
        dispatch_result = event["snapshot"]["dispatch_result"]
        self.assertEqual(dispatch_result["created_count"], 1)
        self.assertEqual(dispatch_result["skipped_count"], 1)
        skipped = dispatch_result["skipped_routes"]
        self.assertEqual(len(skipped), 1)
        self.assertEqual(skipped[0]["reason"], "play_filter_mismatch")
        self.assertEqual(skipped[0]["signal_bet_type"], "combo")
        jobs = self.repo.list_execution_jobs(user_id=self.user_id)
        self.assertEqual(len(jobs), 1)
        signal = self.repo.get_signal(jobs[0]["signal_id"])
        self.assertEqual(signal["bet_type"], "odd_even")
        self.assertEqual(
            jobs[0]["stake_plan"].get("meta", {}).get("signal_substitution", {}).get("signal_id"),
            signal["id"],
        )

    def test_no_matching_signal_skips_before_triggering(self):
        # 同期没有路由玩法的信号（只有组合）：触发评估阶段就应记 skipped（signal_not_found），
        # 不建轮、不烧冷却，等下个周期拿到可投信号再触发。
        self.repo.update_subscription_status(
            subscription_id=self.subscription["id"], user_id=self.user_id, status="standby",
        )
        target = self.repo.list_delivery_targets(self.user_id)[0]
        self.repo.create_signal_record(
            source_id=self.source["id"], lottery_type="pc28", issue_no="20260418002",
            bet_type="combo", bet_value="小双",
            normalized_payload={"message_text": "小双1"}, published_at="2026-04-18T09:35:00Z",
        )
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "无单双信号可换",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "odd_even", "operator": "gte", "threshold": 5, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": True, "play_filter_action": "keep"},
                "routes": [
                    {"delivery_target_id": target["id"], "name": "单双路由",
                     "play_filter_mode": "fixed_metric", "play_filter": {"fixed_metric": "odd_even"}},
                ],
            },
        )
        performance = self._performance_payload(
            issue_no="20260418001", odd_even_miss_streak=5, odd_even_rate=50.0,
        )

        result = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id,
            fetcher=lambda url: performance,
        )

        self.assertEqual(result["summary"]["triggered_count"], 0)
        event = result["rules"][0]["events"][0]
        self.assertEqual(event["status"], "skipped")
        self.assertEqual(event["reason"], "signal_not_found")
        self.assertEqual(event["snapshot"]["dispatch_gate"]["bet_types"], ["odd_even"])
        self.assertEqual(self.repo.list_execution_jobs(user_id=self.user_id), [])

    def test_subscription_strategy_filter_narrows_signal_choice(self):
        # 无路由的兼容模式：订阅玩法筛选唯一（单双）时按单双取信号，
        # 不再被最新的组合信号顶掉。
        from pc28touzhu.services.platform_service import update_subscription

        update_subscription(
            self.repo,
            subscription_id=self.subscription["id"],
            user_id=self.user_id,
            payload={
                "source_id": self.source["id"],
                "strategy_v2": {
                    "play_filter": {"mode": "selected", "selected_keys": ["odd_even:单", "odd_even:双"]},
                    "staking_policy": {"mode": "fixed", "fixed_amount": 10},
                    "dispatch": {"expire_after_seconds": 120, "delivery_target_ids": []},
                },
            },
        )
        self._multi_metric_signals_for_issue("20260418002", "2026-04-18T09:35:00Z")
        create_legacy_rule(
            self.repo,
            user_id=self.user_id,
            payload={
                "name": "订阅筛选单双",
                "scope_mode": "selected_subscriptions",
                "subscription_ids": [self.subscription["id"]],
                "cooldown_issues": 0,
                "conditions": [
                    {"metric": "odd_even", "operator": "gte", "threshold": 5, "min_sample_count": 100}
                ],
                "action": {"dispatch_latest_signal": False, "play_filter_action": "keep"},
            },
        )
        performance = self._performance_payload(
            issue_no="20260418001", odd_even_miss_streak=5, odd_even_rate=50.0,
        )

        result = run_auto_trigger_cycle(
            self.repo, user_id=self.user_id,
            fetcher=lambda url: performance,
        )

        # 关闭派单也校验选型：无路由模式按订阅玩法（单双）开局，而不是组合。
        self.assertEqual(result["summary"]["triggered_count"], 1)
        event = result["rules"][0]["events"][0]
        self.assertEqual(event["status"], "triggered")
        self.assertEqual(self.repo.list_execution_jobs(user_id=self.user_id), [])


if __name__ == "__main__":
    unittest.main()
