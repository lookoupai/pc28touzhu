"""Independent, bounded simulation ledger. Never opens the production ledger."""
from __future__ import annotations
from pc28touzhu.domain.rule_lab_risk import allows_funded_exit

import json
import os
import hashlib
import re
import shutil
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pc28touzhu.domain.rule_lab import ALLOWED_SETTLEMENT_RULE_IDS, apply_outcome, empty_stats
from pc28touzhu.domain.rule_lab_risk import (
    normalize_risk_policy, empty_risk_runtime, empty_risk_day, admit_risk, settle_risk, close_risk_round,
)
from pc28touzhu.domain.rule_lab_comparison import risk_variants
from pc28touzhu.domain.execution_calendar import contract_version, resolve_execution_dates

SHANGHAI = timezone(timedelta(hours=8))
MAX_RUNNING_EXPERIMENTS = 100
LEGACY_REPLAY_NOTICE = '此成绩由旧版按轮回放生成：时间预算耗尽时可能漏过入场机会，需复核后再用于方案比较。原成绩已保留。'
LEGACY_ODDS_NOTICE = '本批次OK游戏网盘使用旧赔率1.98 / 3.60 / 4.20；当前已更正为1.998 / 3.71 / 4.32。历史成绩未重算，不能当作当前赔率的结果。'


class RuleLabError(Exception):
    def __init__(self, code: str, message: str, status: int = 400):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def _store_busy(error):
    if isinstance(error, RuleLabError):
        return error.code == 'store_busy'
    message = str(error).lower()
    return 'locked' in message or 'busy' in message


def _dump(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def _load(value):
    return json.loads(value)


def _time(value):
    parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('时间必须包含时区')
    return parsed.astimezone(timezone.utc)


def _day(value):
    return _time(value).astimezone(SHANGHAI).date().isoformat()


def _issue(value):
    text = str(value)
    if not text.isascii() or not text.isdigit() or not 0 < int(text) < 2**63:
        raise ValueError('无效期号')
    return int(text)


class RuleLabStore:
    def __init__(self, db_path=None, *, budget_bytes=1073741824, detail_retention_days=0):
        root = Path(__file__).resolve().parents[3]
        self.db_path = Path(db_path) if db_path is not None else Path(os.environ.get('RULE_LAB_DATA_DIR', str(root/'data'/'rule_lab')))/'rule_lab.db'
        self.budget_bytes = max(1024, int(budget_bytes))
        self._default_budget_bytes = self.budget_bytes
        # Accept the legacy constructor keyword without re-enabling historical
        # detail retention. Terminal rows are no longer part of saved results.
        self.detail_retention_days = 0
        self._worker_local = threading.local()

    @contextmanager
    def worker_session(self):
        """Reuse one connection for a bounded tick, never its transaction.

        Every _connect operation still has its own visibility/commit boundary.
        Thread-local ownership keeps concurrent API users independent, and nested
        operations use a separate connection rather than borrowing an active one.
        """
        if getattr(self._worker_local, 'session', None) is not None:
            yield
            return
        session = {'connection': None, 'busy': False, 'continuation_warm_inputs': {}}
        self._worker_local.session = session
        try:
            yield
        finally:
            self._worker_local.session = None
            if session['connection'] is not None:
                session['connection'].close()

    def _open_connection(self):
        connection = sqlite3.connect(str(self.db_path), timeout=.25)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute('PRAGMA foreign_keys=ON')
            connection.execute('PRAGMA busy_timeout=250')
            connection.execute('PRAGMA cache_size=-2048')
            connection.execute('PRAGMA wal_autocheckpoint=64')
            connection.execute('PRAGMA journal_size_limit=1048576')
            return connection
        except Exception:
            connection.close()
            raise

    @contextmanager
    def _connect(self, *, write=False, reserve=False, control=False):
        conn = None
        session = getattr(self._worker_local, 'session', None)
        pooled = session is not None and not session['busy']
        try:
            if pooled:
                if session['connection'] is None:
                    session['connection'] = self._open_connection()
                conn = session['connection']
                session['busy'] = True
            else:
                conn = self._open_connection()
            conn.execute('PRAGMA query_only=' + ('OFF' if write else 'ON'))
            if write:
                # Acquire the writer lock before reading policy, so a concurrent
                # administrator cannot lower the budget between read and commit.
                conn.execute('BEGIN IMMEDIATE')
                budget = self.refresh_budget(conn)
                current = conn.execute('PRAGMA page_count').fetchone()[0]
                size = conn.execute('PRAGMA page_size').fetchone()[0]
                max_pages = max(current, int(budget*(.9 if reserve else .8))//size, 1)
                if control:
                    if shutil.disk_usage(self.db_path.parent).free < 2*1024*1024:
                        raise RuleLabError('storage_limit','磁盘空间不足以保存管理设置，请先释放空间',503)
                    max_pages = max(max_pages, current + max(1,(512*1024)//size))
                conn.execute('PRAGMA max_page_count=%s' % max_pages)
            else:
                self.refresh_budget(conn)
            yield conn
            if write:
                conn.commit()
        except sqlite3.Error as exc:
            if conn is not None:
                conn.rollback()
            message = str(exc).lower()
            if _store_busy(exc):
                raise RuleLabError('store_busy', '模拟账本正忙，请稍后重试', 503) from exc
            if 'full' in message:
                raise RuleLabError('storage_limit', '模拟存储空间不足，已保留现有成绩', 503) from exc
            if 'disk i/o' in message:
                raise RuleLabError('store_io_error', '模拟账本读写失败，请检查数据库及临时目录的权限和磁盘状态', 503) from exc
            raise RuleLabError('store_unavailable', '模拟账本暂不可用，请检查服务状态', 503) from exc
        except Exception:
            if conn is not None:
                conn.rollback()
            raise
        finally:
            if conn is not None:
                if pooled:
                    # Snapshot reads may explicitly BEGIN. End them here so the
                    # next operation sees an external pause/edit and WAL can drain.
                    if conn.in_transaction:
                        conn.rollback()
                    session['busy'] = False
                else:
                    conn.close()

    def initialize(self):
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        # The API and worker can both reach a fresh ledger before WAL is enabled.
        deadline = time.monotonic() + 3
        while True:
            try:
                return self._initialize_schema()
            except (sqlite3.OperationalError, RuleLabError) as exc:
                if not _store_busy(exc):
                    raise
                if time.monotonic() >= deadline:
                    raise RuleLabError('store_busy', '模拟账本正忙，请稍后重试', 503) from exc
            time.sleep(.05)

    def _initialize_schema(self):
        # journal mode cannot be changed inside the schema transaction.
        with closing(sqlite3.connect(str(self.db_path), timeout=.25)) as connection:
            if not connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone():
                connection.execute('PRAGMA auto_vacuum=INCREMENTAL')
            connection.execute('PRAGMA journal_mode=WAL')
        with self._connect(write=True) as c:
            version = c.execute('PRAGMA user_version').fetchone()[0]
            if version not in (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10):
                raise RuleLabError('store_unavailable', '模拟账本版本不兼容', 503)
            statements = [
                '''CREATE TABLE IF NOT EXISTS lab_batches (
                id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, name TEXT NOT NULL,
                mode TEXT NOT NULL, predictor_id INTEGER NOT NULL, predictor_name TEXT NOT NULL,
                metric TEXT NOT NULL, template_pack TEXT NOT NULL, stake_cents INTEGER NOT NULL,
                start_date TEXT, end_date TEXT, status TEXT NOT NULL DEFAULT 'paused',
                phase TEXT NOT NULL DEFAULT 'idle', error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL, started_at TEXT, updated_at TEXT NOT NULL,
                cursor_json TEXT NOT NULL DEFAULT '{}', revision INTEGER NOT NULL DEFAULT 0,
                processed_issues INTEGER NOT NULL DEFAULT 0, total_issues INTEGER,
                skip_counts_json TEXT NOT NULL DEFAULT '{}')''',
                'CREATE INDEX IF NOT EXISTS lab_batches_owner ON lab_batches(user_id,id)',
                '''CREATE TABLE IF NOT EXISTS lab_experiments (
                id INTEGER PRIMARY KEY, batch_id INTEGER NOT NULL REFERENCES lab_batches(id),
                condition_key TEXT NOT NULL, name TEXT NOT NULL, condition_json TEXT NOT NULL,
                settlement_rule_id TEXT NOT NULL, settlement_snapshot_json TEXT NOT NULL,
                stats_json TEXT NOT NULL, last_settled_issue INTEGER NOT NULL DEFAULT 0,
                last_decided_issue INTEGER NOT NULL DEFAULT 0,
                UNIQUE(batch_id,condition_key,settlement_rule_id))''',
                '''CREATE TABLE IF NOT EXISTS lab_draws (
                issue_no TEXT PRIMARY KEY, issue_key INTEGER NOT NULL UNIQUE, source_id INTEGER,
                open_at TEXT NOT NULL, source_created_at TEXT NOT NULL, observed_at TEXT NOT NULL,
                triplet_json TEXT NOT NULL, input_hash TEXT NOT NULL, conflict INTEGER NOT NULL DEFAULT 0)''',
                '''CREATE TABLE IF NOT EXISTS lab_predictions (
                predictor_id INTEGER NOT NULL, issue_no TEXT NOT NULL, issue_key INTEGER NOT NULL,
                source_id INTEGER, created_at TEXT NOT NULL, settled_at TEXT, observed_at TEXT NOT NULL,
                status TEXT NOT NULL, big_small TEXT, odd_even TEXT, combo TEXT, input_hash TEXT NOT NULL,
                conflict INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(predictor_id,issue_no))''',
                'CREATE INDEX IF NOT EXISTS lab_predictions_issue ON lab_predictions(issue_key,predictor_id)',
                '''CREATE TABLE IF NOT EXISTS lab_decisions (
                id INTEGER PRIMARY KEY, experiment_id INTEGER NOT NULL REFERENCES lab_experiments(id),
                issue_no TEXT NOT NULL, issue_key INTEGER NOT NULL, bet_value TEXT NOT NULL,
                stake_cents INTEGER NOT NULL, decided_at TEXT NOT NULL, decision_mode TEXT NOT NULL,
                feature_issue_no TEXT, condition_value_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
                skip_reason TEXT NOT NULL DEFAULT '', settled_at TEXT, finalized_at TEXT, result_type TEXT, net_cents INTEGER,
                refund_reason TEXT NOT NULL DEFAULT '', UNIQUE(experiment_id,issue_no))''',
                '''CREATE TABLE IF NOT EXISTS lab_daily (
                experiment_id INTEGER NOT NULL REFERENCES lab_experiments(id), stat_date TEXT NOT NULL,
                settled_count INTEGER NOT NULL DEFAULT 0, hit_count INTEGER NOT NULL DEFAULT 0,
                refund_count INTEGER NOT NULL DEFAULT 0, miss_count INTEGER NOT NULL DEFAULT 0,
                direction_hit_count INTEGER NOT NULL DEFAULT 0, stake_cents INTEGER NOT NULL DEFAULT 0,
                net_cents INTEGER NOT NULL DEFAULT 0, trigger_count INTEGER NOT NULL DEFAULT 0,
                skipped_count INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(experiment_id,stat_date))''',
                'CREATE TABLE IF NOT EXISTS lab_runtime (key TEXT PRIMARY KEY,value_json TEXT NOT NULL)',
            ]
            for statement in statements:
                c.execute(statement)
            if version==0:
                # Existing ledgers retain their indexes until bounded terminal
                # cleanup finishes. Reinitialization must not scan old history
                # or recreate the retired finished-record indexes.
                c.execute("CREATE INDEX IF NOT EXISTS lab_decisions_pending ON lab_decisions(status,issue_key) WHERE status='pending'")
            additions={
                'lab_daily': [('trade_count','INTEGER NOT NULL DEFAULT 0'),
                              ('trade_peak','INTEGER NOT NULL DEFAULT 0'),
                              ('trade_trough','INTEGER NOT NULL DEFAULT 0'),
                              ('trade_drawdown','INTEGER NOT NULL DEFAULT 0'),
                              ('first_trade_issue','INTEGER'), ('last_trade_issue','INTEGER')],
                'lab_batches': [('risk_policy_json',"TEXT NOT NULL DEFAULT '{\"version\":1,\"mode\":\"legacy\"}'")],
                'lab_experiments':[('risk_runtime_json',"TEXT NOT NULL DEFAULT '{}'" )],
                'lab_decisions':[('round_no','INTEGER'),('risk_date','TEXT')],
                'lab_predictions':[('external_fetched_at','TEXT'),('timing_conflict','INTEGER NOT NULL DEFAULT 0')],
            }
            for table,columns in additions.items():
                existing={r[1] for r in c.execute('PRAGMA table_info('+table+')')}
                for name,definition in columns:
                    if name not in existing:c.execute('ALTER TABLE '+table+' ADD COLUMN '+name+' '+definition)
            c.execute('''CREATE TABLE IF NOT EXISTS lab_risk_days (
                experiment_id INTEGER NOT NULL REFERENCES lab_experiments(id),stat_date TEXT NOT NULL,
                state_json TEXT NOT NULL,PRIMARY KEY(experiment_id,stat_date))''')
            c.execute('''CREATE TABLE IF NOT EXISTS lab_rounds (
                experiment_id INTEGER NOT NULL REFERENCES lab_experiments(id),round_no INTEGER NOT NULL,
                status TEXT NOT NULL,summary_json TEXT NOT NULL,finalized_at TEXT,
                PRIMARY KEY(experiment_id,round_no))''')
            c.execute('''CREATE TABLE IF NOT EXISTS lab_studies (
                id INTEGER PRIMARY KEY,user_id INTEGER NOT NULL,request_id TEXT NOT NULL,name TEXT NOT NULL,
                source_batch_id INTEGER NOT NULL REFERENCES lab_batches(id),request_hash TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'paused',queued_at TEXT,queue_order INTEGER NOT NULL DEFAULT 0,cutoff_issue TEXT,cutoff_at TEXT,
                error TEXT NOT NULL DEFAULT '',created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
                UNIQUE(user_id,request_id))''')
            c.execute('CREATE INDEX IF NOT EXISTS lab_studies_queue ON lab_studies(status,queued_at,id)')
            c.execute('''CREATE TABLE IF NOT EXISTS lab_study_batches (
                study_id INTEGER NOT NULL REFERENCES lab_studies(id),batch_id INTEGER NOT NULL UNIQUE REFERENCES lab_batches(id),
                variant_key TEXT NOT NULL,position INTEGER NOT NULL,label TEXT NOT NULL,change_json TEXT NOT NULL,
                PRIMARY KEY(study_id,variant_key))''')
            from pc28touzhu.services.rule_lab_archive import init_schema as archive_schema
            from pc28touzhu.services.rule_lab_series import init_schema as series_schema
            archive_schema(c)
            series_schema(c)
            from pc28touzhu.services.rule_lab_management import init_schema as management_schema
            management_schema(c)
            from pc28touzhu.services.rule_lab_retention import init_schema as retention_schema
            retention_schema(c)
            from pc28touzhu.services.rule_lab_templates import init_schema as template_schema
            template_schema(c)
            from pc28touzhu.services.rule_lab_queue import init_schema as queue_schema
            queue_schema(c)
            from pc28touzhu.services.rule_lab_favorites import init_schema as favorite_schema
            favorite_schema(c)
            from pc28touzhu.services.rule_lab_staking import init_schema as staking_schema
            staking_schema(c)
            from pc28touzhu.services.rule_lab_history import init_schema as history_schema
            from pc28touzhu.services.rule_lab_history_policy import init_schema as storage_policy_schema
            history_schema(c)
            storage_policy_schema(c,default_budget_bytes=self._default_budget_bytes)
            from pc28touzhu.services.execution_observation import initialize as observation_schema
            observation_schema(c)
            c.execute('PRAGMA user_version=10')

    def refresh_budget(self, c=None):
        """Read the persistent policy using the current connection, without recursion."""
        if c is None:
            with self._connect() as connection:
                return self.budget_bytes
        from pc28touzhu.services.rule_lab_history_policy import policy
        self.budget_bytes = policy(c,default_budget_bytes=self.budget_bytes)['budget_bytes']
        return self.budget_bytes

    def storage_status(self, *, user_id=None):
        from pc28touzhu.services.rule_lab_storage import storage_status
        self.refresh_budget()
        return storage_status(self,user_id=user_id)

    def _require_space(self,*,reserve=False):
        from pc28touzhu.services.rule_lab_storage import directory_bytes
        self.refresh_budget()
        if shutil.disk_usage(self.db_path.parent).free < 256*1024*1024:
            raise RuleLabError('storage_limit','服务器可用空间不足，已暂停新增输入并保留已有档案',503)
        if directory_bytes(self.db_path.parent) >= int(self.budget_bytes*(.9 if reserve else .8)):
            raise RuleLabError('storage_limit', '模拟存储接近预算上限，请调整预算或按保留策略释放空间后恢复', 503)

    @staticmethod
    def _owned(c, user_id, batch_id):
        row = c.execute('SELECT * FROM lab_batches WHERE id=? AND user_id=?', (batch_id,user_id)).fetchone()
        if row is None:
            raise RuleLabError('not_found', '实验批次不存在', 404)
        return row

    @staticmethod
    def _replay_review_required(row):
        return (row['mode']=='backtest' and row['processed_issues']>0
                and _load(row['risk_policy_json']).get('mode')=='round'
                and _load(row['cursor_json']).get('replay_scheduler_version',1)<2)

    @staticmethod
    def _batch(c, row):
        count = c.execute('SELECT COUNT(*) FROM lab_experiments WHERE batch_id=?',(row['id'],)).fetchone()[0]
        relation=c.execute('SELECT study_id,variant_key FROM lab_study_batches WHERE batch_id=?',(row['id'],)).fetchone()
        saved=c.execute("SELECT settlement_snapshot_json FROM lab_experiments WHERE batch_id=? AND settlement_rule_id='pc28_netdisk_regular' ORDER BY id LIMIT 1",(row['id'],)).fetchone()
        legacy_odds=bool(saved and RuleLabStore._legacy_netdisk_odds(_load(saved[0])))
        result=dict(id=row['id'],name=row['name'],mode=row['mode'],predictor_id=row['predictor_id'],predictor_name=row['predictor_name'],
                    metric=row['metric'],template_pack=row['template_pack'],stake_amount=row['stake_cents']/100,
                    start_date=row['start_date'],end_date=row['end_date'],status=row['status'],phase=row['phase'],
                    experiment_count=count,processed_issues=row['processed_issues'],total_issues=row['total_issues'],
                    created_at=row['created_at'],started_at=row['started_at'],updated_at=row['updated_at'],error=row['error'],
                    skip_counts=_load(row['skip_counts_json']),
                    history_notice=(LEGACY_ODDS_NOTICE+' ' if legacy_odds else '')+(LEGACY_REPLAY_NOTICE+' ' if RuleLabStore._replay_review_required(row) else '')+('历史回放使用现存预测记录，不能证明历史预测版本从未修改。' if row['mode']=='backtest' else ''),
                    legacy_odds=legacy_odds,
                    review_required=RuleLabStore._replay_review_required(row),
                    risk_policy=_load(row['risk_policy_json']),risk_editable=RuleLabStore._risk_editable(c,row),
                    study_id=relation['study_id'] if relation else None,variant_key=relation['variant_key'] if relation else None)
        from pc28touzhu.services.rule_lab_series import public_summary
        result['continuation']=public_summary(c,row)
        from pc28touzhu.services.rule_lab_queue import batch_fields
        result.update(batch_fields(c,row,result['continuation']))
        result.update(template_snapshot=_load(row['template_snapshot_json']),risk_template_snapshot=_load(row['risk_template_snapshot_json']),creation_request_id=row['creation_request_id'])
        if _load(row['staking_policy_json']):result['staking_policy']=_load(row['staking_policy_json'])
        return result

    @staticmethod
    def _risk_editable(c,row):
        return (not c.execute('SELECT 1 FROM lab_study_batches WHERE batch_id=?',(row['id'],)).fetchone()
                and row['status']=='paused' and row['started_at'] is None and row['processed_issues']==0
                and not c.execute('''SELECT 1 FROM lab_decisions d JOIN lab_experiments e ON e.id=d.experiment_id
                    WHERE e.batch_id=? LIMIT 1''',(row['id'],)).fetchone())

    def set_risk_policy(self,user_id,batch_id,policy,*,now):
        with self._connect(write=True) as c:
            row=self._owned(c,user_id,batch_id)
            if c.execute('SELECT 1 FROM lab_study_batches WHERE batch_id=?',(batch_id,)).fetchone():
                raise RuleLabError('study_managed','比较组子批次由比较队列统一管理，不能单独修改',409)
            if not self._risk_editable(c,row):
                raise RuleLabError('risk_policy_locked','只有尚未启动且无模拟记录的暂停批次可以修改风控，请新建批次比较其他口径',409)
            policy=normalize_risk_policy(policy,allow_natural_exit=allows_funded_exit(_load(row['staking_policy_json'])))
            if _load(row['staking_policy_json']):
                from pc28touzhu.domain.rule_lab_staking import normalize_staking_policy
                normalize_staking_policy(_load(row['staking_policy_json']),metric=row['metric'],stake_cents=row['stake_cents'],risk_policy=policy)
            c.execute("UPDATE lab_batches SET risk_policy_json=?,risk_template_snapshot_json='{}',revision=revision+1,updated_at=? WHERE id=?",(_dump(policy),now,batch_id))
            from pc28touzhu.services.rule_lab_management import _control
            _control(c,'batch',batch_id,user_id,now,optout=True)
            return self._batch(c,self._owned(c,user_id,batch_id))

    @staticmethod
    def _risk_day(c,eid,day):
        row=c.execute('SELECT state_json FROM lab_risk_days WHERE experiment_id=? AND stat_date=?',(eid,day)).fetchone()
        return _load(row[0]) if row else empty_risk_day(day)

    @staticmethod
    def _save_risk_day(c,eid,day):
        c.execute('''INSERT INTO lab_risk_days(experiment_id,stat_date,state_json) VALUES(?,?,?)
            ON CONFLICT(experiment_id,stat_date) DO UPDATE SET state_json=excluded.state_json''',(eid,day['stat_date'],_dump(day)))

    @staticmethod
    def _save_round(c,eid,summary,now):
        if summary is None:return
        if summary['status']=='closed':
            # The completed round is already part of risk_runtime's counters.
            # Keep only the in-flight row needed to resume the current round.
            c.execute('DELETE FROM lab_rounds WHERE experiment_id=? AND round_no=?',(eid,summary['round_no']))
            return
        c.execute('''INSERT INTO lab_rounds(experiment_id,round_no,status,summary_json,finalized_at) VALUES(?,?,?,?,?)
            ON CONFLICT(experiment_id,round_no) DO UPDATE SET status=excluded.status,summary_json=excluded.summary_json,
            finalized_at=COALESCE(lab_rounds.finalized_at,excluded.finalized_at)''',
            (eid,summary['round_no'],summary['status'],_dump(summary),now if summary['status']=='closed' else None))

    @staticmethod
    def _risk_view(c,row):
        batch=c.execute('SELECT risk_policy_json,status,mode FROM lab_batches WHERE id=?',(row['batch_id'],)).fetchone()
        policy=_load(batch['risk_policy_json']);runtime={**empty_risk_runtime(),**_load(row['risk_runtime_json'])}
        active=runtime['active_round'];day=RuleLabStore._risk_day(c,row['id'],runtime['latest_day'])
        reason=day['stop_reason'] or runtime['last_stop_reason']
        state='legacy' if policy['mode']=='legacy' else 'active' if active else 'day_stopped' if day['stop_reason'] else 'waiting'
        if policy['mode']=='round' and not active and not day['stop_reason']:
            if any(control['enabled'] and control['max_rounds'] and day['round_count']>=control['max_rounds']
                   for control in [policy['day']]+policy.get('additional_day_guards',[])):
                state='day_stopped';reason='day_max_rounds'
        if active and batch['status']=='completed':state='unfinished'
        return dict(mode=policy['mode'],state=state,day_date=runtime['latest_day'] or None,day_net_profit=day['net_cents']/100,
                    day_round_count=day['round_count'],day_bet_count=day['bet_count'],round_no=active['round_no'] if active else None,
                    round_net_profit=active['net_cents']/100 if active else None,round_bet_count=active['bet_count'] if active else 0,
                    stop_reason=reason,started_rounds=runtime['round_seq'],
                    **{k:runtime[k] for k in ('completed_rounds','profit_rounds','loss_rounds','flat_rounds','invalid_rounds','round_profit_stops','round_loss_stops')})

    @staticmethod
    def _legacy_netdisk_odds(snapshot):
        odds=snapshot.get('resolved_odds') or snapshot.get('implemented_odds') or {}
        combo=odds.get('combo') or {}
        return snapshot.get('settlement_rule_id')=='pc28_netdisk_regular' and (
            odds.get('big_small')==1.98 or odds.get('odd_even')==1.98 or
            any(combo.get(value)==old for value,old in [('小单',3.6),('大双',3.6),('大单',4.2),('小双',4.2)]))

    @staticmethod
    def _experiment(c,row):
        stats = _load(row['stats_json'])
        snapshot = _load(row['settlement_snapshot_json'])
        result=dict(id=row['id'],batch_id=row['batch_id'],name=row['name'],condition_key=row['condition_key'],condition=_load(row['condition_json']),
                    settlement_rule_id=row['settlement_rule_id'],settlement_rule_name=snapshot['rule']['name'],
                    settlement_odds=snapshot.get('resolved_odds') or snapshot.get('implemented_odds') or {},
                    legacy_odds=RuleLabStore._legacy_netdisk_odds(snapshot),
                    **{key:stats[key] for key in ('settled_count','hit_count','refund_count','miss_count','direction_hit_count',
                                                  'max_loss_streak','trigger_count','skipped_count')},
                    stake_total=stats['stake_cents']/100,net_profit=stats['net_cents']/100,
                    roi_percent=round(100*stats['net_cents']/stats['stake_cents'],2) if stats['stake_cents'] else None,
                    max_drawdown=stats['max_drawdown_cents']/100,sample_label='样本较少' if stats['settled_count']<100 else '仍需验证',
                    risk_state=RuleLabStore._risk_view(c,row))
        funding=_load(c.execute('SELECT staking_policy_json FROM lab_batches WHERE id=?',(row['batch_id'],)).fetchone()[0])
        if funding:
            from pc28touzhu.domain.rule_lab_staking import staking_view
            result['staking_policy']=funding
            result['staking']=staking_view(funding,_load(row['staking_runtime_json']),stats,_load(row['risk_runtime_json']))
        return result

    def create_batch(self, user_id, config, predictor_name, experiments, *, now, replay_input_basis=None):
        if replay_input_basis not in (None,'current_source'):
            raise RuleLabError('invalid_input','重测输入基础无效')
        if not 1 <= len(experiments) <= 100 or any(e['settlement_rule_id'] not in ALLOWED_SETTLEMENT_RULE_IDS for e in experiments):
            raise RuleLabError('invalid_input','实验仅支持两套OK规则，且每批最多100个版本')
        with self._connect(write=True) as c:
            self._require_space()
            params = [user_id,config['name'],config['mode'],config['predictor_id'],str(predictor_name),config['metric'],
                      config['template_pack'],config['stake_cents'],config['start_date'],config['end_date'],now,now]
            from pc28touzhu.services.rule_lab_management import allocate_id
            bid = allocate_id(c,'lab_batches')
            c.execute('''INSERT INTO lab_batches (id,user_id,name,mode,predictor_id,predictor_name,metric,template_pack,
                stake_cents,start_date,end_date,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)''',[bid]+params)
            c.execute('UPDATE lab_batches SET risk_policy_json=? WHERE id=?',(_dump(normalize_risk_policy(config.get('risk_policy'),allow_natural_exit=allows_funded_exit(config.get('staking_policy')))),bid))
            from pc28touzhu.services.rule_lab_templates import write_snapshots,check_selections
            check_selections(c,user_id,config)
            write_snapshots(c,bid,config)
            if replay_input_basis is not None:
                c.execute('UPDATE lab_batches SET cursor_json=? WHERE id=?',
                    (_dump(dict(replay_input_basis=replay_input_basis,replay_require_coverage=True)),bid))
            for e in experiments:
                if e['settlement_snapshot'].get('settlement_rule_id') != e['settlement_rule_id']:
                    raise ValueError('冻结规则与实验不一致')
                c.execute('''INSERT INTO lab_experiments(id,batch_id,condition_key,name,condition_json,settlement_rule_id,
                    settlement_snapshot_json,stats_json) VALUES(?,?,?,?,?,?,?,?)''',
                    (allocate_id(c,'lab_experiments'),bid,e['condition_key'],e['name'],_dump(e['condition']),e['settlement_rule_id'],_dump(e['settlement_snapshot']),_dump(empty_stats())))
            from pc28touzhu.services.rule_lab_staking import write_initial_staking
            write_initial_staking(c,bid,config)
            return self._batch(c,self._owned(c,user_id,bid))

    def set_batch_state(self,user_id,batch_id,state,*,now):
        if state not in ('running','paused'):
            raise RuleLabError('invalid_input','状态只支持运行或暂停')
        with self._connect(write=True) as c:
            row = self._owned(c,user_id,batch_id)
            if row['status']=='deleting':raise RuleLabError('deleting','实验正在删除',409)
            if c.execute('SELECT 1 FROM lab_study_batches WHERE batch_id=?',(batch_id,)).fetchone():
                raise RuleLabError('study_managed','比较组子批次请从比较队列启动或暂停',409)
            from pc28touzhu.services.rule_lab_series import series_for_batch,set_active_state
            series=series_for_batch(c,batch_id)
            if series:
                set_active_state(self,c,series,state,now)
                return self._batch(c,self._owned(c,user_id,batch_id))
            if row['mode']=='backtest':
                from pc28touzhu.services.rule_lab_queue import legacy_state
                legacy_state(self,c,user_id,'batch',batch_id,state,now)
                return self._batch(c,self._owned(c,user_id,batch_id))
            if row['status']==state:
                return self._batch(c,row)
            if row['status']=='completed':
                raise RuleLabError('invalid_transition','已完成的历史回放不能重新启动，请新建批次',409)
            if state=='running':
                normalize_risk_policy(_load(row['risk_policy_json']),allow_natural_exit=allows_funded_exit(_load(row['staking_policy_json'])))
                self._require_space()
                if _load(row['cursor_json']).get('input_expired'):
                    raise RuleLabError('input_expired','所需输入已过期，请新建实验批次',409)
                running = c.execute("SELECT COUNT(*) FROM lab_experiments e JOIN lab_batches b ON b.id=e.batch_id WHERE b.status='running'").fetchone()[0]
                count = c.execute('SELECT COUNT(*) FROM lab_experiments WHERE batch_id=?',(batch_id,)).fetchone()[0]
                if running+count>MAX_RUNNING_EXPERIMENTS:
                    raise RuleLabError('capacity_exceeded','全服务同时最多运行100个实验版本，请先暂停其他批次',409)
            c.execute('''UPDATE lab_batches SET status=?,revision=revision+1,updated_at=?,error='',
                       started_at=CASE WHEN ?='running' THEN COALESCE(started_at,?) ELSE started_at END WHERE id=?''',
                      (state,now,state,now,batch_id))
            return self._batch(c,self._owned(c,user_id,batch_id))

    def list_batches(self,user_id):
        with self._connect() as c:
            return [self._batch(c,r) for r in c.execute('SELECT * FROM lab_batches WHERE user_id=? ORDER BY id DESC',(user_id,)).fetchall()]

    @staticmethod
    def _capacity(c):
        saved=c.execute('SELECT COUNT(*) FROM lab_experiments').fetchone()[0]
        running=c.execute("SELECT COUNT(*) FROM lab_experiments e JOIN lab_batches b ON b.id=e.batch_id WHERE b.status='running'").fetchone()[0]
        return dict(saved=saved,running=running,max_saved=None,max_running=MAX_RUNNING_EXPERIMENTS,
                    remaining_saved=None,remaining_running=max(0,MAX_RUNNING_EXPERIMENTS-running),
                    max_batches=None,remaining_batches=None)

    def capacity(self):
        with self._connect() as c:return self._capacity(c)

    def _comparison_source(self,c,user_id,batch_id):
        batch=self._owned(c,user_id,batch_id)
        if batch['status']=='deleting':raise RuleLabError('deleting','实验正在删除',409)
        if batch['mode']!='backtest' or _load(batch['risk_policy_json']).get('mode')!='round':
            raise RuleLabError('invalid_input','比较组只支持历史回放且已配置按轮风控的批次')
        if c.execute('SELECT 1 FROM lab_study_batches WHERE batch_id=?',(batch_id,)).fetchone():
            raise RuleLabError('study_managed','请选择独立批次作为比较基准',409)
        experiments=c.execute('SELECT * FROM lab_experiments WHERE batch_id=? ORDER BY id',(batch_id,)).fetchall()
        if not experiments or len(experiments)>100:raise RuleLabError('invalid_input','原批次实验数量无效')
        pairs={}
        for e in experiments:pairs.setdefault(e['condition_key'],set()).add(e['settlement_rule_id'])
        if any(not rules or not rules<=set(ALLOWED_SETTLEMENT_RULE_IDS) for rules in pairs.values()):
            raise RuleLabError('invalid_input','原批次包含不支持的结算规则')
        return batch,experiments

    def comparison_preview(self,user_id,batch_id):
        with self._connect() as c:
            batch,experiments=self._comparison_source(c,user_id,batch_id)
            from pc28touzhu.services.rule_lab_history import default_range
            variants=risk_variants(_load(batch['risk_policy_json']),metric=batch['metric'],allow_natural_exit=allows_funded_exit(_load(batch['staking_policy_json'])))
            count=sum(v['available'] for v in variants)
            return dict(source_batch_id=batch_id,variants=variants,candidate_count=count,new_experiments=count*len(experiments),
                        capacity=self._capacity(c),source_name=batch['name'],range=default_range(c,batch),
                        conditions=list({e['condition_key']:_load(e['condition_json']) for e in experiments}.values()),
                        settlement_rules=list({e['settlement_rule_id']:dict(id=e['settlement_rule_id'],name=_load(e['settlement_snapshot_json'])['rule']['name']) for e in experiments}.values()),
                        source_revision=__import__('pc28touzhu.services.rule_lab_series',fromlist=['_configuration'])._configuration(c,[batch]))

    @staticmethod
    def _owned_study(c,user_id,study_id):
        row=c.execute('SELECT * FROM lab_studies WHERE id=? AND user_id=?',(study_id,user_id)).fetchone()
        if row is None:raise RuleLabError('not_found','比较组不存在',404)
        return row

    @staticmethod
    def _study(c,row):
        children=[];signatures=[];coverage=[];conflict=False;review_required=False
        for child in c.execute('''SELECT b.*,s.variant_key,s.position,s.label,s.change_json FROM lab_study_batches s
            JOIN lab_batches b ON b.id=s.batch_id WHERE s.study_id=? ORDER BY s.position''',(row['id'],)):
            evidence=_load(child['cursor_json']).get('evidence') or {}
            count=c.execute('SELECT COUNT(*) FROM lab_experiments WHERE batch_id=?',(child['id'],)).fetchone()[0]
            children.append(dict(batch_id=child['id'],metric=child['metric'],variant_key=child['variant_key'],label=child['label'],status=child['status'],
                processed_issues=child['processed_issues'],experiment_count=count,changes=_load(child['change_json']),error=child['error']))
            if _load(child['staking_policy_json']):children[-1]['staking_policy']=_load(child['staking_policy_json'])
            signatures.append((evidence.get('digest'),evidence.get('count',0),evidence.get('warm_count',0),
                               evidence.get('first_issue'),evidence.get('last_issue'),json.dumps(_load(child['skip_counts_json']),sort_keys=True)))
            conflict|=bool(evidence.get('conflict'))
            review_required|=RuleLabStore._replay_review_required(child)
            coverage.append(dict(variant_key=child['variant_key'],first_issue=evidence.get('first_issue'),last_issue=evidence.get('last_issue'),
                count=evidence.get('count',0),warm_count=evidence.get('warm_count',0),digest=evidence.get('digest'),
                skip_counts=_load(child['skip_counts_json'])))
        complete=sum(child['status']=='completed' for child in children)
        comparable=bool(children and complete==len(children) and not conflict and signatures[0][0] and signatures[0][1]>0 and len(set(signatures))==1)
        reason='' if comparable else '全部方案完成后才计算相对基准差异' if complete<len(children) else '输入存在修订或冲突，不可直接比较' if conflict else '实际输入指纹或日期覆盖不一致，或没有有效历史样本'
        if review_required:comparable=False;reason=LEGACY_REPLAY_NOTICE
        capacity=RuleLabStore._capacity(c)
        needed=next((child['experiment_count'] for child in children if child['status']!='completed'),0)
        waiting=''
        if row['status']=='queued':
            waiting='等待其他批次释放运行额度（需要%s，当前剩余%s）'%(needed,capacity['remaining_running']) if needed>capacity['remaining_running'] else '等待队列调度'+('并冻结共同历史截止' if not row['cutoff_issue'] else '')
        result=dict(id=row['id'],name=row['name'],source_batch_id=row['source_batch_id'],status=row['status'],created_at=row['created_at'],
                    updated_at=row['updated_at'],cutoff_issue=row['cutoff_issue'],cutoff_at=row['cutoff_at'],error=row['error'],waiting_reason=waiting,
                    children=children,completed_children=complete,total_children=len(children),comparable=comparable,comparison_reason=reason,actual_coverage=coverage,review_required=review_required)
        if row['kind']=='staking':
            result.update(kind='staking',origin=_load(row['origin_snapshot_json']))
            result['comparison_basis']=result['origin'].get('comparison_settings',{}).get('comparison_basis','staking_only')
        from pc28touzhu.services.rule_lab_series import study_summary
        continuation=study_summary(c,row)
        from pc28touzhu.services.rule_lab_history import study_history
        history=study_history(c,row['id']);result['history']=history
        result['history_notice']='' if history else '该组未经过完整输入准备校验；按原口径展示。'
        if history and history['state']!='ready':
            result['comparable']=False
            result['comparison_reason']=history.get('error') or '完整输入尚未准备并核对完成，不展示相对差异'
            result['waiting_reason']=history.get('error') or '正在准备并核对完整比较输入'
        if history and history['state']=='ready' and not continuation['enabled']:
            expected=int(history['through_issue'])-int(history['first_issue'])+1
            complete_input=all(str(item['first_issue'])==history['first_issue']
                and str(item['last_issue'])==history['through_issue']
                and item['count']==expected and item['warm_count']==100 for item in coverage)
            if not complete_input:
                result['comparable']=False
                result['comparison_reason']='尚未完整处理所选区间及暖机输入，不展示相对差异'
        result['continuation']=continuation
        if continuation['active_segment_id']:
            result['comparable']=False
            result['comparison_reason']='当前追加尚未全部完成，请查看上一共同完成段'
        return result

    def create_study(self,user_id,source_batch_id,name,request_id,*,now):
        if type(source_batch_id) is not int or source_batch_id<=0 or not isinstance(name,str) or not 1<=len(name.strip())<=80:
            raise RuleLabError('invalid_input','比较组名称或来源批次无效')
        if not isinstance(request_id,str) or not re.fullmatch(r'[A-Za-z0-9_-]{8,80}',request_id):
            raise RuleLabError('invalid_input','创建请求标识无效')
        name=name.strip();request_hash=hashlib.sha256(_dump([source_batch_id,name]).encode()).hexdigest()
        with self._connect(write=True) as c:
            existing=c.execute('SELECT * FROM lab_studies WHERE user_id=? AND request_id=?',(user_id,request_id)).fetchone()
            if existing:
                if existing['request_hash']!=request_hash:raise RuleLabError('request_conflict','同一请求标识不能用于不同的比较组',409)
                return dict(study=self._study(c,existing),created=False)
            batch,experiments=self._comparison_source(c,user_id,source_batch_id)
            from pc28touzhu.services.rule_lab_history import resolve_range,register_study
            selected_range=resolve_range(c,batch,{},now=now)
            variants=[v for v in risk_variants(_load(batch['risk_policy_json']),metric=batch['metric'],allow_natural_exit=allows_funded_exit(_load(batch['staking_policy_json']))) if v['available']]
            if len(variants)<2:raise RuleLabError('invalid_input','至少需要两种不同且有效的风控候选')
            self._require_space()
            from pc28touzhu.services.rule_lab_management import allocate_id
            sid=allocate_id(c,'lab_studies')
            c.execute('''INSERT INTO lab_studies(id,user_id,request_id,name,source_batch_id,request_hash,created_at,updated_at)
                VALUES(?,?,?,?,?,?,?,?)''',(sid,user_id,request_id,name,source_batch_id,request_hash,now,now))
            for position,variant in enumerate(variants):
                bid=allocate_id(c,'lab_batches')
                c.execute('''INSERT INTO lab_batches(id,user_id,name,mode,predictor_id,predictor_name,metric,template_pack,stake_cents,
                    start_date,end_date,created_at,updated_at,risk_policy_json) VALUES(?,?,?,'backtest',?,?,?,?,?,?,?,?,?,?)''',
                    (bid,user_id,(name+' · '+variant['label'])[:80],batch['predictor_id'],batch['predictor_name'],batch['metric'],batch['template_pack'],
                     batch['stake_cents'],selected_range['start_date'],selected_range['end_date'],now,now,_dump(variant['policy'])))
                c.execute('UPDATE lab_batches SET template_snapshot_json=?,risk_template_snapshot_json=?,creation_request_id=? WHERE id=?',
                    (batch['template_snapshot_json'],batch['risk_template_snapshot_json'] if variant['key']=='baseline' else '{}',request_id,bid))
                for experiment in experiments:
                    c.execute('''INSERT INTO lab_experiments(id,batch_id,condition_key,name,condition_json,settlement_rule_id,
                        settlement_snapshot_json,stats_json) VALUES(?,?,?,?,?,?,?,?)''',(allocate_id(c,'lab_experiments'),bid,experiment['condition_key'],experiment['name'],
                        experiment['condition_json'],experiment['settlement_rule_id'],experiment['settlement_snapshot_json'],_dump(empty_stats())))
                if _load(batch['staking_policy_json']):
                    from pc28touzhu.services.rule_lab_staking import write_initial_staking
                    write_initial_staking(c,bid,dict(metric=batch['metric'],stake_cents=batch['stake_cents'],risk_policy=variant['policy'],staking_policy=_load(batch['staking_policy_json'])))
                c.execute('INSERT INTO lab_study_batches(study_id,batch_id,variant_key,position,label,change_json) VALUES(?,?,?,?,?,?)',
                    (sid,bid,variant['key'],position,variant['label'],_dump(variant['changes'])))
            register_study(c,sid,user_id,batch,selected_range,now=now)
            return dict(study=self._study(c,self._owned_study(c,user_id,sid)),created=True)

    def list_studies(self,user_id):
        with self._connect() as c:return [self._study(c,r) for r in c.execute('SELECT * FROM lab_studies WHERE user_id=? ORDER BY id DESC LIMIT 50',(user_id,)).fetchall()]

    def get_study(self,user_id,study_id):
        with self._connect() as c:return self._study(c,self._owned_study(c,user_id,study_id))

    def inspect_continuation_checkpoint(self,user_id,study_id):
        """Internal read-only preflight; no API or runtime state transitions yet."""
        from pc28touzhu.domain.rule_lab_continuation import checkpoint_readiness
        with self._connect() as c:
            c.execute('BEGIN')
            study=self._study(c,self._owned_study(c,user_id,study_id))
            batches=[];experiments=[];pending_count=0
            for child in study['children']:
                row=c.execute('SELECT * FROM lab_batches WHERE id=?',(child['batch_id'],)).fetchone()
                batch=self._internal_batch(row);batch['experiment_count']=child['experiment_count'];batches.append(batch)
                for item in c.execute('SELECT * FROM lab_experiments WHERE batch_id=? ORDER BY id',(row['id'],)):
                    exp=dict(item)
                    for key in ('condition','settlement_snapshot','stats','risk_runtime'):
                        exp[key]=_load(exp.pop(key+'_json'))
                    experiments.append(exp)
                pending_count+=c.execute('''SELECT COUNT(*) FROM lab_decisions d JOIN lab_experiments e ON e.id=d.experiment_id
                    WHERE e.batch_id=? AND d.status='pending' ''',(row['id'],)).fetchone()[0]
            history=[]
            if batches and batches[0]['cursor'].get('last_issue_no'):
                first=batches[0]
                rows=c.execute('''SELECT d.*,p.created_at AS prediction_created_at,p.settled_at AS prediction_settled_at,
                    p.status AS prediction_status,p.big_small,p.odd_even,p.combo,p.conflict AS prediction_conflict
                    FROM lab_draws d LEFT JOIN lab_predictions p ON p.predictor_id=? AND p.issue_no=d.issue_no
                    WHERE d.issue_key<=? ORDER BY d.issue_key DESC LIMIT 100''',
                    (first['predictor_id'],_issue(first['cursor']['last_issue_no']))).fetchall()
                history=[dict(r) for r in reversed(rows)]
                for item in history:item['conflict']=bool(item['conflict'] or item['prediction_conflict'])
            return checkpoint_readiness(study,batches,experiments,history,pending_count=pending_count)

    @staticmethod
    def _enqueue(c,study_id,now):
        seq=c.execute('SELECT COALESCE(MAX(queue_order),0)+1 FROM lab_studies').fetchone()[0]
        c.execute("UPDATE lab_studies SET status='queued',queued_at=?,queue_order=?,updated_at=?,error='' WHERE id=?",(now,seq,now,study_id))

    def set_study_state(self,user_id,study_id,state,*,now):
        if state not in ('running','paused'):raise RuleLabError('invalid_input','比较组状态只支持启动或暂停')
        with self._connect(write=True) as c:
            study=self._owned_study(c,user_id,study_id)
            if study['status']=='deleting':raise RuleLabError('deleting','比较组正在删除',409)
            from pc28touzhu.services.rule_lab_series import set_active_state
            series=c.execute("SELECT * FROM lab_series WHERE owner_kind='study' AND owner_id=?",(study_id,)).fetchone()
            if series:
                set_active_state(self,c,series,state,now)
                return self._study(c,self._owned_study(c,user_id,study_id))
            from pc28touzhu.services.rule_lab_queue import legacy_state
            legacy_state(self,c,user_id,'study',study_id,state,now)
            return self._study(c,self._owned_study(c,user_id,study_id))

    def studies_need_cutoff(self):
        with self._connect() as c:return bool(c.execute("SELECT 1 FROM lab_studies s WHERE status='queued' AND cutoff_issue IS NULL AND NOT EXISTS(SELECT 1 FROM lab_history_jobs h WHERE h.study_id=s.id) LIMIT 1").fetchone())

    def advance_studies(self,*,now,cutoff=None):
        from pc28touzhu.services.rule_lab_queue import advance
        with self._connect(write=True) as c:advance(self,c,now=now,cutoff=cutoff)

    def study_comparison(self,user_id,study_id,*,observation_months=None,observation_partial=None,now=None):
        with self._connect() as c:
            observing=observation_months is not None or observation_partial is not None
            if observing:c.execute('BEGIN')
            study=self._study(c,self._owned_study(c,user_id,study_id));rows=[];baseline={}
            paired=study.get('origin',{}).get('comparison_settings',{}).get('paired_baselines',{})
            for child in study['children']:
                batch=c.execute('SELECT metric,risk_policy_json FROM lab_batches WHERE id=?',(child['batch_id'],)).fetchone()
                for experiment in c.execute('SELECT * FROM lab_experiments WHERE batch_id=? ORDER BY id',(child['batch_id'],)).fetchall():
                    exp=self._experiment(c,experiment)
                    days=c.execute('''SELECT MIN(net_cents) AS worst,SUM(CASE WHEN net_cents>0 THEN 1 ELSE 0 END) AS profitable,
                        COUNT(*) AS betting FROM lab_daily WHERE experiment_id=? AND stake_cents>0''',(exp['id'],)).fetchone()
                    row=dict(exp,experiment_id=exp['id'],metric=batch['metric'],condition_key=experiment['condition_key'],variant_key=child['variant_key'],variant_label=child['label'],
                        risk_policy=_load(batch['risk_policy_json']),worst_day_profit=days['worst']/100 if days['worst'] is not None else None,
                        profitable_days=days['profitable'] or 0,betting_days=days['betting'],completed_rounds=exp['risk_state']['completed_rounds'],
                        comparable=study['comparable'],delta_net_profit=None,delta_roi_pp=None,delta_drawdown=None)
                    key=(child['variant_key'],row['condition_key'],row['settlement_rule_id'])
                    baseline[key]=row
                    rows.append(row)
            for row in rows:
                base=baseline.get((paired.get(row['variant_key'],'baseline'),row['condition_key'],row['settlement_rule_id']))
                if base is None:
                    row['comparable']=False
                    continue
                row.update(baseline_experiment_id=base['experiment_id'],baseline_variant_label=base['variant_label'])
                if study['comparable']:
                    if not row['settled_count'] or not base['settled_count']:continue
                    row.update(delta_net_profit=round(row['net_profit']-base['net_profit'],2),
                        delta_roi_pp=round(row['roi_percent']-base['roi_percent'],2) if row['roi_percent'] is not None and base['roi_percent'] is not None else None,
                        delta_drawdown=round(row['max_drawdown']-base['max_drawdown'],2))
            if observing:
                from pc28touzhu.services.rule_lab_observation import load_observations
                child_ids=[child['batch_id'] for child in study['children']]
                marks=','.join('?' for _ in child_ids)
                batches=c.execute('SELECT * FROM lab_batches WHERE id IN ('+marks+') ORDER BY id',child_ids).fetchall()
                experiments=c.execute('SELECT * FROM lab_experiments WHERE batch_id IN ('+marks+') ORDER BY id',child_ids).fetchall()
                observations=load_observations(self,c,batches,experiments,months=observation_months,
                    include_partial=observation_partial,now=now or datetime.now(timezone.utc).isoformat(),
                    study_comparable=study['comparable'])
                for row in rows:row['observation']=observations[row['experiment_id']]
            from pc28touzhu.services.rule_lab_favorites import mark_experiments
            return dict(study=study,rows=mark_experiments(c,user_id,rows))

    def get_batch(self,user_id,batch_id):
        with self._connect() as c:
            return self._batch(c,self._owned(c,user_id,batch_id))

    def list_experiments(self,user_id,batch_id):
        with self._connect() as c:
            self._owned(c,user_id,batch_id)
            from pc28touzhu.services.rule_lab_favorites import mark_experiments
            rows=[self._experiment(c,r) for r in c.execute('SELECT * FROM lab_experiments WHERE batch_id=? ORDER BY id LIMIT 100',(batch_id,))]
            return mark_experiments(c,user_id,rows)

    def batch_observation_detail(self,user_id,batch_id,*,months,include_partial,now=None):
        from pc28touzhu.services.rule_lab_observation import load_observations
        with self._connect() as c:
            c.execute('BEGIN')
            batch=self._owned(c,user_id,batch_id)
            public=self._batch(c,batch)
            experiments=c.execute('SELECT * FROM lab_experiments WHERE batch_id=? ORDER BY id LIMIT 100',(batch_id,)).fetchall()
            rows=[self._experiment(c,row) for row in experiments]
            observations=load_observations(self,c,[batch],experiments,months=months,include_partial=include_partial,
                now=now or datetime.now(timezone.utc).isoformat(),continuations={batch_id:public['continuation']})
            for row in rows:row['observation']=observations[row['id']]
            from pc28touzhu.services.rule_lab_favorites import mark_experiments
            return dict(batch=public,experiments=mark_experiments(c,user_id,rows))

    def replay_definition(self,user_id,batch_id,experiment_id):
        """Copy the owned experiment's frozen inputs, never its result or runtime."""
        with self._connect() as c:
            c.execute('BEGIN')
            batch=self._batch(c,self._owned(c,user_id,batch_id))
            row=c.execute('SELECT * FROM lab_experiments WHERE batch_id=? AND id=?',(batch_id,experiment_id)).fetchone()
            if row is None:
                raise RuleLabError('not_found','实验版本不存在',404)
            definition=dict(condition_key=row['condition_key'],name=row['name'],condition=_load(row['condition_json']),
                settlement_rule_id=row['settlement_rule_id'],settlement_snapshot=_load(row['settlement_snapshot_json']))
            return batch,definition

    def get_experiment_detail(self,user_id,batch_id,experiment_id):
        with self._connect() as c:
            # The worker may commit between queries; all detail metrics share one read snapshot.
            c.execute('BEGIN')
            batch=self._owned(c,user_id,batch_id)
            row=c.execute('SELECT * FROM lab_experiments WHERE batch_id=? AND id=?',(batch_id,experiment_id)).fetchone()
            if row is None:
                raise RuleLabError('not_found','实验版本不存在',404)
            daily=[dict(date=r['stat_date'],settled_count=r['settled_count'],hit_count=r['hit_count'],refund_count=r['refund_count'],
                        miss_count=r['miss_count'],stake_total=r['stake_cents']/100,net_profit=r['net_cents']/100)
                   for r in c.execute('SELECT * FROM lab_daily WHERE experiment_id=? ORDER BY stat_date DESC LIMIT 90',(experiment_id,))]
            pending=c.execute("SELECT COUNT(*) FROM lab_decisions WHERE experiment_id=? AND status='pending'",(experiment_id,)).fetchone()[0]
            from pc28touzhu.services.rule_lab_favorites import mark_experiments
            experiment=mark_experiments(c,user_id,[self._experiment(c,row)])[0]
            return dict(experiment=experiment,daily=list(reversed(daily)),recent=[],recent_rounds=[],
                        detail_policy='results_only',retention_version=1,pending_count=pending,
                        monthly=self._monthly_report(c,batch,row))

    @staticmethod
    def _monthly_report(c,batch,experiment):
        from pc28touzhu.domain.rule_lab_monthly import monthly_report, report_window
        now=datetime.now(timezone.utc).isoformat()
        internal=RuleLabStore._internal_batch(batch)
        from pc28touzhu.services.rule_lab_series import public_summary, snapshots_for_experiment
        internal['continuation']=public_summary(c,batch)
        internal['continuation']['pending_counts']={r['month']:r['n'] for r in c.execute('''SELECT
            substr(COALESCE(risk_date,date(datetime(decided_at,'+8 hours'))),1,7) AS month,COUNT(*) AS n
            FROM lab_decisions WHERE experiment_id=? AND status='pending' GROUP BY month''',(experiment['id'],))}
        if internal['continuation']['enabled']:
            internal['end_date']=internal['continuation']['effective_end_date']
        _,end,first=report_window(internal,now=now)
        daily=[dict(r) for r in c.execute('''SELECT * FROM lab_daily WHERE experiment_id=?
            AND stat_date>=? AND stat_date<=? ORDER BY stat_date LIMIT 3720''',
            (experiment['id'],first.isoformat(),end.isoformat()))]
        cursor=internal['cursor']
        frontier=cursor.get('retention_v1') or {}
        def opened(issue):
            if not issue:return None
            row=c.execute('SELECT open_at FROM lab_draws WHERE issue_key=?',(_issue(issue),)).fetchone()
            return row[0] if row else None
        observed=frontier.get('processed_open_at') or opened(cursor.get('last_issue_no'))
        if not observed and cursor.get('simulation_time'):
            observed=(_time(cursor['simulation_time'])+timedelta(seconds=40)).isoformat()
        if not observed and daily:
            # A settlement date alone proves activity that day, not completion of that month.
            observed=daily[-1]['stat_date']+'T00:00:00+08:00'
        study=c.execute('''SELECT s.cutoff_at FROM lab_studies s JOIN lab_study_batches b
            ON b.study_id=s.id WHERE b.batch_id=?''',(batch['id'],)).fetchone()
        cutoff=study[0] if study else frontier.get('replay_cutoff_at') or opened(cursor.get('replay_max_issue'))
        first_observed=frontier.get('first_open_at') or opened(cursor.get('warm_before_issue') or (cursor.get('evidence') or {}).get('first_issue'))
        pending=c.execute("SELECT MIN(decided_at) FROM lab_decisions WHERE experiment_id=? AND status='pending'",(experiment['id'],)).fetchone()[0]
        result=monthly_report(internal,_load(experiment['stats_json']),daily,now=now,observed_at=observed,
                              cutoff_at=cutoff,first_observed_at=first_observed,pending_since=pending)
        result['snapshots']=snapshots_for_experiment(c,experiment['id'])
        if internal.get('staking_policy'):
            result['staking']=RuleLabStore._experiment(c,experiment)['staking']
        return result

    def worker_status(self,*,now):
        with self._connect() as c:
            row=c.execute("SELECT value_json FROM lab_runtime WHERE key='worker'").fetchone()
        if not row:
            return dict(state='starting',heartbeat_at=None,message='等待模拟进程启动',last_tick_ms=None,processed_issues=0)
        value=_load(row[0])
        if (_time(now)-_time(value['heartbeat_at'])).total_seconds()>60:
            value.update(state='stale',message='模拟进程超过60秒未更新')
        return value

    def set_worker_status(self,payload,*,now):
        value=dict(state=payload.get('state','idle'),heartbeat_at=now,message=str(payload.get('message',''))[:300],
                   last_tick_ms=payload.get('last_tick_ms'),processed_issues=int(payload.get('processed_issues',0)))
        if payload.get('capture') is not None:
            value['capture']=payload['capture']
        value['maintenance_pending']=bool(payload.get('maintenance_pending'))
        with self._connect(write=True) as c:
            c.execute("INSERT INTO lab_runtime(key,value_json) VALUES('worker',?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",(_dump(value),))

    @staticmethod
    def _internal_batch(row):
        result=dict(row)
        result['cursor']=_load(result.pop('cursor_json'))
        result['skip_counts']=_load(result.pop('skip_counts_json'))
        result['risk_policy']=_load(result.pop('risk_policy_json'))
        funding=_load(result.pop('staking_policy_json','{}'))
        if funding:result['staking_policy']=funding
        return result

    def list_work_batches(self):
        with self._connect() as c:
            rows=c.execute("SELECT * FROM lab_batches WHERE status='running' ORDER BY CASE mode WHEN 'live' THEN 0 ELSE 1 END,id LIMIT 100").fetchall()
            rows+=c.execute("""SELECT b.* FROM lab_batches b WHERE status NOT IN ('deleting','running') AND EXISTS(
                SELECT 1 FROM lab_experiments e JOIN lab_decisions d ON d.experiment_id=e.id
                WHERE e.batch_id=b.id AND d.status='pending') ORDER BY b.id LIMIT 20""").fetchall()
            from pc28touzhu.services.rule_lab_series import work_context
            result=[]
            for row in rows:
                item=self._internal_batch(row);context=work_context(c,row)
                if context:item['continuation']=context
                result.append(item)
            return result

    def _work_batch(self,c,batch):
        internal=self._internal_batch(batch)
        study=c.execute('''SELECT s.id,s.cutoff_issue,s.cutoff_at FROM lab_studies s JOIN lab_study_batches b
            ON b.study_id=s.id WHERE b.batch_id=?''',(batch['id'],)).fetchone()
        internal['study']=dict(study) if study else None
        from pc28touzhu.services.rule_lab_series import work_context
        context=work_context(c,batch)
        if context:
            internal['continuation']=context
            internal['end_date']=context['effective_end_date']
            if internal['study']:
                internal['study'].update(cutoff_issue=context['cutoff_issue'],cutoff_at=context['cutoff_at'])
        if not context:
            from pc28touzhu.services.rule_lab_history import work_context as history_context
            history=history_context(c,batch)
            if history:internal['history_input']=history
        return internal

    def get_work_batch(self,batch_id):
        """Fresh control/clock metadata without decoding every experiment."""
        with self._connect() as c:
            batch=c.execute('SELECT * FROM lab_batches WHERE id=?',(batch_id,)).fetchone()
            if batch is None:raise RuleLabError('not_found','实验批次不存在',404)
            return self._work_batch(c,batch)

    def get_work_item(self,batch_id,*,config_cache=None,runtime_cache=None,experiment_ids=None):
        with self._connect() as c:
            batch=c.execute('SELECT * FROM lab_batches WHERE id=?',(batch_id,)).fetchone()
            if batch is None:
                raise RuleLabError('not_found','实验批次不存在',404)
            experiments=[]
            if experiment_ids is not None:
                selected=sorted(set(experiment_ids))
                if selected:
                    marks=','.join('?' for _ in selected)
                    query='''SELECT id,batch_id,name,condition_json,settlement_snapshot_json,settlement_rule_id,
                        risk_runtime_json,staking_runtime_json FROM lab_experiments
                        WHERE batch_id=? AND id IN ('''+marks+') ORDER BY id LIMIT 100'
                    rows=c.execute(query,[batch_id]+selected)
                else:
                    rows=()
                funded=bool(_load(batch['staking_policy_json']))
                for row in rows:
                    key=(batch_id,row['id'])
                    signature=(row['name'],row['condition_json'],row['settlement_snapshot_json'],row['settlement_rule_id'])
                    cached=config_cache.get(key) if config_cache is not None else None
                    if cached is None or cached[0]!=signature:
                        definition=dict(id=row['id'],batch_id=row['batch_id'],name=row['name'],
                            condition=_load(row['condition_json']),settlement_snapshot=_load(row['settlement_snapshot_json']),
                            settlement_rule_id=row['settlement_rule_id'])
                        cached=(signature,definition)
                        if config_cache is not None:config_cache[key]=cached
                    runtime_signature=(row['risk_runtime_json'],row['staking_runtime_json'] if funded else None)
                    cached_runtime=runtime_cache.get(key) if runtime_cache is not None else None
                    if cached_runtime is None or cached_runtime[0]!=runtime_signature:
                        risk_runtime={**empty_risk_runtime(),**_load(row['risk_runtime_json'])}
                        staking_runtime=_load(row['staking_runtime_json']) if funded else None
                        cached_runtime=(runtime_signature,risk_runtime,staking_runtime)
                        if runtime_cache is not None:runtime_cache[key]=cached_runtime
                    experiment=dict(cached[1],risk_runtime=cached_runtime[1])
                    if funded:experiment['staking_runtime']=cached_runtime[2]
                    experiments.append(experiment)
                return dict(batch=self._work_batch(c,batch),experiments=experiments)
            if config_cache is not None:
                rows=c.execute('''SELECT id,batch_id,name,condition_json,settlement_snapshot_json,settlement_rule_id,
                    risk_runtime_json,staking_runtime_json FROM lab_experiments WHERE batch_id=? ORDER BY id LIMIT 100''',
                    (batch_id,))
                funded=bool(_load(batch['staking_policy_json']))
                for row in rows:
                    key=(batch_id,row['id'])
                    signature=(row['name'],row['condition_json'],row['settlement_snapshot_json'],row['settlement_rule_id'])
                    cached=config_cache.get(key)
                    if cached is None or cached[0]!=signature:
                        definition=dict(id=row['id'],batch_id=row['batch_id'],name=row['name'],
                            condition=_load(row['condition_json']),settlement_snapshot=_load(row['settlement_snapshot_json']),
                            settlement_rule_id=row['settlement_rule_id'])
                        config_cache[key]=(signature,definition)
                    experiment=dict(config_cache[key][1])
                    runtime_signature=(row['risk_runtime_json'],row['staking_runtime_json'] if funded else None)
                    cached_runtime=runtime_cache.get(key) if runtime_cache is not None else None
                    if cached_runtime is None or cached_runtime[0]!=runtime_signature:
                        risk_runtime={**empty_risk_runtime(),**_load(row['risk_runtime_json'])}
                        staking_runtime=_load(row['staking_runtime_json']) if funded else None
                        if runtime_cache is not None:
                            runtime_cache[key]=(runtime_signature,risk_runtime,staking_runtime)
                    else:
                        risk_runtime,staking_runtime=cached_runtime[1],cached_runtime[2]
                    experiment['risk_runtime']=risk_runtime
                    if funded:
                        experiment['staking_runtime']=staking_runtime
                    experiments.append(experiment)
                return dict(batch=self._work_batch(c,batch),experiments=experiments)
            for row in c.execute('SELECT * FROM lab_experiments WHERE batch_id=? ORDER BY id LIMIT 100',(batch_id,)):
                experiments.append(dict(id=row['id'],batch_id=row['batch_id'],name=row['name'],condition=_load(row['condition_json']),
                    settlement_snapshot=_load(row['settlement_snapshot_json']),settlement_rule_id=row['settlement_rule_id'],stats=_load(row['stats_json']),
                    risk_runtime={**empty_risk_runtime(),**_load(row['risk_runtime_json'])}))
                if _load(batch['staking_policy_json']):experiments[-1]['staking_runtime']=_load(row['staking_runtime_json'])
            return dict(batch=self._work_batch(c,batch),experiments=experiments)

    def input_evidence(self,predictor_id,issue_no,*,include_timing=False):
        """Minimal actual cached values used by replay; no observation timestamps."""
        with self._connect() as c:
            d=c.execute('SELECT issue_no,open_at,source_created_at,triplet_json,input_hash,conflict FROM lab_draws WHERE issue_no=?',(str(issue_no),)).fetchone()
            fields=',external_fetched_at,timing_conflict' if include_timing else ''
            p=c.execute('''SELECT predictor_id,issue_no,created_at,settled_at,status,big_small,odd_even,combo,input_hash,conflict'''+fields+'''
                FROM lab_predictions WHERE predictor_id=? AND issue_no=?''',(predictor_id,str(issue_no))).fetchone()
            return dict(draw=dict(d) if d else None,prediction=dict(p) if p else None)

    def get_history(self,predictor_id,*,before_issue,limit=100,include_timing=False):
        with self._connect() as c:
            rows=c.execute('''SELECT d.*,p.created_at AS prediction_created_at,p.settled_at AS prediction_settled_at,
                p.big_small,p.odd_even,p.combo,p.external_fetched_at,p.timing_conflict,p.conflict AS prediction_conflict FROM lab_draws d
                LEFT JOIN lab_predictions p ON p.predictor_id=? AND p.issue_no=d.issue_no
                WHERE d.issue_key<? ORDER BY d.issue_key DESC LIMIT ?''',(predictor_id,_issue(before_issue),max(1,min(100,int(limit))))).fetchall()
            return [dict(issue_no=r['issue_no'],open_at=r['open_at'],draw_available_at=r['source_created_at'],triplet=_load(r['triplet_json']),
                         prediction_created_at=r['prediction_created_at'],prediction_settled_at=r['prediction_settled_at'],
                         prediction_values={k:r[k] for k in ('big_small','odd_even','combo')},
                         draw_conflict=bool(r['conflict']),prediction_conflict=bool(r['prediction_conflict']),
                         conflict=bool(r['conflict'] or r['prediction_conflict']),
                         **(dict(prediction_external_fetched_at=r['external_fetched_at'],prediction_timing_conflict=bool(r['timing_conflict'])) if include_timing else {}))
                    for r in reversed(rows)]

    def get_pending_decisions(self,batch_id,*,limit=200):
        with self._connect() as c:
            rows=c.execute('''SELECT d.* FROM lab_decisions d JOIN lab_experiments e ON e.id=d.experiment_id
                WHERE e.batch_id=? AND d.status='pending' ORDER BY d.issue_key,d.id LIMIT ?''',(batch_id,max(1,min(200,int(limit))))).fetchall()
            return [{**dict(r),'condition_value':_load(r['condition_value_json']),
                     'staking_context':_load(r['staking_context_json'])} for r in rows]

    @staticmethod
    def _cache(c,draws,predictions):
        for row in draws:
            issue=_issue(row['issue_no'])
            c.execute('''INSERT INTO lab_draws(issue_no,issue_key,source_id,open_at,source_created_at,observed_at,triplet_json,input_hash)
                VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(issue_no) DO UPDATE SET conflict=CASE WHEN lab_draws.input_hash!=excluded.input_hash
                THEN 1 ELSE lab_draws.conflict END''',(str(row['issue_no']),issue,row.get('source_id'),row['open_at'],row['source_created_at'],
                row['observed_at'],_dump(row['triplet']),row['input_hash']))
        for row in predictions:
            c.execute('''INSERT INTO lab_predictions(predictor_id,issue_no,issue_key,source_id,created_at,settled_at,observed_at,status,
                big_small,odd_even,combo,input_hash,external_fetched_at,timing_conflict) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(predictor_id,issue_no) DO UPDATE SET
                conflict=CASE WHEN lab_predictions.input_hash!=excluded.input_hash THEN 1 ELSE lab_predictions.conflict END,
                status=CASE WHEN lab_predictions.input_hash=excluded.input_hash AND lab_predictions.status='pending'
                    THEN excluded.status ELSE lab_predictions.status END,
                settled_at=CASE WHEN lab_predictions.input_hash=excluded.input_hash THEN COALESCE(lab_predictions.settled_at,excluded.settled_at)
                    ELSE lab_predictions.settled_at END,
                external_fetched_at=COALESCE(lab_predictions.external_fetched_at,excluded.external_fetched_at),
                timing_conflict=CASE WHEN excluded.timing_conflict=1 OR (lab_predictions.external_fetched_at IS NOT NULL
                    AND excluded.external_fetched_at IS NOT NULL AND lab_predictions.external_fetched_at!=excluded.external_fetched_at)
                    THEN 1 ELSE lab_predictions.timing_conflict END''',(row['predictor_id'],str(row['issue_no']),_issue(row['issue_no']),row.get('source_id'),
                    row['created_at'],row.get('settled_at'),row['observed_at'],row['status'],row.get('big_small'),row.get('odd_even'),row.get('combo'),row['input_hash'],
                    row.get('external_fetched_at'),int(bool(row.get('timing_invalid') or row.get('timing_conflict')))))

    @staticmethod
    def _daily(c,experiment_id,day,*,trade_issue=None,**counts):
        columns=('settled_count','hit_count','refund_count','miss_count','direction_hit_count','stake_cents','net_cents','trigger_count','skipped_count')
        values=[counts.get(k,0) for k in columns]
        updates=[k+'=lab_daily.'+k+'+excluded.'+k for k in columns]
        if trade_issue is not None:
            # SQLite evaluates every RHS against the day before this settlement.
            net=counts['net_cents']
            columns+=('trade_count','trade_peak','trade_trough','trade_drawdown','first_trade_issue','last_trade_issue')
            values.extend([1,max(0,net),min(0,net),max(0,-net),trade_issue,trade_issue])
            closing='(lab_daily.net_cents + excluded.net_cents)'
            updates.extend(['trade_count=lab_daily.trade_count+1',
                            'trade_peak=MAX(lab_daily.trade_peak,'+closing+')',
                            'trade_trough=MIN(lab_daily.trade_trough,'+closing+')',
                            'trade_drawdown=MAX(lab_daily.trade_drawdown,lab_daily.trade_peak-'+closing+')',
                            'first_trade_issue=COALESCE(lab_daily.first_trade_issue,excluded.first_trade_issue)',
                            'last_trade_issue=excluded.last_trade_issue'])
        c.execute('INSERT INTO lab_daily(experiment_id,stat_date,'+','.join(columns)+') VALUES('+','.join('?' for _ in range(2+len(columns)))+') '
                  'ON CONFLICT(experiment_id,stat_date) DO UPDATE SET '+','.join(updates),
                  [experiment_id,day]+values)

    def observation_experiment_ids(self,batch_id):
        from pc28touzhu.services.execution_observation import _remember_failure,CAPTURE_SQL,log_failure
        try:
            with self._connect() as c:
                return {r[0] for r in c.execute("SELECT experiment_id FROM execution_observation_sessions WHERE side='lab' AND batch_id=? AND "+CAPTURE_SQL,(batch_id,))}
        except RuleLabError as exc:
            log_failure(exc,'lab_observation_probe')
            _remember_failure()
            return set()

    def record_observation_candidates(self,batch_id,candidates,*,now):
        if not candidates:return
        from pc28touzhu.services.execution_observation import record_lab_candidates,_remember_failure,log_failure
        try:
            with self._connect(write=True) as c:record_lab_candidates(c,batch_id,candidates,now=now)
        except RuleLabError as exc:
            log_failure(exc,'lab_candidate_transaction')
            _remember_failure()

    def observation_maintenance(self,*,now):
        from pc28touzhu.services.execution_observation import maintenance,log_failure
        try:
            with self._connect() as c:
                if not c.execute('SELECT 1 FROM execution_observation_sessions LIMIT 1').fetchone():return None
            with self._connect(write=True) as c:return maintenance(c,now=now)
        except RuleLabError as exc:
            log_failure(exc,'lab_maintenance_transaction')
            return None

    def commit_step(self,batch_id,expected_revision,*,cursor,now,draws=(),predictions=(),decisions=(),outcomes=(),progress=None,tail_settlement=None,observations=()):
        if len(draws)>200 or len(predictions)>200 or len(decisions)>20000 or len(outcomes)>20000:
            raise ValueError('单次处理超过批量限制')
        progress=dict(progress or {})
        permitted={'phase','processed_issues_delta','total_issues','skip_counts_delta','status','error'}
        if set(progress)-permitted or progress.get('status') not in {None,'completed','error','resource_paused'}:
            raise ValueError('无效的进度更新')
        result=dict(committed=False,reason='',inserted_decisions=0,settled=0,skipped=0)
        with self._connect(write=True,reserve=bool(outcomes and not decisions and not predictions)) as c:
            batch=c.execute('SELECT * FROM lab_batches WHERE id=?',(batch_id,)).fetchone()
            if batch is None:
                raise RuleLabError('not_found','实验批次不存在',404)
            if batch['revision']!=expected_revision:
                return {**result,'reason':'stale_revision'}
            if batch['status']=='deleting':
                return {**result,'reason':'batch_deleting'}
            from pc28touzhu.services.execution_observation import record_lab_candidates,record_lab_admission,record_lab_settlement,has_observation as observation_probe
            has_observation=observation_probe(c,side='lab',batch_id=batch_id)
            if tail_settlement is not None:
                from pc28touzhu.services.rule_lab_tail import settlement_plan
                if batch['status']!='running' or settlement_plan(c,batch)!=tail_settlement:
                    return {**result,'reason':'tail_frontier_changed'}
                if decisions or predictions or progress:
                    raise ValueError('段末补结不能新增决策或改变计算进度')
                bound=_time(tail_settlement['available_at'])
                by_issue={str(d['issue_no']):d for d in draws}
                for outcome in outcomes:
                    draw=by_issue.get(str(outcome['issue_no']))
                    if draw is None or max(_time(draw['open_at']),_time(draw['source_created_at']))>bound:
                        raise ValueError('段末结算超出安全时间边界')
            old_cursor=_load(batch['cursor_json'])
            old_watermark=_issue(old_cursor['last_issue_no']) if old_cursor.get('last_issue_no') else 0
            new_watermark=_issue(cursor['last_issue_no']) if cursor.get('last_issue_no') else old_watermark
            if new_watermark<old_watermark or (old_watermark and not cursor.get('last_issue_no')):
                return {**result,'reason':'cursor_regression'}
            if decisions and batch['status']!='running':
                return {**result,'reason':'batch_not_running'}
            reserve_only = False
            if outcomes and not decisions and not predictions:
                outcome_keys = {(o['experiment_id'],str(o['issue_no'])) for o in outcomes}
                draw_issues={str(draw['issue_no']) for draw in draws}
                if outcome_keys and draw_issues.issubset({issue for _,issue in outcome_keys}):
                    marks=','.join('(?,?)' for _ in outcome_keys)
                    params=[batch_id]
                    for experiment_id,issue in sorted(outcome_keys):params.extend((experiment_id,issue))
                    pending_count=c.execute('''SELECT COUNT(*) FROM lab_decisions d JOIN lab_experiments e
                        ON e.id=d.experiment_id WHERE e.batch_id=? AND d.status='pending'
                        AND (d.experiment_id,d.issue_no) IN ('''+marks+')',params).fetchone()[0]
                    reserve_only=pending_count==len(outcome_keys)
            if (decisions or draws or predictions) and not reserve_only:
                self._require_space()
            from pc28touzhu.services.rule_lab_series import validate_step_inputs
            session=getattr(self._worker_local,'session',None)
            checkpoint_cache=session['continuation_warm_inputs'] if session is not None else None
            continuous=validate_step_inputs(c,batch,draws,predictions,decisions,outcomes,
                checkpoint_cache=checkpoint_cache)
            from pc28touzhu.services.rule_lab_history import validate_step_inputs as validate_history_inputs
            frozen_inputs=continuous or validate_history_inputs(c,batch,draws,predictions,decisions,outcomes)
            if not frozen_inputs:self._cache(c,draws,predictions)
            if observations:record_lab_candidates(c,batch_id,observations,now=now)
            experiment_ids={item['experiment_id'] for item in decisions}
            experiment_ids.update(item['experiment_id'] for item in outcomes)
            experiments={}
            if experiment_ids:
                requested_ids=sorted(experiment_ids)
                marks=','.join('?' for _ in requested_ids)
                experiments={r['id']:dict(r) for r in c.execute(
                    'SELECT * FROM lab_experiments WHERE batch_id=? AND id IN ('+marks+')',
                    [batch_id]+requested_ids)}
                missing_decisions={item['experiment_id'] for item in decisions}-experiments.keys()
                if missing_decisions:raise ValueError('决策与实验不一致')
                missing_outcomes={item['experiment_id'] for item in outcomes}-experiments.keys()
                if missing_outcomes:raise ValueError('结算与实验不一致')
            stats={eid:_load(experiments[eid]['stats_json']) for eid in experiments}
            policy=_load(batch['risk_policy_json']) if experiment_ids else {}
            execution_v2=contract_version(policy)==2
            funding=_load(batch['staking_policy_json']) if experiment_ids else {}
            funds={eid:_load(experiments[eid]['staking_runtime_json']) for eid in experiments} if funding else {}
            from pc28touzhu.domain.rule_lab_entry import uses_entry_timing, validate_decision_timing
            timed_entry=uses_entry_timing(funding)
            if funding:
                from pc28touzhu.domain.rule_lab_staking import admit_staking,settle_stake,close_staking_round
            round_mode=policy.get('mode')=='round'
            pending_counts={}
            if decisions and (funding or round_mode or execution_v2):
                decision_ids=sorted({decision['experiment_id'] for decision in decisions})
                marks=','.join('?' for _ in decision_ids)
                pending_counts={row['experiment_id']:row['n'] for row in c.execute(
                    "SELECT experiment_id,COUNT(*) AS n FROM lab_decisions WHERE status='pending' AND experiment_id IN ("+
                    marks+") GROUP BY experiment_id",decision_ids)}
            risk_day_cache={}
            if round_mode and experiment_ids:
                risk_day_pairs=set()
                for decision in decisions:
                    stat_date=decision.get('risk_date') or _day(decision.get('target_open_at') or decision['decided_at'])
                    risk_day_pairs.add((decision['experiment_id'],stat_date))
                risk_day_pairs.update((outcome['experiment_id'],_day(outcome['settled_at'])) for outcome in outcomes
                    if outcome.get('status')=='settled')
                experiment_marks=','.join('?' for _ in sorted(experiment_ids))
                experiment_params=sorted(experiment_ids)
                for stat_date in sorted({day for _,day in risk_day_pairs}):
                    rows=c.execute('SELECT experiment_id,state_json FROM lab_risk_days WHERE stat_date=? AND experiment_id IN ('+
                        experiment_marks+')',[stat_date]+experiment_params)
                    for row in rows:risk_day_cache[(row['experiment_id'],stat_date)]=_load(row['state_json'])

            def risk_day(experiment_id,stat_date):
                value=risk_day_cache.get((experiment_id,stat_date))
                return dict(value) if value is not None else empty_risk_day(stat_date)

            runtimes={eid:{**empty_risk_runtime(),**_load(e['risk_runtime_json'])} for eid,e in experiments.items()}
            if round_mode and len({str(d['issue_no']) for d in decisions})>1:
                raise ValueError('按轮模式必须逐期准入并结算，不能批量提前冻结多期')
            dirty=set()
            input_conflict_outcomes=[]
            applied_outcomes=[]
            for decision in sorted(decisions,key=lambda d:(_issue(d['issue_no']),d['experiment_id'])):
                eid=decision['experiment_id']; issue=_issue(decision['issue_no'])
                if eid not in experiments or (not funding and decision['stake_cents']!=batch['stake_cents']) or decision['decision_mode']!=batch['mode']:
                    raise ValueError('决策与实验不一致')
                if issue<=max(old_watermark,experiments[eid]['last_decided_issue']):
                    continue
                if execution_v2:
                    admission=resolve_execution_dates(policy,decision_at=decision['decided_at'])['admission_day']
                    if decision.get('risk_date')!=admission:
                        raise ValueError('新版风险准入日期必须等于决策日期')
                    if pending_counts.get(eid,0):
                        result['risk_blocked']=result.get('risk_blocked',0)+1
                        if has_observation:record_lab_admission(c,batch=batch,decision=decision,accepted=False,
                            reason='risk_scope_pending_settlement',now=now)
                        continue
                conflict=False if frozen_inputs else c.execute('''SELECT COALESCE((SELECT conflict FROM lab_predictions WHERE predictor_id=? AND issue_no=?),0)
                    OR COALESCE((SELECT conflict FROM lab_draws WHERE issue_no=?),0)''',
                    (batch['predictor_id'],str(decision['issue_no']),str(decision['issue_no']))).fetchone()[0]
                if timed_entry and not frozen_inputs:
                    conflict=conflict or c.execute('SELECT COALESCE((SELECT timing_conflict FROM lab_predictions WHERE predictor_id=? AND issue_no=?),0)',
                        (batch['predictor_id'],str(decision['issue_no']))).fetchone()[0]
                    if not conflict:
                        from pc28touzhu.domain.rule_lab_group import validate_decision_input
                        source=c.execute('SELECT * FROM lab_predictions WHERE predictor_id=? AND issue_no=?',
                            (batch['predictor_id'],str(decision['issue_no']))).fetchone()
                        frozen=dict(source) if source else None
                        if batch['metric']=='kill_group':validate_decision_input(decision,frozen)
                        else:
                            validate_decision_timing(decision,frozen)
                            if frozen.get(batch['metric'])!=decision['bet_value']:
                                raise ValueError('下注方向与冻结预测不一致')
                round_no=None;risk_date=decision.get('risk_date') if execution_v2 else None;staking_context={}
                if funding and conflict:
                    if has_observation:record_lab_admission(c,batch=batch,decision=decision,accepted=False,reason='input_conflict',now=now)
                    continue  # 冲突输入未成为有效下注，不冻结任何资金。
                if round_mode and not conflict:
                    risk_date=decision.get('risk_date') or _day(decision.get('target_open_at') or decision['decided_at'])
                    if not isinstance(risk_date,str) or datetime.strptime(risk_date,'%Y-%m-%d').date().isoformat()!=risk_date:
                        raise ValueError('风险日期无效')
                    pending_count=pending_counts.get(eid,0)
                    if funding:
                        if timed_entry and decision.get('entry_event') is None:
                            raise ValueError('决策缺少可用时刻与开轮依据')
                        admitted=admit_staking(funding,funds[eid],policy,runtimes[eid],risk_day(eid,risk_date),
                            decision,base_stake_cents=batch['stake_cents'],pending_count=pending_count)
                        funds[eid]=admitted['runtime'];runtimes[eid]=admitted['risk_runtime'];dirty.add(eid)
                        if admitted['closed_round']:self._save_round(c,eid,admitted['closed_round'],now)
                        staking_context=admitted['context']
                    else:
                        admitted=admit_risk(policy,runtimes[eid],risk_day(eid,risk_date),issue_no=str(issue),
                            at=decision['decided_at'],matched=decision.get('condition_matched') is True,pending_count=pending_count)
                        if admitted['allowed']:runtimes[eid]=admitted['runtime']
                    if not admitted['allowed']:
                        result['risk_blocked']=result.get('risk_blocked',0)+1
                        if has_observation:record_lab_admission(c,batch=batch,decision=decision,accepted=False,
                            reason=admitted.get('reason') or 'risk_blocked',now=now,day=admitted.get('day'),funds=funds.get(eid))
                        continue
                    round_no=runtimes[eid]['active_round']['round_no']
                    self._save_risk_day(c,eid,admitted['day'])
                    risk_day_cache[(eid,risk_date)]=admitted['day']
                    self._save_round(c,eid,runtimes[eid]['active_round'],now)
                cur=c.execute('''INSERT OR IGNORE INTO lab_decisions(experiment_id,issue_no,issue_key,bet_value,stake_cents,
                    decided_at,decision_mode,feature_issue_no,condition_value_json,round_no,risk_date,staking_context_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''',
                    (eid,str(decision['issue_no']),issue,decision['bet_value'],decision['stake_cents'],decision['decided_at'],decision['decision_mode'],
                     decision.get('feature_issue_no'),_dump(decision.get('condition_value')),round_no,risk_date,_dump(staking_context)))
                if cur.rowcount:
                    if has_observation:record_lab_admission(c,batch=batch,decision=decision,accepted=True,reason='execution_admitted',now=now,
                        day=risk_day_cache.get((eid,risk_date)),funds=funds.get(eid))
                    stats[eid]['trigger_count']+=1; dirty.add(eid);result['inserted_decisions']+=1
                    experiments[eid]['last_decided_issue']=issue
                    c.execute('UPDATE lab_experiments SET last_decided_issue=? WHERE id=?',(issue,eid))
                    self._daily(c,eid,_day(decision['decided_at']),trigger_count=1)
                    if funding or round_mode or execution_v2:pending_counts[eid]=pending_counts.get(eid,0)+1
                    if conflict:
                        input_conflict_outcomes.append(dict(experiment_id=eid,issue_no=decision['issue_no'],status='skipped',
                            settled_at=now,result_type=None,net_cents=None,direction_hit=False,refund_reason='',skip_reason='input_conflict'))
            for outcome in sorted(input_conflict_outcomes+list(outcomes),key=lambda o:(_issue(o['issue_no']),o['experiment_id'])):
                closed=None
                eid=outcome['experiment_id'];issue=_issue(outcome['issue_no'])
                if eid not in experiments or outcome.get('status') not in {'settled','skipped'}:
                    raise ValueError('结算与实验不一致')
                pending=c.execute("SELECT * FROM lab_decisions WHERE experiment_id=? AND issue_no=? AND status='pending'",(eid,str(outcome['issue_no']))).fetchone()
                if pending is None:
                    continue
                earlier_pending=c.execute("SELECT 1 FROM lab_decisions WHERE experiment_id=? AND status='pending' AND issue_key<? LIMIT 1",(eid,issue)).fetchone()
                if earlier_pending:
                    # Preserve chronological equity/drawdown, including across separate worker ticks.
                    continue
                if outcome['status']=='settled':
                    if execution_v2:
                        dates=resolve_execution_dates(policy,decision_at=pending['decided_at'],
                            draw_open_at=outcome.get('draw_open_at'),result_available_at=outcome.get('available_at'),
                            processed_at=outcome.get('processed_at') or now)
                        if dates['reason']:continue
                        if _day(outcome['settled_at'])!=dates['accounting_day']:
                            raise ValueError('新版实验结算日期必须等于开奖日期')
                    draw=None if frozen_inputs else c.execute('SELECT conflict FROM lab_draws WHERE issue_no=?',(str(outcome['issue_no']),)).fetchone()
                    if draw and draw['conflict']:
                        progress.update(status='error',error='开奖输入冲突，待核对后恢复；已冻结决策仍保留')
                        continue
                    if issue<experiments[eid]['last_settled_issue']:
                        raise ValueError('结算必须按期号顺序处理')
                    if funding:
                        funded_outcome=settle_stake(funding,funds[eid],_load(pending['staking_context_json']),outcome)
                        funds[eid]=funded_outcome['runtime']
                    stats[eid]=apply_outcome(stats[eid],outcome,stake_cents=pending['stake_cents'])
                    c.execute('UPDATE lab_experiments SET last_settled_issue=? WHERE id=?',(issue,eid))
                    experiments[eid]['last_settled_issue']=issue
                    counts=dict(settled_count=1,stake_cents=pending['stake_cents'],net_cents=outcome['net_cents'],direction_hit_count=int(bool(outcome.get('direction_hit'))))
                    counts[outcome['result_type']+'_count']=1
                    self._daily(c,eid,_day(outcome['settled_at']),trade_issue=issue,**counts)
                    result['settled']+=1
                else:
                    if outcome.get('result_type') is not None or outcome.get('net_cents') is not None:
                        raise ValueError('跳过的决策不能记收益')
                    if funding:
                        funded_outcome=settle_stake(funding,funds[eid],_load(pending['staking_context_json']),outcome)
                        funds[eid]=funded_outcome['runtime']
                    stats[eid]['skipped_count']+=1;result['skipped']+=1
                    self._daily(c,eid,_day(outcome['settled_at']),skipped_count=1)
                if round_mode and pending['round_no'] is not None:
                    active=runtimes[eid]['active_round']
                    if not active or active['round_no']!=pending['round_no']:
                        raise ValueError('模拟轮次与待结算决策不一致')
                    stat_date=_day(outcome['settled_at'])
                    settled_risk=settle_risk(policy,runtimes[eid],risk_day(eid,stat_date),outcome)
                    runtimes[eid]=settled_risk['runtime']
                    closed=settled_risk['closed_round']
                    if funding and not closed and funded_outcome['strategy_close_reason']:
                        closure=close_risk_round(runtimes[eid],reason=funded_outcome['strategy_close_reason'],
                            at=outcome['settled_at'],issue_no=outcome['issue_no'])
                        runtimes[eid]=closure['runtime'];closed=closure['closed_round']
                    if funding and closed:
                        funds[eid]=close_staking_round(funding,funds[eid],round_summary=closed,reason=closed['stop_reason'],
                            issue_no=outcome['issue_no'],stat_date=_day(outcome['settled_at']),action=funded_outcome['after_close_action'])
                    self._save_risk_day(c,eid,settled_risk['day'])
                    risk_day_cache[(eid,stat_date)]=settled_risk['day']
                    self._save_round(c,eid,closed or runtimes[eid]['active_round'],now)
                dirty.add(eid)
                if has_observation:record_lab_settlement(c,batch=batch,pending=pending,outcome=outcome,now=now,
                    day=risk_day_cache.get((eid,_day(outcome['settled_at']))),funds=funds.get(eid),closed=closed)
                # Persist results and remove their pending input in the same
                # transaction. Last-decided/settled watermarks survive deletion.
                c.execute('DELETE FROM lab_decisions WHERE id=?',(pending['id'],))
                applied_outcomes.append(outcome)
            for eid in dirty:
                c.execute('UPDATE lab_experiments SET stats_json=?,risk_runtime_json=? WHERE id=?',(_dump(stats[eid]),_dump(runtimes[eid]),eid))
                if funding:c.execute('UPDATE lab_experiments SET staking_runtime_json=? WHERE id=?',(_dump(funds[eid]),eid))
            if cursor.get('evidence') is not None:
                conflict=bool(input_conflict_outcomes) or any(r.get('conflict') for r in draws) or progress.get('status')=='error'
                if conflict:cursor={**cursor,'evidence':{**cursor['evidence'],'conflict':True}}
            skips=_load(batch['skip_counts_json'])
            for key,value in progress.get('skip_counts_delta',{}).items():
                if type(value) is not int or value<0:
                    raise ValueError('跳过计数无效')
                skips[key]=skips.get(key,0)+value
            delta=progress.get('processed_issues_delta',0)
            if type(delta) is not int or delta<0:
                raise ValueError('处理期数无效')
            from pc28touzhu.services.rule_lab_retention import update_frontier
            cursor=update_frontier(c,batch,cursor,draws=draws,outcomes=applied_outcomes)
            c.execute('''UPDATE lab_batches SET revision=revision+1,cursor_json=?,updated_at=?,processed_issues=processed_issues+?,
                total_issues=?,skip_counts_json=?,phase=?,status=?,error=? WHERE id=?''',
                (_dump(cursor),now,delta,progress.get('total_issues',batch['total_issues']),_dump(skips),progress.get('phase',batch['phase']),
                 progress.get('status',batch['status']),str(progress.get('error',batch['error']))[:300],batch_id))
            return {**result,'committed':True}

    def prune(self,*,now,limit=500):
        """Legacy internal entrypoint uses the same bounded dependency policy."""
        return self.retention_maintenance(now=now,limit=max(1,min(500,int(limit))))

    def continuation_preview(self,user_id,owner_kind,owner_id,*,now):
        from pc28touzhu.services.rule_lab_series import continuation_preview
        return continuation_preview(self,user_id,owner_kind,owner_id,now=now)

    def set_continuation(self,user_id,owner_kind,owner_id,payload,*,now):
        from pc28touzhu.services.rule_lab_series import set_continuation
        return set_continuation(self,user_id,owner_kind,owner_id,payload,now=now)

    def request_append(self,user_id,owner_kind,owner_id,payload,*,now):
        from pc28touzhu.services.rule_lab_series import request_append
        return request_append(self,user_id,owner_kind,owner_id,payload,now=now)

    def list_segments(self,user_id,owner_kind,owner_id,*,limit=20,before_id=None):
        from pc28touzhu.services.rule_lab_series import list_segments
        return list_segments(self,user_id,owner_kind,owner_id,limit=limit,before_id=before_id)

    def input_coverage(self,user_id,owner_kind,owner_id):
        from pc28touzhu.services.rule_lab_series import input_coverage
        return input_coverage(self,user_id,owner_kind,owner_id)

    def capture_work_items(self,*,now,limit=10):
        from pc28touzhu.services.rule_lab_archive import capture_work_items,seed_cache_page
        with self._connect() as c:
            rows=c.execute('''SELECT DISTINCT s.stream_id FROM lab_series s JOIN lab_capture_streams t ON t.id=s.stream_id
                WHERE s.capture_enabled=1 AND t.seed_after_issue<t.seed_until_issue
                AND (t.next_poll_at IS NULL OR julianday(t.next_poll_at)<=julianday(?))
                ORDER BY t.updated_at,t.id LIMIT ?''',(now,max(1,min(10,limit)))).fetchall()
        if rows:
            with self._connect(write=True,reserve=True) as c:
                for row in rows:seed_cache_page(c,row['stream_id'],limit=200,now=now)
        return capture_work_items(self,now=now,limit=limit)

    def capture_status(self,*,now):
        from pc28touzhu.services.rule_lab_archive import capture_status
        return capture_status(self,now=now)

    def commit_capture(self,stream_id,expected_revision,*,draws,predictions,coverage,next_issue,now,highest_seen_issue=None,source_identity=None,poll_kind=None,has_more=False):
        from pc28touzhu.services.rule_lab_archive import commit_capture
        return commit_capture(self,stream_id,expected_revision,draws=draws,predictions=predictions,
            coverage=coverage,next_issue=next_issue,now=now,highest_seen_issue=highest_seen_issue,source_identity=source_identity,
            poll_kind=poll_kind,has_more=has_more)

    def reconcile_corrected_streams(self,source,stream_ids,**correction):
        from pc28touzhu.services.rule_lab_archive import reconcile_corrected_streams
        return reconcile_corrected_streams(self,source,stream_ids,**correction)

    def set_capture_error(self,stream_id,code,message,*,now,schedule_poll=False):
        state=code if code in ('archive_gap','storage_paused','source_unavailable') else 'storage_paused' if code=='storage_limit' else 'source_unavailable'
        with self._connect(write=True,reserve=True) as c:
            if schedule_poll:
                row=c.execute('SELECT poll_failures FROM lab_capture_streams WHERE id=?',(stream_id,)).fetchone()
                if row is None:return
                failures=min(row[0]+1,3)
                next_poll=(_time(now)+timedelta(seconds=15*2**(failures-1))).isoformat().replace('+00:00','Z')
                c.execute("UPDATE lab_capture_streams SET next_poll_at=?,poll_failures=?,poll_state='retry' WHERE id=?",
                          (next_poll,failures,stream_id))
            c.execute('UPDATE lab_capture_streams SET state=?,error=?,updated_at=? WHERE id=?',(state,str(message)[:300],now,stream_id))
            c.execute("INSERT INTO lab_runtime(key,value_json) VALUES('capture_last_stream',?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",(_dump(stream_id),))
            c.execute('UPDATE lab_series SET state=?,error=?,updated_at=? WHERE stream_id=?',(state,str(message)[:300],now,stream_id))

    def prepare_due_appends(self,*,now,limit=10):
        from pc28touzhu.services.rule_lab_series import prepare_due_appends
        return prepare_due_appends(self,now=now,limit=limit)

    def archive_source(self,batch_id):
        from pc28touzhu.services.rule_lab_series import archive_source
        return archive_source(self,batch_id)

    def complete_segment(self,batch_id,expected_revision,*,cursor,now):
        from pc28touzhu.services.rule_lab_series import complete_segment
        return complete_segment(self,batch_id,expected_revision,cursor=cursor,now=now)

    def tail_settlement_plan(self,batch_id):
        from pc28touzhu.services.rule_lab_tail import plan
        return plan(self,batch_id)

    def prepare_tail_settlement(self,user_id,owner_kind,owner_id,*,expected_revision,now):
        from pc28touzhu.services.rule_lab_tail import prepare
        return prepare(self,user_id,owner_kind,owner_id,expected_revision=expected_revision,now=now)

    def monthly_snapshots(self,user_id,batch_id,experiment_id):
        from pc28touzhu.services.rule_lab_series import monthly_snapshots
        return monthly_snapshots(self,user_id,batch_id,experiment_id)

    def create_archive_replay(self,user_id,batch_id,experiment_id,config,*,now):
        from pc28touzhu.services.rule_lab_series import create_archive_replay
        return create_archive_replay(self,user_id,batch_id,experiment_id,config,now=now)

    def maintain_archive(self,*,now,limit=200):
        return self.retention_maintenance(now=now,limit=max(1,min(500,int(limit))))

    def continuation_receipt(self,user_id,owner_kind,owner_id,payload,request_kind):
        from pc28touzhu.services.rule_lab_series import continuation_receipt
        return continuation_receipt(self,user_id,owner_kind,owner_id,payload,request_kind)

    def management_preview(self,user_id,owner_kind,owner_id,*,now):
        from pc28touzhu.services.rule_lab_management import management_preview
        return management_preview(self,user_id,owner_kind,owner_id,now=now)

    def management_receipt(self,user_id,owner_kind,owner_id,payload,action):
        from pc28touzhu.services.rule_lab_management import management_receipt
        return management_receipt(self,user_id,owner_kind,owner_id,payload,action)

    def rename_owner(self,user_id,owner_kind,owner_id,payload,*,now):
        from pc28touzhu.services.rule_lab_management import rename_owner
        return rename_owner(self,user_id,owner_kind,owner_id,payload,now=now)

    def edit_batch(self,user_id,batch_id,payload,*,predictor_name,experiments,now,request_payload=None):
        from pc28touzhu.services.rule_lab_management import edit_batch
        return edit_batch(self,user_id,batch_id,payload,predictor_name=predictor_name,experiments=experiments,now=now,request_payload=request_payload)

    def fork_batch(self,user_id,batch_id,payload,*,predictor_name,experiments,now,request_payload=None):
        from pc28touzhu.services.rule_lab_management import fork_batch
        return fork_batch(self,user_id,batch_id,payload,predictor_name=predictor_name,experiments=experiments,now=now,request_payload=request_payload)

    def delete_preview(self,user_id,owner_kind,owner_id,*,now):
        from pc28touzhu.services.rule_lab_management import delete_preview
        return delete_preview(self,user_id,owner_kind,owner_id,now=now)

    def request_delete(self,user_id,owner_kind,owner_id,payload,*,now):
        from pc28touzhu.services.rule_lab_management import request_delete
        return request_delete(self,user_id,owner_kind,owner_id,payload,now=now)

    def management_job(self,user_id,job_id):
        from pc28touzhu.services.rule_lab_management import management_job
        return management_job(self,user_id,job_id)

    def management_jobs(self,user_id,limit=20):
        from pc28touzhu.services.rule_lab_management import management_jobs
        return management_jobs(self,user_id,limit=limit)

    def request_reclaim(self,user_id,payload,*,now):
        from pc28touzhu.services.rule_lab_management import request_reclaim
        return request_reclaim(self,user_id,payload,now=now)

    def management_maintenance(self,*,now,limit=500,max_pages=256):
        from pc28touzhu.services.rule_lab_management import management_maintenance
        return management_maintenance(self,now=now,limit=limit,max_pages=max_pages)

    def retention_maintenance(self,*,now,limit=500):
        from pc28touzhu.services.rule_lab_retention import maintain
        return maintain(self,now=now,limit=limit)

    def replay_input_preview(self,user_id,batch_id,experiment_id,*,now):
        from pc28touzhu.services.rule_lab_retention import replay_input_preview
        return replay_input_preview(self,user_id,batch_id,experiment_id,now=now)

    def queue_eligibility(self,user_id,batch_id,configuration_hash):
        from pc28touzhu.services.rule_lab_management import queue_eligibility
        return queue_eligibility(self,user_id,batch_id,configuration_hash)

    def start_queued_batch(self,user_id,batch_id,configuration_hash,*,now):
        from pc28touzhu.services.rule_lab_management import start_queued_batch
        return start_queued_batch(self,user_id,batch_id,configuration_hash,now=now)
