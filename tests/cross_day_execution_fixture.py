"""Two actual engines against disposable source/platform/lab databases.

Only external performance fetching, the clock and network delivery are replaced.
No decision, stake, risk, or settlement implementation is mocked.
"""
import copy
import json
import os
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from tests.execution_runtime_fixture import ExecutionRuntimeFixture
from tests.test_rule_lab_source import SourceFixture, stamp, SHANGHAI
from pc28touzhu.domain.rule_lab import build_experiments_from_conditions, normalize_batch_payload
from pc28touzhu.domain.rule_lab_group import source_value
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore
from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule, run_auto_trigger_cycle
from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.services.pc28_auto_settlement_service import _resolve_pending_win_streak_cycles
from pc28touzhu.services.execution_parity_audit import digest, compare_traces

UTC=timezone.utc
PATTERN=[(2,4,6),(3,6,8),(1,4,8),(1,5,8),(2,2,2),(1,3,5),(3,6,8),(3,6,8)]


def reason(value):
    return {'profit_target_hit':'day_profit','loss_limit_hit':'day_loss',
            'daily_profit_target':'day_profit','daily_loss_limit':'day_loss',
            'daily_hit_rate_low':'day_hit_rate','hit_rate_below_threshold':'day_hit_rate'}.get(value,value or '')


def round_reason(value):
    return {'profit_target_hit':'round_profit_target','loss_limit_hit':'round_loss_limit',
            'route_round_profit_target':'round_profit_target','route_round_loss_limit':'round_loss_limit',
            'win_streak_target':'roll_target','balance_depleted':'roll_bust'}.get(value,value or '')


def base_record(issue,metric):
    return dict(issue_no=str(issue),metric=metric,bet_value=None,planned_legs=[],accepted=False,decision_at=None,feature_issue_no=None,
        stake_cents=0,admission_day='',accounting_day='',net_cents=None,stop_scope='',stop_reason='')


class TracedStore(RuleLabStore):
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.outcomes={}
        self.observations={}
        self.eid=None

    def commit_step(self,batch_id,expected_revision,**kwargs):
        result=super().commit_step(batch_id,expected_revision,**kwargs)
        if not result['committed'] or self.eid is None:return result
        outcomes=[o for o in kwargs.get('outcomes',()) if o['experiment_id']==self.eid]
        settled=[o for o in outcomes if o['status']=='settled']
        if settled:
            if result['settled']!=len(settled):
                raise AssertionError('Audit cannot treat an unapplied outcome as settled')
            with self._connect() as conn:
                for outcome in settled:
                    day=datetime.fromisoformat(outcome['draw_open_at'].replace('Z','+00:00')).astimezone(SHANGHAI).date().isoformat()
                    row=conn.execute('SELECT state_json FROM lab_risk_days WHERE experiment_id=? AND stat_date=?',(self.eid,day)).fetchone()
                    state=json.loads(row[0]) if row else {}
                    runtime=json.loads(conn.execute('SELECT risk_runtime_json FROM lab_experiments WHERE id=?',
                        (self.eid,)).fetchone()[0])
                    # Closed round detail is intentionally retired by the store;
                    # its committed runtime retains the exact last close cause.
                    round_stop=round_reason(runtime.get('last_stop_reason')) if not runtime.get('active_round') else ''
                    self.outcomes[outcome['issue_no']]=dict(outcome,accounting_day=day,
                        stop_reason=reason(state.get('stop_reason')) or round_stop,
                        stop_scope='day' if state.get('stop_reason') else 'round' if round_stop else '')
        observation=(kwargs.get('cursor') or {}).get('execution_opportunity')
        if observation:
            at=observation['at'];day=datetime.fromisoformat(at.replace('Z','+00:00')).astimezone(SHANGHAI).date().isoformat()
            with self._connect() as conn:
                row=conn.execute('SELECT state_json FROM lab_risk_days WHERE experiment_id=? AND stat_date=?',(self.eid,day)).fetchone()
                state=json.loads(row[0]) if row else {}
            self.observations[observation['issue_no']]=dict(at=at,day=day,stop_reason=reason(state.get('stop_reason')))
        return result


def dual_run(*,count=32,metric='big_small',mode='fixed',origin=None,delays=None,pattern=None,
             settlement='pc28_fullpay_netdisk_regular',page_size=200,restart=False,output=None,condition=None,
             chase_multiplier=None):
    fixture=ExecutionRuntimeFixture('runTest');fixture.setUp()
    try:
        f=fixture
        origin=origin or datetime(2026,12,2,15,55,tzinfo=UTC)
        pattern=pattern or PATTERN;delays=delays or {}
        risk=dict(version=1,mode='round',round=dict(enabled=True,profit_target=20,loss_limit=30),
            day=dict(enabled=True,profit_target=50,loss_limit=50),cooldown_issues=2)
        if chase_multiplier:
            risk.update(round=dict(enabled=False),day=dict(enabled=False),cooldown_issues=10,
                        execution_contract_version=2)
            f.promote(mode=mode,metric=metric,risk=risk,settlement=settlement,amount=1,
                      chase={'max_losses':3},max_steps=3,multiplier=chase_multiplier,cap_action='stop_round',
                      initial_capital=100,condition=condition)
        else:
            f.v2(mode=mode,metric=metric,risk=risk,settlement=settlement)
        condition=condition or {'type':'always'}
        runtime_condition=dict(condition,metric=metric)
        f.rule=update_auto_trigger_rule(f.repo,user_id=f.uid,rule_id=f.rid,
            payload={'conditions':[runtime_condition]})['item']
        source=SourceFixture(Path(f.tmp.name)/'dual-source.db')
        if chase_multiplier:
            environment=patch.dict(os.environ,{'RULE_LAB_SOURCE_DB':str(source.path)})
            environment.start()
            f.addCleanup(environment.stop)
        source.execute("INSERT INTO predictors VALUES(15,'local audit','pc28',1,1,'records','must-not-export')")
        facts=[]
        with sqlite3.connect(source.path) as conn:
            for index in range(count+1):
                opened=origin+timedelta(seconds=210*index)
                available=opened+timedelta(seconds=delays.get(index,10))
                created=opened-timedelta(seconds=120)
                balls=pattern[index%len(pattern)]
                issue=4000000+index
                facts.append(dict(issue=issue,open=opened,available=available,created=created,balls=balls))
                conn.execute("INSERT INTO lottery_draws(lottery_type,issue_no,open_time,result_number,source_payload,created_at) VALUES('pc28',?,?,?,?,?)",
                    (str(issue),opened.astimezone(SHANGHAI).strftime('%Y-%m-%d %H:%M:%S'),sum(balls),
                     json.dumps({'number':'+'.join(map(str,balls))}),available.strftime('%Y-%m-%d %H:%M:%S')))
                conn.execute("INSERT INTO predictions(predictor_id,lottery_type,issue_no,prediction_big_small,prediction_odd_even,prediction_combo,status,created_at,settled_at) VALUES(15,'pc28',?,'大','单','大单','settled',?,?)",
                    (str(issue),created.strftime('%Y-%m-%d %H:%M:%S'),max(available,opened+timedelta(seconds=15)).strftime('%Y-%m-%d %H:%M:%S')))
        target=facts[1:]
        first_day=target[0]['open'].astimezone(SHANGHAI).date().isoformat()
        last_day=target[-1]['open'].astimezone(SHANGHAI).date().isoformat()
        now=stamp(max(item['available'] for item in facts)+timedelta(days=1))
        config=normalize_batch_payload(dict(name='actual dual engine evidence',mode='backtest',predictor_id=15,
            metric=metric,stake_amount=1 if chase_multiplier else 10,start_date=first_day,end_date=last_day,
            risk_policy=dict(f.config['risk_policy'],execution_contract_version=2),staking_policy=f.config['staking_policy']),now=now)
        store=TracedStore(Path(f.tmp.name)/'dual-lab.db');store.initialize()
        defs=build_experiments_from_conditions(metric,[condition],settlement_rule_ids=[settlement])
        batch=store.create_batch(f.uid,config,'local audit',defs,now=now)
        store.eid=store.list_experiments(f.uid,batch['id'])[0]['id']
        store.set_batch_state(f.uid,batch['id'],'running',now=now)
        with sqlite3.connect(store.db_path) as conn:
            conn.executescript('''CREATE TABLE audit_accepted(issue_no TEXT,decided_at TEXT,risk_date TEXT,
                feature_issue_no TEXT,stake_cents INTEGER,bet_value TEXT,staking_context_json TEXT);
                CREATE TRIGGER audit_accept AFTER INSERT ON lab_decisions BEGIN
                INSERT INTO audit_accepted VALUES(NEW.issue_no,NEW.decided_at,NEW.risk_date,NEW.feature_issue_no,NEW.stake_cents,
                    NEW.bet_value,NEW.staking_context_json); END;''')
        for tick in range(max(50,count*2)):
            worker=RuleLabWorker(store,RuleLabSource(source.path),page_size=page_size,max_tick_seconds=.08 if restart else 10)
            worker.tick(now=now)
            state=store.get_batch(f.uid,batch['id'])
            if state['status']=='error':raise AssertionError(state['error'])
            if state['status']=='completed':break
        else:raise AssertionError('Actual laboratory worker did not complete')
        left={str(item['issue']):base_record(item['issue'],metric) for item in target}
        for issue,observation in store.observations.items():
            if issue in left:
                left[issue].update(stop_reason=observation['stop_reason'],stop_scope='day' if observation['stop_reason'] else '')
        with sqlite3.connect(store.db_path) as conn:
            conn.row_factory=sqlite3.Row
            for row in conn.execute('SELECT * FROM audit_accepted ORDER BY CAST(issue_no AS INTEGER)'):
                if row['issue_no'] not in left:continue
                outcome=store.outcomes.get(row['issue_no'])
                if outcome is None:raise AssertionError('Accepted laboratory decision lacks committed outcome')
                group=json.loads(row['staking_context_json']).get('group')
                legs=[dict(metric=leg['bet_type'],bet_value=leg['bet_value'],stake_cents=round(leg['stake_amount']*100))
                    for leg in group['legs']] if group else [dict(metric=metric,bet_value=row['bet_value'],stake_cents=row['stake_cents'])]
                left[row['issue_no']].update(accepted=True,decision_at=row['decided_at'],feature_issue_no=row['feature_issue_no'],
                    bet_value=row['bet_value'],planned_legs=legs,
                    stake_cents=row['stake_cents'],admission_day=row['risk_date'],accounting_day=outcome['accounting_day'],
                    net_cents=outcome['net_cents'],stop_scope=outcome['stop_scope'],stop_reason=outcome['stop_reason'])
            lab_days=[dict(row) for row in conn.execute('SELECT stat_date,net_cents,settled_count FROM lab_daily WHERE experiment_id=? ORDER BY stat_date',(store.eid,))]
        # Trace totals must be backed by persisted lab aggregates, not just the wrapper.
        for day in lab_days:
            rows=[r for r in left.values() if r['accounting_day']==day['stat_date']]
            if sum(r['net_cents'] for r in rows)!=day['net_cents'] or len(rows)!=day['settled_count']:
                raise AssertionError('Laboratory trace does not reconcile with persisted daily results')

        right={str(item['issue']):base_record(item['issue'],metric) for item in target}
        timeline=defaultdict(list)
        for item in facts:
            timeline[item['created']].append(('prediction',item))
            timeline[item['available']].append(('draw',item))
            timeline[max(item['available'],item['open']+timedelta(seconds=15))].append(('prediction_settled',item))
        boundary=target[0]['created'].astimezone(SHANGHAI).replace(hour=0,minute=0,second=0,microsecond=0)
        while boundary<=target[-1]['available']:
            timeline[boundary.astimezone(UTC)].append(('midnight',None));boundary+=timedelta(days=1)
        known={};visible={};signal_ids={};by_issue={item['issue']:item for item in facts}
        settled_metrics=[]
        # One outer transaction keeps the dense fixture fast. Production methods
        # still use their real nested savepoints. Restart/rollback have separate tests.
        original_repo=f.repo
        with original_repo.transaction() as bound:
            f.repo=bound
            for at,events in sorted(timeline.items()):
                f.now=at
                for kind,item in sorted(events,key=lambda event:event[0]):
                    if kind=='prediction':known[item['issue']]=item
                    if kind=='draw':
                        visible[item['issue']]=item
                        f.settle_draw(issue=str(item['issue']),opened=stamp(item['open']),observed=stamp(item['available']),triplet=item['balls'])
                        _resolve_pending_win_streak_cycles(f.repo)
                        issue=str(item['issue'])
                        if issue in right and right[issue]['accepted']:
                            with f.repo._connect() as conn:
                                persisted=conn.execute('''SELECT accounting_stat_date,SUM(net_delta) AS net FROM subscription_progression_events
                                    WHERE user_id=? AND auto_trigger_rule_id=? AND issue_no=? AND status='settled' GROUP BY accounting_stat_date''',
                                    (f.uid,f.rid,issue)).fetchall()
                            if len(persisted)!=1:raise AssertionError('Runtime did not persist an unambiguous result')
                            day=persisted[0]['accounting_stat_date'];risk_day=f.risk_day(day)
                            with f.repo._connect() as conn:
                                owner=conn.execute('''SELECT id FROM subscription_progression_events
                                    WHERE user_id=? AND auto_trigger_rule_id=? AND issue_no=? LIMIT 1''',(f.uid,f.rid,issue)).fetchone()
                            financial=f.repo.get_execution_runtime_for_event(user_id=f.uid,progression_event_id=owner['id'])
                            round_stop=round_reason(financial.get('end_reason')) if financial.get('status')=='closed' else ''
                            if mode=='win_streak_roll':
                                cycle=f.repo.get_auto_trigger_cycle_state(rule_id=f.rid,subscription_id=f.sid,user_id=f.uid,route_id=f.route_id)
                                if cycle.get('status')=='stopped':round_stop=round_reason(cycle.get('stop_reason'))
                            right[issue].update(accounting_day=day,net_cents=round(persisted[0]['net']*100),
                                stop_reason=reason(risk_day['stopped_reason']) or round_stop,
                                stop_scope='day' if risk_day['stopped_reason'] else 'round' if round_stop else '')
                    if kind=='prediction_settled':settled_metrics.append(item)
                if not visible:continue
                latest=max(visible);current=latest+1
                if current not in known or current not in by_issue or str(current) not in right:continue
                previous=visible[latest]
                if not previous['open']<=at<=previous['open']+timedelta(seconds=170):continue
                f.latest=latest
                if current not in signal_ids:
                    value=source_value({'combo':'大单'}) if chase_multiplier and metric=='kill_group' else None
                    signal_ids[current]=f.signal(value)['id']
                clock=dict(latest_issue_no=str(latest),latest_open_time=stamp(previous['open']),fetched_at=stamp(at),stale=False)
                # Independent public performance adapter, for the optional streak case.
                hits=[]
                for old in sorted(settled_metrics,key=lambda row:row['issue']):
                    if old['issue']<current:
                        total=sum(old['balls']);hits.append(total>=14 if metric=='big_small' else total%2==1)
                streak=0
                for hit in reversed(hits):
                    if hit:streak+=1
                    else:break
                performance=dict(latest_settled_issue=str(latest),metrics={metric:{'streaks':{'current_hit_streak':streak,'current_miss_streak':0}}})
                run_auto_trigger_cycle(f.repo,user_id=f.uid,rule_id=f.rid,now=at,draw_clock=clock,fetcher=lambda _:copy.deepcopy(performance))
                dispatch_signal(f.repo,signal_ids[current],draw_clock=clock)
                jobs=f.repo.list_execution_jobs(user_id=f.uid,signal_id=signal_ids[current])
                if jobs and not right[str(current)]['accepted']:
                    rows=[f.repo.get_progression_event(job['progression_event_id']) for job in jobs]
                    unique={row['id']:row for row in rows}.values()
                    accepted=list(unique);first=accepted[0]
                    signal=f.repo.get_signal(signal_ids[current]);legs=[]
                    for event in accepted:
                        group=event['settlement_snapshot'].get('group')
                        if group:
                            legs.extend(dict(metric=leg['bet_type'],bet_value=leg['bet_value'],stake_cents=round(leg['stake_amount']*100)) for leg in group['legs'])
                        else:
                            leg=event.get('result_context',{}).get('leg') or signal
                            legs.append(dict(metric=leg['bet_type'],bet_value=leg['bet_value'],stake_cents=round(event['stake_amount']*100)))
                    right[str(current)].update(accepted=True,decision_at=first['execution_snapshot']['decision_at'],
                        metric=signal['bet_type'],bet_value=signal['bet_value'],planned_legs=legs,
                        feature_issue_no=str(latest),stake_cents=sum(round(row['stake_amount']*100) for row in accepted),admission_day=first['admission_stat_date'])
                if not right[str(current)]['accepted']:
                    day=f.risk_day(f.day)
                    right[str(current)].update(stop_reason=reason(day['stopped_reason']),stop_scope='day' if day['stopped_reason'] else '')
                for job in jobs:
                    if job['status']=='pending':f.repo.report_job_result(str(job['id']),'local-audit',1,'delivered','local-only',stamp(at),{},None)
            runtime_days=[]
            for day in lab_days:
                row=f.risk_day(day['stat_date'])
                runtime_days.append(dict(stat_date=day['stat_date'],net_cents=row['net_cents'],settled_count=row['financial_settled_count']))
        f.repo=original_repo
        metadata=dict(evidence_kind='offline',metric=metric,start=stamp(target[0]['created']),end=stamp(target[-1]['available']),
            input_hash=digest([{k:stamp(v) if isinstance(v,datetime) else v for k,v in item.items()} for item in facts]),
            config_hash=digest(dict(config=config,definitions=defs)))
        output=output or Path(f.tmp.name)/'comparison'
        summary=compare_traces(list(left.values()),list(right.values()),output,metadata=metadata)
        if lab_days!=runtime_days:
            raise AssertionError(dict(message='Daily persisted totals differ',lab=lab_days,runtime=runtime_days,summary=summary))
        return dict(summary=summary,lab_days=lab_days,runtime_days=runtime_days,
            accepted=sum(row['accepted'] for row in left.values()),count=count,metric=metric,mode=mode,
            left=list(left.values()),right=list(right.values()),metadata=metadata)
    finally:fixture.doCleanups()
