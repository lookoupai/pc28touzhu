"""One bounded simulation worker. No production writes or betting dispatch imports."""
from __future__ import annotations

import argparse
import fcntl
import json
import signal
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

from pc28touzhu.domain.rule_lab import build_features, match_condition, settle_bet
from pc28touzhu.domain.rule_lab_comparison import evidence_step
from pc28touzhu.domain.rule_lab_entry import uses_entry_timing
from pc28touzhu.domain.execution_calendar import contract_version, resolve_execution_dates
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabError, RuleLabStore

UTC = timezone.utc
SHANGHAI = timezone(timedelta(hours=8))


def _time(value):
    parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('运行时间必须包含时区')
    return parsed.astimezone(UTC)


def _stamp(value):
    return value.astimezone(UTC).isoformat().replace('+00:00', 'Z')


def _v2(batch):
    return contract_version(batch.get('risk_policy') or {}) == 2


def _timing(batch):
    return _v2(batch) or uses_entry_timing(batch.get('staking_policy'))


class RuleLabWorker:
    def __init__(self, store, source, *, max_tick_seconds=2.0, page_size=200):
        if not isinstance(max_tick_seconds, (float, int)) or not 0 < max_tick_seconds <= 10:
            raise ValueError('运行预算无效')
        if type(page_size) is not int or not 1 <= page_size <= 200:
            raise ValueError('读取批次大小无效')
        self.store, self.source = store, source
        self.max_tick_seconds, self.page_size = float(max_tick_seconds), page_size
        self._last_live_poll = None
        self._processed_total = 0
        self._last_backtest_id = 0
        self._history_turn = False
        self._experiment_config_cache = {}
        self._experiment_runtime_cache = {}
        self._history_windows = {}

    def _source(self, method, *args, **kwargs):
        key = (method, repr(args), repr(sorted(kwargs.items())))
        if key not in self._cache:
            self._cache[key] = getattr(self.source, method)(*args, **kwargs)
        return self._cache[key]

    @staticmethod
    def _frozen_context(batch):
        return batch.get('continuation') or batch.get('history_input')

    def _inputs(self, batch, method, *args, **kwargs):
        """Read all inputs from the selected immutable history or continuation view."""
        context = self._frozen_context(batch)
        if not context:
            target = self.source.for_predictor(batch['predictor_id']) if hasattr(self.source, 'for_predictor') else self.source
            if target is not self.source:
                key = ('imported', batch['predictor_id'], method, repr(args), repr(sorted(kwargs.items())))
                if key not in self._cache:
                    self._cache[key] = getattr(target, method)(*args, **kwargs)
                return self._cache[key]
            return self._source(method, *args, **kwargs)
        identity = (batch['id'], context.get('segment_id'),context.get('history_job_id'),context['archive_revision'])
        if identity not in self._archives:
            if batch.get('continuation'):
                self._archives[identity] = self.store.archive_source(batch['id'])
            else:
                from pc28touzhu.services.rule_lab_history import archive_source
                self._archives[identity] = archive_source(self.store,context)
        key = ('archive', identity, method, repr(args), repr(sorted(kwargs.items())))
        if key not in self._cache:
            self._cache[key] = getattr(self._archives[identity], method)(*args, **kwargs)
        return self._cache[key]

    def _work_item(self, batch_id, *, experiment_ids=None):
        return self.store.get_work_item(batch_id, config_cache=self._experiment_config_cache,
            runtime_cache=self._experiment_runtime_cache, experiment_ids=experiment_ids)

    def _capture_inputs(self):
        """Reserve part of the existing tick for fair, bounded input capture."""
        capture_deadline = min(self._deadline, time.monotonic() + min(.5, self.max_tick_seconds / 3))
        tasks = self.store.capture_work_items(now=self._now, limit=10)
        for task in tasks:
            if time.monotonic() >= capture_deadline or not self._remaining():
                break
            try:
                page = self._source('capture_page', task['predictor_id'],
                    after_issue=str(task.get('capture_after_issue', task['after_issue'])),
                    limit=self.page_size, observed_at=self._now)
                committed = self.store.commit_capture(task['id'], task['revision'],
                    draws=page['draws'], predictions=page['predictions'], coverage=page['coverage'],
                    next_issue=page['next_issue'], highest_seen_issue=page['highest_seen_issue'],
                    source_identity=page.get('source_identity'), now=self._now,
                    poll_kind=task.get('capture_kind','overlap'),has_more=page.get('has_more',False))
                if committed['committed']:
                    self._result['captured_periods'] += len(page['draws'])
            except RuleLabError as exc:
                self.store.set_capture_error(task['id'], exc.code, exc.message, now=self._now,schedule_poll=True)
                self._result['capture_error']=exc.message
            except (ValueError, TypeError, KeyError):
                self.store.set_capture_error(task['id'], 'source_unavailable', '输入采集返回的数据格式异常，稍后重试', now=self._now,schedule_poll=True)
                self._result['capture_error']='输入采集返回的数据格式异常，稍后重试'
        status=self.store.capture_status(now=self._now)
        self._result['capture']=status
        self._result['capture_pending']=bool(status['due_streams'])

    def _prepare_history_inputs(self):
        from pc28touzhu.services.rule_lab_history import process_jobs
        from pc28touzhu.services.rule_lab_history_policy import process_retained_sources
        processors=[process_jobs,process_retained_sources]
        if self._history_turn:processors.reverse()
        self._history_turn=not self._history_turn
        deadline=min(self._deadline,time.monotonic()+min(.5,self.max_tick_seconds/3))
        for process in processors:
            if time.monotonic()>=deadline:return
            try:
                result=process(self.store,self.source,now=self._now,limit=self.page_size,deadline=deadline)
                self._result['history_preparation' if process is process_jobs else 'history_retention']=result
            except RuleLabError as exc:
                self._result.update(state='resource_paused' if exc.code=='storage_limit' else 'error',message=exc.message)

    def _remaining(self):
        return time.monotonic() < self._deadline

    def _commit(self, work, **kwargs):
        result = self.store.commit_step(work['batch']['id'], work['batch']['revision'], now=self._now,
                                       cursor=kwargs.pop('cursor', dict(work['batch']['cursor'])), **kwargs)
        for key in ('inserted_decisions', 'settled', 'skipped'):
            self._result[key] += result[key]
        if result['committed']:
            delta = (kwargs.get('progress') or {}).get('processed_issues_delta', 0)
            self._result['processed_issues'] += delta
        return result['committed']

    def _mark_error(self, batch_id, message, *, resource=False):
        try:
            work = self._work_item(batch_id)
        except RuleLabError as exc:
            if exc.code == 'not_found':
                return
            raise
        if work['batch']['status'] == 'deleting':
            return
        self._commit(work, progress={'status': 'resource_paused' if resource else 'error', 'error': message})
        self._result.update(state='resource_paused' if resource else 'error', message=message)

    @staticmethod
    def _asof_predictions(items,study,*,include_timing=False):
        if not include_timing:
            items=[{k:v for k,v in item.items() if k not in ('external_fetched_at','timing_invalid','timing_conflict')} for item in items]
        if not study:return items
        cutoff=_time(study['cutoff_at']);result=[]
        for item in items:
            if _time(item['created_at'])>cutoff:continue
            item=dict(item)
            if item.get('settled_at') and _time(item['settled_at'])>cutoff:item.update(status='pending',settled_at=None)
            result.append(item)
        return result

    def _history(self, predictor_id, target, study=None, *, batch=None):
        timing={'include_timing':True} if batch and _timing(batch) else {}
        context=(self._frozen_context(batch) or {}) if batch else {}
        cache_key=(predictor_id,batch.get('id') if batch else None,context.get('segment_id'),
            context.get('archive_revision'),context.get('baseline_archive_revision'),
            study.get('cutoff_issue') if study else None,study.get('cutoff_at') if study else None,
            bool(timing))
        before_issue=int(target)
        cache_enabled=bool(context)
        cached=self._history_windows.get(cache_key) if cache_enabled else None
        if cached and cached['before_issue']==before_issue:
            rows=[dict(row) for row in cached['rows']]
        else:
            rows = (self._inputs(batch, 'get_history', predictor_id, before_issue=target,**timing)
                    if batch and self._frozen_context(batch) else self.store.get_history(predictor_id, before_issue=target,**timing))
            if study:
                cutoff=_time(study['cutoff_at'])
                rows=[r for r in rows if _time(r['draw_available_at'])<=cutoff and int(r['issue_no'])<=int(study['cutoff_issue'])]
                for row in rows:
                    if row.get('prediction_created_at') and _time(row['prediction_created_at'])>cutoff:
                        row.update(prediction_created_at=None,prediction_settled_at=None,prediction_values={})
                    elif row.get('prediction_settled_at') and _time(row['prediction_settled_at'])>cutoff:
                        row['prediction_settled_at']=None
            if cache_enabled:self._history_windows[cache_key]=dict(before_issue=before_issue,rows=[dict(row) for row in rows])
        if rows and int(rows[-1]['issue_no']) < int(target) - 1:
            # A missing immediate predecessor must break streaks rather than make an older run look current.
            rows.append(dict(issue_no=str(int(target) - 1), open_at=None, draw_available_at=None,
                             triplet=None, prediction_values={}, prediction_created_at=None,
                             prediction_settled_at=None, conflict=False))
        return rows[-100:]

    def _advance_history(self,batch,study,draw,prediction):
        predictor_id=batch['predictor_id'];issue=int(draw['issue_no'])
        context=self._frozen_context(batch) or {}
        if not context:return
        include_timing=_timing(batch)
        key=(predictor_id,batch['id'],context.get('segment_id'),context.get('archive_revision'),
            context.get('baseline_archive_revision'),study.get('cutoff_issue') if study else None,
            study.get('cutoff_at') if study else None,bool(include_timing))
        cached=self._history_windows.get(key)
        if not cached or cached['before_issue']!=issue:
            return
        if study and (issue>int(study['cutoff_issue']) or
                _time(draw['source_created_at'])>_time(study['cutoff_at'])):
            self._history_windows[key]=dict(before_issue=issue+1,rows=cached['rows'])
            return
        prediction=prediction or {}
        row=dict(issue_no=str(issue),open_at=draw['open_at'],draw_available_at=draw['source_created_at'],
            triplet=draw['triplet'],prediction_created_at=prediction.get('created_at'),
            prediction_settled_at=prediction.get('settled_at'),
            prediction_values={key:prediction.get(key) for key in ('big_small','odd_even','combo')},
            draw_conflict=bool(draw.get('conflict')),prediction_conflict=bool(prediction.get('conflict')),
            conflict=bool(draw.get('conflict') or prediction.get('conflict')))
        if include_timing:
            row.update(prediction_external_fetched_at=prediction.get('external_fetched_at'),
                prediction_timing_conflict=bool(prediction.get('timing_invalid') or prediction.get('timing_conflict')))
        rows=[*cached['rows'],row][-100:]
        self._history_windows[key]=dict(before_issue=issue+1,rows=rows)

    def _outcome(self, experiment, decision, draw):
        if _time(decision['decided_at']) > _time(draw['open_at']) - timedelta(seconds=40):
            return dict(experiment_id=experiment['id'], issue_no=decision['issue_no'], status='skipped',
                        settled_at=draw['open_at'], result_type=None, net_cents=None, direction_hit=False,
                        refund_reason='', skip_reason='late_decision')
        snapshot=experiment['settlement_snapshot']
        grouped=experiment['condition']['metric']=='kill_group'
        if grouped:
            group=(decision.get('staking_context') or {}).get('group')
            if not group or group['bet_value']!=decision['bet_value']:
                raise ValueError('杀组决策缺少冻结三笔或方向不一致')
            snapshot=dict(snapshot,group=group)
        value = settle_bet(snapshot, experiment['condition']['metric'],
                           decision['bet_value'], decision['stake_cents'], draw['triplet'])
        timed = grouped or 'entry_event' in decision or 'entry_event' in (decision.get('staking_context') or {})
        return dict(experiment_id=experiment['id'], issue_no=decision['issue_no'], status='settled',
                    settled_at=draw['open_at'], skip_reason='', **value,
                    **({'available_at':_stamp(max(_time(draw['open_at']),_time(draw['source_created_at'])))} if timed else {}))

    def _settle_pending(self, batch_id, *, available_at=None):
        batch=self.store.get_work_batch(batch_id)
        continuation=batch.get('continuation')
        if continuation:
            if self._source('get_predictor', batch['predictor_id']) is None:
                raise RuleLabError('source_unavailable', '来源已停用或不再共享逐期预测，已保留续算进度', 403)
            frontier=available_at or batch['cursor'].get('simulation_time') or continuation.get('frontier_time')
            if not frontier or continuation.get('segment_kind')=='baseline':
                return
            if batch['status']!='running':
                frontier=batch['cursor'].get('simulation_time') or continuation.get('frontier_time')
                if not frontier:
                    return
            reference=min(_time(frontier),_time(continuation['cutoff_at']))
        else:
            reference=_time(available_at) if available_at is not None else self._reference
        study=batch.get('study')
        if study:reference=min(reference,_time(study['cutoff_at']))
        while self._remaining():
            pending = self.store.get_pending_decisions(batch_id)
            if not pending:
                return
            groups = {}
            for decision in pending:
                groups.setdefault(decision['issue_no'], []).append(decision)
            ready=[]
            for issue, decisions in groups.items():
                if not self._remaining():
                    break
                draw = self._inputs(batch, 'get_draw_by_issue', issue, observed_at=self._now)
                if study and (draw is None or _time(draw['source_created_at'])>_time(study['cutoff_at']) or _time(draw['open_at'])>_time(study['cutoff_at'])):
                    if ready and not self._settle_pending_page(batch_id,ready,continuation,reference):return
                    self._mark_error(batch_id,'比较组待结算输入已缺失或变更到共同截止之后，请核对历史数据后重新比较')
                    return
                if draw is None or _time(draw['open_at']) > reference or _time(draw['source_created_at']) > reference:
                    break  # An unresolved earlier result blocks later ones.
                ready.append((issue,decisions,draw))
            if not ready:return
            if not self._settle_pending_page(batch_id,ready,continuation,reference):return
            # More than one page may become visible at the same event time.
            # Drain all due pages before allowing the next decision to advance.

    def _settle_pending_page(self,batch_id,ready,continuation,reference):
        experiment_ids={decision['experiment_id'] for _,decisions,_ in ready for decision in decisions}
        work=self._work_item(batch_id,experiment_ids=experiment_ids)
        if (continuation and work['batch']['status']!='running'
                and (not work['batch']['cursor'].get('simulation_time')
                     or reference>_time(work['batch']['cursor']['simulation_time']))):
            return False
        experiments={experiment['id']:experiment for experiment in work['experiments']}
        outcomes=[]
        for _,decisions,draw in ready:
            for decision in decisions:
                outcome=self._outcome(experiments[decision['experiment_id']],decision,draw)
                if _v2(work['batch']):
                    outcome.update(draw_open_at=draw['open_at'],available_at=_stamp(max(
                        _time(draw['open_at']),_time(draw['source_created_at']))),processed_at=_stamp(reference))
                outcomes.append(outcome)
        tail=getattr(self,'_tail_settlement_plan',None)
        if not self._commit(work,draws=[draw for _,_,draw in ready],outcomes=outcomes,
                            **({'tail_settlement':tail} if tail else {})):
            return False
        unresolved=self.store.get_pending_decisions(batch_id,limit=1)
        if unresolved and int(unresolved[0]['issue_no'])<=int(ready[-1][0]):
            self._result.update(state='error',message='开奖输入存在冲突，已冻结决策等待核对')
            return False
        return True

    def _settle_continuation_tail(self,batch_id):
        plan=self.store.tail_settlement_plan(batch_id)
        if not plan:return True
        self._tail_settlement_plan=plan
        try:self._settle_pending(batch_id,available_at=plan['available_at'])
        finally:self._tail_settlement_plan=None
        if not self._remaining():return False
        work=self._work_item(batch_id)
        if work['batch']['status']!='running':return False
        pending=self.store.get_pending_decisions(batch_id,limit=1)
        if pending:
            draw=self._inputs(work['batch'],'get_draw_by_issue',pending[0]['issue_no'],observed_at=self._now)
            if draw and max(_time(draw['open_at']),_time(draw['source_created_at']))<=_time(plan['available_at']):
                return False  # A failed/stale commit must not mark an unsettled tail complete.
        cursor=dict(work['batch']['cursor'],tail_settlement=plan)
        return self._commit(work,cursor=cursor,tail_settlement=plan)

    def _finish_backtest(self,batch_id):
        work=self._work_item(batch_id)
        if work['batch']['status']!='running':return
        cursor=dict(work['batch']['cursor'])
        if work['batch'].get('continuation'):
            if not self._settle_continuation_tail(batch_id):return
            work=self._work_item(batch_id)
            cursor=dict(work['batch']['cursor'])
            self.store.complete_segment(batch_id,work['batch']['revision'],cursor=cursor,now=self._now)
            return
        if not cursor.get('replay_complete'):
            cursor['replay_complete']=True
            if not self._commit(work,cursor=cursor):return
        self._settle_pending(batch_id)
        work=self._work_item(batch_id)
        if work['batch']['status']=='running' and not self.store.get_pending_decisions(batch_id,limit=1):
            self._commit(work,progress={'status':'completed','phase':'idle','total_issues':work['batch']['processed_issues']})

    @staticmethod
    def _decisions(work, features, prediction, *, decided_at, issue, target_open_at=None, observations=None, observe_ids=()):
        value = prediction.get(work['batch']['metric'])
        decisions = []
        match_cache = {}
        for experiment in work['experiments']:
            condition = experiment['condition']
            key = condition['condition_key']
            if key not in match_cache:
                match_cache[key] = match_condition(condition, features)
            matched = match_cache[key]
            round_mode=work['batch'].get('risk_policy',{}).get('mode')=='round'
            continuing=round_mode and bool(experiment.get('risk_runtime',{}).get('active_round'))
            restarting=experiment.get('staking_runtime',{}).get('state')=='continuation'
            if observations is not None and experiment['id'] in observe_ids:
                observations.append(dict(experiment_id=experiment['id'],issue_no=issue,payload=dict(
                    metric=work['batch']['metric'],bet_value=value,condition_evaluated=True,
                    condition_matched=matched['matched'],condition_value=matched['value'],continuing=continuing or restarting,
                    feature_issue_no=features['latest_issue_no'],decision_at=decided_at,
                    reason='conditions_matched' if matched['matched'] else 'continuing_round' if continuing or restarting else 'condition_unmatched')))
            if matched['matched'] or continuing or restarting:
                risk_date=(resolve_execution_dates(work['batch']['risk_policy'],decision_at=decided_at)['admission_day']
                    if _v2(work['batch']) else _time(target_open_at or decided_at).astimezone(SHANGHAI).date().isoformat())
                amount=work['batch']['stake_cents']
                if work['batch'].get('staking_policy'):
                    from pc28touzhu.domain.rule_lab_staking import plan_stake, prepare_staking_day
                    prepared=prepare_staking_day(work['batch']['staking_policy'],experiment['staking_runtime'],
                        experiment['risk_runtime'],stat_date=risk_date,issue_no=issue,at=decided_at)
                    planned=plan_stake(work['batch']['staking_policy'],prepared['runtime'],
                        base_stake_cents=amount,issue_no=issue,feature_issue_no=features['latest_issue_no'],
                        stat_date=risk_date,starting=not bool(prepared['risk_runtime'].get('active_round')))
                    amount=planned['stake_cents']
                decisions.append(dict(experiment_id=experiment['id'], issue_no=issue, bet_value=value,
                    stake_cents=amount, decided_at=decided_at,
                    decision_mode=work['batch']['mode'], feature_issue_no=features['latest_issue_no'],
                    condition_value=matched['value'],condition_matched=matched['matched'],risk_date=risk_date))
        return decisions

    def _group_decisions(self, work, prediction, **kwargs):
        return self._timed_decisions(work, prediction, **kwargs)

    def _timed_decisions(self,work,prediction,*,issue,target_open_at,live_at=None,observations=None,observe_ids=()):
        """Each experiment can enter a window at a different observable time."""
        from pc28touzhu.domain.rule_lab_group import selected_value,source_value
        from pc28touzhu.domain.rule_lab_entry import entry_candidate
        from pc28touzhu.domain.rule_lab_staking import prepare_staking_day,plan_stake
        batch=work['batch'];policy=batch['staking_policy'];group=batch['metric']=='kill_group'
        value=selected_value(prediction,policy['selection']) if group else prediction.get(batch['metric'])
        filtered=group and value is None
        if filtered:value=source_value(prediction)
        origin={'origin_combo':prediction['combo']} if group else {}
        if prediction.get('timing_invalid') or prediction.get('timing_conflict'):
            return [],None,{'invalid_prediction_time':1}
        history=self._history(batch['predictor_id'],issue,batch.get('study'),batch=batch)
        previous=next((row for row in reversed(history) if int(row['issue_no'])==int(issue)-1),None)
        previous_at=None
        if previous and previous.get('open_at') and previous.get('draw_available_at'):
            previous_at=_stamp(max(_time(previous['open_at']),_time(previous['draw_available_at'])))
        decisions=[];feature_cache={}
        # Input comparison evidence must be independent of each candidate's
        # capital and open-round state. Actual feature evaluation below still
        # uses that candidate's own observable decision time.
        evidence={'history':history}
        for experiment in work['experiments']:
            funds=experiment['staking_runtime'];risk=experiment['risk_runtime']
            starting=not bool(risk.get('active_round'))
            earliest=live_at or funds.get('last_settlement_available_at')
            event=(dict(allowed=False,reason='selection_filtered') if filtered else
                   entry_candidate(policy['entry'],prediction,target_open_at=target_open_at,starting=starting,
                                   previous_available_at=previous_at,earliest=earliest))
            if (event['allowed'] and not starting and policy.get('day_transition')=='restart' and
                    funds.get('cycle_start_day') and event['entry_date']>funds['cycle_start_day'] and
                    not funds['reserved_cents']):
                event=entry_candidate(policy['entry'],prediction,target_open_at=target_open_at,starting=True,
                    previous_available_at=previous_at,earliest=earliest)
            # Forward observation acts at the observed time, never at a future
            # window that the simulator can already see in its configuration.
            if live_at and event['allowed'] and _time(event['decided_at'])>_time(live_at):
                return [],None,{'waiting_schedule_window':1}
            if not event['allowed']:
                blocked_at=live_at or _stamp(_time(target_open_at)-timedelta(seconds=40))
                decisions.append(dict(experiment_id=experiment['id'],issue_no=issue,bet_value=value,**origin,
                    stake_cents=0,decided_at=blocked_at,
                    decision_mode=batch['mode'],feature_issue_no=None,condition_value=None,condition_matched=False,
                    risk_date=_time(blocked_at).astimezone(SHANGHAI).date().isoformat(),entry_event=event))
                continue
            at=event['decided_at']
            risk_date=event['entry_date']
            if at not in feature_cache:feature_cache[at]=build_features(batch['metric'],history,decision_at=at,include_timing=True)
            features=feature_cache[at];matched=match_condition(experiment['condition'],features)
            prepared=prepare_staking_day(policy,funds,risk,stat_date=risk_date,issue_no=issue,at=at)
            continuing=bool(prepared['risk_runtime'].get('active_round'))
            restarting=prepared['runtime'].get('state')=='continuation'
            if observations is not None and experiment['id'] in observe_ids:
                observations.append(dict(experiment_id=experiment['id'],issue_no=issue,payload=dict(
                    metric=batch['metric'],bet_value=value,condition_evaluated=True,
                    condition_matched=matched['matched'],condition_value=matched['value'],continuing=continuing or restarting,
                    feature_issue_no=features['latest_issue_no'],decision_at=at,
                    reason='conditions_matched' if matched['matched'] else 'continuing_round' if continuing or restarting else 'condition_unmatched')))
            if not (matched['matched'] or continuing or restarting):continue
            planned=plan_stake(policy,prepared['runtime'],base_stake_cents=batch['stake_cents'],issue_no=issue,
                feature_issue_no=features['latest_issue_no'],stat_date=risk_date,starting=not continuing)
            decisions.append(dict(experiment_id=experiment['id'],issue_no=issue,bet_value=value,**origin,
                stake_cents=planned['stake_cents'],decided_at=at,decision_mode=batch['mode'],feature_issue_no=features['latest_issue_no'],
                condition_value=matched['value'],condition_matched=matched['matched'],risk_date=risk_date,entry_event=event))
        return decisions,evidence,{}

    def _observe_live(self, batch_id):
        work = self._work_item(batch_id)
        batch, cursor = work['batch'], dict(work['batch']['cursor'])
        observe_ids=self.store.observation_experiment_ids(batch_id)
        def observed_skip(issue,reason,latest=None):
            if observe_ids:
                self.store.record_observation_candidates(batch_id,[dict(experiment_id=eid,issue_no=issue,payload=dict(
                    metric=batch['metric'],reason=reason,condition_evaluated=False,condition_matched=None,
                    feature_issue_no=latest,decision_at=self._now)) for eid in observe_ids],now=self._now)
        if batch['status'] != 'running' or self.store.get_pending_decisions(batch_id, limit=1):
            if observe_ids and batch['status']=='running':
                try:
                    pending_latest=self._source('latest_draw',observed_at=self._now)
                    if pending_latest:observed_skip(str(int(pending_latest['issue_no'])+1),'risk_scope_pending_settlement',pending_latest['issue_no'])
                except RuleLabError as exc:
                    # The accepted decision is already captured. A failed
                    # optional pending-poll read is retried, not a lost bet.
                    from pc28touzhu.services.execution_observation import log_failure
                    log_failure(exc,'lab_pending_source_poll')
            return
        if self._source('get_predictor', batch['predictor_id']) is None:
            self._mark_error(batch_id, '来源已停用或不再共享逐期预测，请核对后恢复')
            return
        latest = self._source('latest_draw', observed_at=self._now)
        if latest is None or _time(latest['open_at']) > self._reference or _time(latest['source_created_at']) > self._reference:
            return
        target = str(int(latest['issue_no']) + 1)
        if cursor.get('last_decided_issue') and int(cursor['last_decided_issue']) >= int(target):
            return
        if self._reference > _time(latest['open_at']) + timedelta(seconds=170):
            observed_skip(target,'closed_window',latest['issue_no'])
            if cursor.get('last_skip_target') != target:
                cursor['last_skip_target'] = target
                self._commit(work, cursor=cursor, progress={'phase': 'observing', 'skip_counts_delta': {'closed_window': 1}})
            return
        predictions = self._source('get_predictions', batch['predictor_id'], [target], observed_at=self._now)
        prediction = next(iter(predictions['items']), None)
        source_metric='combo' if batch['metric']=='kill_group' else batch['metric']
        if not prediction or prediction['status'] != 'pending' or _time(prediction['created_at']) > self._reference or not prediction.get(source_metric):
            observed_skip(target,'prediction_missing' if not prediction else 'prediction_unavailable',latest['issue_no'])
            return
        history_page = self._source('history_draws', before_issue=target, limit=100, observed_at=self._now)
        history_draws = history_page['items']
        history_predictions = self._source('get_predictions', batch['predictor_id'],
                    [d['issue_no'] for d in history_draws], observed_at=self._now)
        cursor.update(version=1, history_floor_issue=history_draws[0]['issue_no'] if history_draws else latest['issue_no'],
                      last_observed_draw_issue=latest['issue_no'])
        if not self._commit(work, cursor=cursor, draws=history_draws, predictions=history_predictions['items'] + [prediction],
                            progress={'phase': 'observing'}):
            return
        if not self._remaining():
            return
        work = self._work_item(batch_id)
        history = self._history(batch['predictor_id'], target,batch=batch)
        features_key = (batch['predictor_id'], batch['metric'], target, self._now, _timing(batch))
        if features_key not in self._features:
            self._features[features_key] = build_features(batch['metric'], history, decision_at=self._now, include_timing=_timing(batch))
        features = self._features[features_key]
        freeze_time = self._reference if self._fixed_clock else datetime.now(UTC)
        if freeze_time > _time(latest['open_at']) + timedelta(seconds=170):
            return
        decided_at = _stamp(freeze_time)
        observations=[] if observe_ids else None
        if _v2(batch):
            from pc28touzhu.domain.rule_lab_entry import execution_opportunities
            opportunity=execution_opportunities(prediction,history,issue_no=target,
                entry=(batch.get('staking_policy') or {}).get('entry'),earliest=decided_at)
            if not opportunity['opportunities'] or opportunity['opportunities'][0]!=decided_at:return
        if uses_entry_timing(batch.get('staking_policy')):
            decisions,_,entry_skips=self._timed_decisions(work,prediction,issue=target,live_at=decided_at,
                target_open_at=_stamp(_time(latest['open_at'])+timedelta(seconds=210)),observations=observations,observe_ids=observe_ids)
            if entry_skips.get('waiting_schedule_window'):return
        else:
            entry_skips={}
            decisions = self._decisions(work, features, prediction, decided_at=decided_at, issue=target,
                target_open_at=_stamp(_time(latest['open_at'])+timedelta(seconds=210)),observations=observations,observe_ids=observe_ids)
        for observed in observations or []:
            observed['payload'].update(predictor_id=batch['predictor_id'],published_at=prediction['created_at'],
                source_created_at=prediction['created_at'],source_observed_at=self._now,
                source_available_at=prediction.get('external_fetched_at') or prediction['created_at'])
        cursor = dict(work['batch']['cursor'])
        if not _v2(batch):cursor.update(last_decided_issue=target, last_issue_no=target)
        already_observed=cursor.get('execution_observed_issue')==target
        if _v2(batch):cursor['execution_observed_issue']=target
        gap = max(0, int(target) - int(batch['cursor'].get('last_decided_issue', target)) - 1)
        skipped = dict(history_page['skip_counts'])
        skipped.update(history_predictions['skip_counts'])
        skipped.update(entry_skips)
        if gap:
            skipped['missed_observation'] = gap
        if _v2(batch) and already_observed:
            skipped={}  # Retrying an unchanged target is not another observed period.
        self._commit(work, cursor=cursor, decisions=decisions,
                     progress={'processed_issues_delta': 0 if _v2(batch) and already_observed else 1,
                               'skip_counts_delta': skipped, 'phase': 'observing'},observations=observations or ())

    def _start_backtest(self, work):
        batch = work['batch']
        study=batch.get('study')
        frozen=batch.get('history_input') if not batch.get('continuation') else None
        strict=batch['cursor'].get('replay_require_coverage') is True
        if frozen:
            first=str(frozen['first_issue']);maximum=str(frozen['cutoff_issue'])
            warm=self._inputs(batch,'history_draws',before_issue=first,limit=100,observed_at=self._now)
            if [int(d['issue_no']) for d in warm['items']]!=list(range(int(first)-100,int(first))):
                raise RuleLabError('replay_input_unavailable','已冻结比较的起点暖机输入不完整',409)
            predictions=self._inputs(batch,'get_predictions',batch['predictor_id'],[d['issue_no'] for d in warm['items']],observed_at=self._now)
            cursor=dict(batch['cursor'],version=1,replay_scheduler_version=2,replay_max_issue=maximum,
                scan_after_issue=str(int(first)-1),last_issue_no=str(int(first)-1),
                history_floor_issue=str(int(first)-100),warm_before_issue=first,history_require_coverage=True)
            if not self._commit(work,cursor=cursor,draws=warm['items'],predictions=predictions['items'],
                    progress={'phase':'replaying','total_issues':int(maximum)-int(first)+1}):return False
            return self._warm_evidence(self._work_item(batch['id']))
        if strict:
            available=self._source('replay_availability',batch['predictor_id'],batch['start_date'],batch['end_date'],observed_at=self._now)
            if not available['available']:
                raise RuleLabError('replay_input_unavailable',available['reason'] or '重测所需输入不完整，已保留原成绩',409)
        latest = {'issue_no':study['cutoff_issue']} if study else self._inputs(batch,'latest_draw', observed_at=self._now)
        first = self._inputs(batch,'find_start_issue', batch['start_date'], observed_at=self._now) if latest else None
        if first is None or int(first)>int(latest['issue_no']):
            if strict:raise RuleLabError('replay_input_unavailable','重测所需开奖已清理，不能声明空区间完成',409)
            self._commit(work, progress={'status': 'completed', 'phase': 'idle', 'total_issues': 0,
                                        'skip_counts_delta': {'no_source_history': 1}})
            return False
        if strict:
            following=(datetime.fromisoformat(batch['end_date'])+timedelta(days=1)).date().isoformat()
            after=self._inputs(batch,'find_start_issue',following,observed_at=self._now)
            if after:latest={**latest,'issue_no':str(min(int(latest['issue_no']),int(after)-1))}
        warm = self._inputs(batch,'history_draws', before_issue=first, limit=100, observed_at=self._now)
        if study:warm={**warm,'items':[d for d in warm['items'] if _time(d['source_created_at'])<=_time(study['cutoff_at'])]}
        predictions = self._inputs(batch,'get_predictions', batch['predictor_id'], [d['issue_no'] for d in warm['items']], observed_at=self._now)
        predictions={**predictions,'items':self._asof_predictions(predictions['items'],study,include_timing=_timing(batch))}
        if strict:
            if [int(d['issue_no']) for d in warm['items']]!=list(range(int(first)-100,int(first))):
                raise RuleLabError('replay_input_unavailable','重测所需暖机区间缺期，已停止本次重测',409)
            self._source('validate_replay_page',batch['predictor_id'],warm['items'],predictions['items'],observed_at=self._now)
        before = str(int(first) - 1)
        cursor = dict(work['batch']['cursor'])
        cursor.update(version=1, replay_scheduler_version=2, replay_max_issue=latest['issue_no'], scan_after_issue=before if len(before) == len(first) else '',
                      history_floor_issue=warm['items'][0]['issue_no'] if warm['items'] else first,warm_before_issue=first)
        skips = Counter(warm['skip_counts']) + Counter(predictions['skip_counts'])
        if not self._commit(work, cursor=cursor, draws=warm['items'], predictions=predictions['items'],
                            progress={'phase': 'replaying', 'skip_counts_delta': dict(skips)}):return False
        if study:
            return self._warm_evidence(self._work_item(batch['id']))
        return True

    def _warm_evidence(self,work):
        batch=work['batch'];cursor=dict(batch['cursor'])
        if cursor.get('evidence') is not None:return True
        history=self._history(batch['predictor_id'],cursor['warm_before_issue'],batch['study'],batch=batch)
        cursor['evidence']=dict(digest=evidence_step(None,{'kind':'warm','history':history}),count=0,
            warm_count=len(history),first_issue=None,last_issue=None,conflict=any(r.get('conflict') for r in history))
        return self._commit(work,cursor=cursor)

    def _replay_execution_period(self,work,draw,prediction):
        """Retry a target at each observable v2 opportunity before consuming it."""
        from pc28touzhu.domain.rule_lab_entry import execution_opportunities
        batch=work['batch'];issue=draw['issue_no'];cursor=dict(batch['cursor'])
        history=self._history(batch['predictor_id'],issue,batch.get('study'),batch=batch)
        forecast=execution_opportunities(prediction,history,issue_no=issue,
            entry=(batch.get('staking_policy') or {}).get('entry'),earliest=cursor.get('simulation_time'))
        source_metric='combo' if batch['metric']=='kill_group' else batch['metric']
        if not prediction or not prediction.get(source_metric):
            forecast.update(opportunities=[],reason='missing_prediction')
        if forecast['opportunities']:
            points={_time(at) for at in forecast['opportunities']}
            begin=min(points);deadline=_time(forecast['target_open_at'])-timedelta(seconds=40)
            pending_issues={item['issue_no'] for item in self.store.get_pending_decisions(batch['id'])}
            for pending_issue in pending_issues:
                pending_draw=self._inputs(batch,'get_draw_by_issue',pending_issue,observed_at=self._now)
                if pending_draw:
                    visible=max(_time(pending_draw['open_at']),_time(pending_draw['source_created_at']))
                    if begin<=visible<=deadline:points.add(visible)
            forecast['opportunities']=[_stamp(at) for at in sorted(points)]
        attempted=cursor.get('execution_opportunity') or {}
        after=attempted.get('at') if attempted.get('issue_no')==issue else None
        skips={forecast['reason']:1} if forecast['reason'] else {}
        for at in forecast['opportunities']:
            if after and _time(at)<=_time(after):continue
            if not self._remaining():return False
            self._settle_pending(batch['id'],available_at=at)
            if not self._remaining():return False
            work=self._work_item(batch['id'])
            if work['batch']['status']!='running':return False
            if uses_entry_timing(batch.get('staking_policy')):
                decisions,_,_=self._timed_decisions(work,prediction,issue=issue,
                    target_open_at=forecast['target_open_at'],live_at=at)
                decisions=[decision for decision in decisions if decision.get('entry_event',{}).get('allowed')]
            else:
                features=build_features(batch['metric'],history,decision_at=at,include_timing=True)
                decisions=self._decisions(work,features,prediction,issue=issue,decided_at=at,
                    target_open_at=forecast['target_open_at'])
            cursor=dict(work['batch']['cursor'],simulation_time=at,
                execution_opportunity=dict(issue_no=issue,at=at))
            if not self._commit(work,cursor=cursor,decisions=decisions):return False
        work=self._work_item(batch['id'])
        cursor=dict(work['batch']['cursor'],scan_after_issue=issue,last_issue_no=issue)
        cursor.pop('execution_opportunity',None)
        if batch.get('study'):
            cached=(self._inputs(batch,'input_evidence',batch['predictor_id'],issue,include_timing=True)
                if self._frozen_context(batch) else self.store.input_evidence(batch['predictor_id'],issue,include_timing=True))
            evidence=dict(cursor.get('evidence') or {})
            evidence.update(digest=evidence_step(evidence.get('digest'),dict(kind='period',draw=draw,
                prediction=prediction,cached=cached,features=dict(history=history))),count=evidence.get('count',0)+1,
                first_issue=evidence.get('first_issue') or issue,last_issue=issue,
                conflict=bool(evidence.get('conflict') or draw.get('conflict') or (prediction or {}).get('conflict')))
            cursor['evidence']=evidence
        if not self._commit(work,cursor=cursor,progress=dict(processed_issues_delta=1,
                skip_counts_delta=skips,phase='replaying')):return False
        self._advance_history(batch,batch.get('study'),draw,prediction)
        return True

    def _replay_backtest(self, batch_id):
        work = self._work_item(batch_id)
        batch = work['batch']
        if batch['status'] != 'running':
            return
        if batch['cursor'].get('replay_complete'):
            self._finish_backtest(batch_id)
            return
        if self._source('get_predictor', batch['predictor_id']) is None:
            self._mark_error(batch_id, '来源已停用或不再共享逐期预测，请核对后恢复')
            return
        if not batch['cursor'].get('replay_max_issue'):
            if not self._start_backtest(work) or not self._remaining():
                return
            work = self._work_item(batch_id)
            batch = work['batch']
        if batch.get('study') and batch['cursor'].get('evidence') is None:
            if not self._warm_evidence(work):return
            work=self._work_item(batch_id);batch=work['batch']
        cursor = dict(batch['cursor'])
        page = self._inputs(batch, 'draws_page', after_issue=cursor.get('scan_after_issue', ''),
                            before_issue=str(int(cursor['replay_max_issue']) + 1), limit=self.page_size, observed_at=self._now)
        if cursor.get('replay_require_coverage') or batch.get('history_input'):
            after=int(cursor.get('scan_after_issue') or 0)
            issues=[int(draw['issue_no']) for draw in page['items']]
            if (page['skip_counts'] or issues!=list(range(after+1,after+1+len(issues)))
                or (not issues and after<int(cursor['replay_max_issue']))
                or (not page['has_more'] and issues and issues[-1]<int(cursor['replay_max_issue']))):
                raise RuleLabError('replay_input_unavailable','重测区间开奖缺失或无效，已停止；不能缩短区间后声明完成',409)
        previous = cursor.get('last_issue_no')
        if previous and int(previous) < int(cursor['replay_max_issue']):
            first_issue = page['items'][0]['issue_no'] if page['items'] else None
            gap = first_issue is None or int(first_issue) > int(previous) + 1
            if gap and self._inputs(batch, 'get_draw_by_issue', previous, observed_at=self._now) is None:
                cursor['input_expired'] = True
                self._commit(work, cursor=cursor, progress={'status': 'error', 'error': '回放所需历史已被清理，请新建批次选择仍保留的日期',
                                                           'skip_counts_delta': {'input_expired': 1}})
                self._result.update(state='error', message='回放所需历史已被清理，请新建批次')
                return
        if not page['scanned_count']:
            self._finish_backtest(batch_id)
            return
        predictions = self._inputs(batch, 'get_predictions', batch['predictor_id'], [d['issue_no'] for d in page['items']], observed_at=self._now)
        if cursor.get('replay_require_coverage'):
            self._source('validate_replay_page',batch['predictor_id'],page['items'],predictions['items'],observed_at=self._now)
        study=batch.get('study')
        predictions={**predictions,'items':self._asof_predictions(predictions['items'],study,include_timing=_timing(batch))}
        cache_draws=[d for d in page['items'] if not study or _time(d['source_created_at'])<=_time(study['cutoff_at'])]
        if not self._commit(work, draws=cache_draws, predictions=predictions['items'], progress={'phase': 'replaying'}):
            return
        prediction_map = {p['issue_no']: p for p in predictions['items']}
        all_processed = True
        for draw in page['items']:
            if not self._remaining():
                all_processed = False
                break
            work = self._work_item(batch_id)
            if work['batch']['status'] != 'running':
                return
            cursor = dict(work['batch']['cursor'])
            local_date = _time(draw['open_at']).astimezone(SHANGHAI).date().isoformat()
            if local_date > batch['end_date']:
                self._finish_backtest(batch_id)
                return
            if _time(draw['open_at']) > self._reference or _time(draw['source_created_at']) > self._reference:
                # Historical upper bound only includes actually available results.
                return
            issue = draw['issue_no']
            prediction = prediction_map.get(issue)
            cursor.update(scan_after_issue=issue, last_issue_no=issue)
            if study and _time(draw['source_created_at'])>_time(study['cutoff_at']):
                if not self._commit(work,cursor=cursor,progress={'skip_counts_delta':{'after_study_cutoff':1}}):return
                self._advance_history(batch,study,draw,prediction)
                continue
            if _v2(batch) and local_date>=batch['start_date']:
                if not self._replay_execution_period(work,draw,prediction):return
                continue
            decision_at = _stamp(_time(draw['open_at']) - timedelta(seconds=40))
            round_mode=batch.get('risk_policy',{}).get('mode')=='round'
            continuous=bool(batch.get('continuation'))
            if continuous and cursor.get('simulation_time') and _time(decision_at)<_time(cursor['simulation_time']):
                raise RuleLabError('archive_conflict','开奖时间顺序倒退，已保留原进度并停止本段续算',409)
            settled_frontier=(cursor.get('retention_v1') or {}).get('settled_available_at')
            if continuous and settled_frontier and _time(decision_at)<_time(settled_frontier):
                raise RuleLabError('archive_conflict','已结结果晚于本期决策，已停止时间倒退的续算',409)
            if round_mode or continuous:
                self._settle_pending(batch_id,available_at=decision_at)
                # If the budget expired before due settlements could finish, retry
                # this same draw next tick. Advancing it would silently suppress an
                # otherwise valid entry because the prior decision is still pending.
                if not self._remaining():
                    return
                work=self._work_item(batch_id)
                if work['batch']['status']!='running':return
                cursor=dict(work['batch']['cursor'])
                cursor.update(scan_after_issue=issue,last_issue_no=issue,simulation_time=decision_at)
            decisions, outcomes, skips = [], [], {};features=None
            previous_issue = work['batch']['cursor'].get('last_issue_no')
            if previous_issue and int(issue) > int(previous_issue) + 1:
                skips['draw_gap'] = int(issue) - int(previous_issue) - 1
            if local_date < batch['start_date']:
                if not self._commit(work, cursor=cursor):return
                self._advance_history(batch,study,draw,prediction)
                continue
            source_metric='combo' if batch['metric']=='kill_group' else batch['metric']
            if not prediction or not prediction.get(source_metric):
                skips['missing_prediction'] = 1
            elif _time(prediction['created_at']) > _time(decision_at):
                skips['late_prediction'] = 1
            else:
                history = self._history(batch['predictor_id'], issue,study,batch=batch)
                if history:
                    cursor['history_floor_issue'] = history[0]['issue_no']
                if uses_entry_timing(batch.get('staking_policy')):
                    decisions,features,group_skips=self._timed_decisions(work,prediction,issue=issue,target_open_at=draw['open_at'])
                    skips.update(group_skips)
                else:
                    features = build_features(batch['metric'], history, decision_at=decision_at)
                    decisions = self._decisions(work, features, prediction, decided_at=decision_at, issue=issue,target_open_at=draw['open_at'])
                by_id = {e['id']: e for e in work['experiments']}
                outcomes = [] if round_mode or continuous else [self._outcome(by_id[d['experiment_id']], d, draw) for d in decisions]
            if study:
                timing={'include_timing':True} if uses_entry_timing(batch.get('staking_policy')) else {}
                cached=(self._inputs(batch,'input_evidence',batch['predictor_id'],issue,**timing)
                        if self._frozen_context(batch) else self.store.input_evidence(batch['predictor_id'],issue,**timing))
                if cached.get('prediction'):
                    cached['prediction']=self._asof_predictions([cached['prediction']],study,include_timing=uses_entry_timing(batch.get('staking_policy')))
                evidence=dict(cursor.get('evidence') or {})
                conflict=bool(evidence.get('conflict')) or bool(cached.get('draw') and cached['draw'].get('conflict'))
                prediction_cached=cached.get('prediction') or []
                conflict|=any(p.get('conflict') for p in prediction_cached)
                evidence.update(digest=evidence_step(evidence.get('digest'),{'kind':'period','draw':draw,'prediction':prediction,
                    'cached':cached,'features':features}),count=evidence.get('count',0)+1,
                    first_issue=evidence.get('first_issue') or issue,last_issue=issue,conflict=conflict)
                cursor['evidence']=evidence
            if not self._commit(work, cursor=cursor, decisions=decisions, outcomes=outcomes,
                                progress={'processed_issues_delta': 1, 'skip_counts_delta': skips, 'phase': 'replaying'}):
                return
            self._advance_history(batch,study,draw,prediction)
            if not round_mode and not continuous and self.store.get_pending_decisions(batch_id, limit=1):
                return
        if all_processed:
            work = self._work_item(batch_id)
            if work['batch']['status'] != 'running':
                return
            cursor = dict(work['batch']['cursor'])
            cursor['scan_after_issue'] = page['next_issue']
            skips = Counter(page['skip_counts'])
            # Missing/unusable prediction is counted per processed issue above. Page-level
            # prediction parse totals would depend on worker budget/restarts and page size.
            if not study and not batch.get('continuation'):skips+=Counter(predictions['skip_counts'])
            progress = {'skip_counts_delta': dict(skips)}
            if not page['has_more'] or (page['next_issue'].isdigit() and int(page['next_issue']) >= int(cursor['replay_max_issue'])):
                cursor['replay_complete']=True
            if self._commit(work, cursor=cursor, progress=progress) and cursor.get('replay_complete'):
                self._finish_backtest(batch_id)

    def tick(self, *, now=None):
        with self.store.worker_session():
            return self._tick(now=now)

    def _tick(self, *, now=None):
        started = time.monotonic()
        self._deadline = started + self.max_tick_seconds
        self._reference = _time(now) if now is not None else datetime.now(UTC)
        self._fixed_clock = now is not None
        self._now = _stamp(self._reference)
        self._cache, self._features, self._archives = {}, {}, {}
        self._experiment_config_cache = {}
        self._experiment_runtime_cache = {}
        self._history_windows = {}
        self._result = dict(processed_issues=0, inserted_decisions=0, settled=0, skipped=0,
                            captured_periods=0, capture_pending=False, maintenance_pending=False,
                            maintenance_rows=0, freed_bytes=0, state='idle', message='', elapsed_ms=0.0)
        self.store.observation_maintenance(now=self._now)
        try:
            maintenance=self.store.management_maintenance(now=self._now,limit=500,max_pages=256)
            self._result.update(maintenance_pending=maintenance['maintenance_pending'],
                                management_pending=maintenance['maintenance_pending'],
                                maintenance_rows=maintenance['processed_rows'],freed_bytes=maintenance['freed_bytes'])
            remaining=500-maintenance['processed_rows']
            if remaining>0:
                retained=self.store.retention_maintenance(now=self._now,limit=remaining)
                self._result['maintenance_rows']+=retained['processed_rows']
                self._result['maintenance_pending']|=retained['maintenance_pending']
                self._result['retention_phase']=retained['phase']
        except RuleLabError as exc:
            # Deletion/reclaim has independent durable progress. A busy job must
            # not prevent unrelated simulations from making use of this tick.
            self._result.update(maintenance_pending=True,maintenance_error=exc.message)
        self._prepare_history_inputs()
        self._capture_inputs()
        if self._remaining():
            self.store.prepare_due_appends(now=self._now,limit=10)
        cutoff=None
        if self.store.studies_need_cutoff():
            try:
                latest=self._source('latest_draw',observed_at=self._now)
                if latest and _time(latest['open_at'])<=self._reference and _time(latest['source_created_at'])<=self._reference:
                    cutoff={'issue_no':latest['issue_no'],'at':self._now}
                elif not latest:self._result.update(state='idle',message='比较队列等待有效历史开奖，尚未冻结共同截止')
            except RuleLabError as exc:self._result.update(state='error',message=exc.message)
        self.store.advance_studies(now=self._now,cutoff=cutoff)
        batches = self.store.list_work_batches()
        poll_live = self._last_live_poll is None or (self._reference - self._last_live_poll).total_seconds() >= 15
        if poll_live:
            self._last_live_poll = self._reference
        blocked = set()
        for batch in batches:
            if not self._remaining():
                break
            try:
                if poll_live:
                    if batch.get('continuation'):
                        self._settle_pending(batch['id'],available_at=batch['cursor'].get('simulation_time'))
                    elif batch['mode']=='backtest' and (batch.get('risk_policy',{}).get('mode')=='round' or _v2(batch)) and not batch['cursor'].get('replay_complete'):
                        if batch['cursor'].get('simulation_time'):
                            self._settle_pending(batch['id'],available_at=batch['cursor']['simulation_time'])
                    else:self._settle_pending(batch['id'])
            except RuleLabError as exc:
                blocked.add(batch['id'])
                if exc.code in ('not_found','deleting'):
                    continue
                self._result.update(state='resource_paused' if exc.code == 'storage_limit' else 'error', message=exc.message)
                if exc.code == 'storage_limit':
                    self._mark_error(batch['id'], exc.message, resource=True)
        for mode in ('live', 'backtest'):
            mode_batches = [b for b in batches if b['mode'] == mode]
            if mode == 'backtest':
                mode_batches.sort(key=lambda b: (b['id'] <= self._last_backtest_id, b['id']))
            for batch in mode_batches:
                if not self._remaining():
                    break
                if batch['id'] in blocked or batch['mode'] != mode or batch['status'] != 'running' or (mode == 'live' and not poll_live):
                    continue
                try:
                    if self.store.storage_status()['used_bytes'] >= self.store.budget_bytes * .8:
                        raise RuleLabError('storage_limit', '模拟存储接近预算上限，已暂停新模拟', 503)
                    if mode == 'live':
                        self._observe_live(batch['id'])
                    else:
                        self._last_backtest_id = batch['id']
                        self._replay_backtest(batch['id'])
                    if self._result['state'] == 'idle':
                        self._result['state'] = 'running'
                except RuleLabError as exc:
                    if exc.code in ('not_found','deleting'):
                        continue
                    self._result.update(state='resource_paused' if exc.code == 'storage_limit' else 'error', message=exc.message)
                    if exc.code == 'storage_limit':
                        self._mark_error(batch['id'], exc.message, resource=True)
                    elif exc.code=='replay_input_unavailable':
                        self._mark_error(batch['id'],exc.message)
                    elif exc.code=='source_unavailable' and exc.status==403:
                        self._mark_error(batch['id'],exc.message)
                    elif batch.get('continuation') and exc.code in ('archive_conflict','archive_corrupt','archive_gap'):
                        self._mark_error(batch['id'], exc.message)
                except (ValueError, TypeError, KeyError):
                    self._mark_error(batch['id'], '模拟输入或状态异常，请核对数据后恢复')
                    self._result.update(state='error', message='模拟输入或状态异常，已暂停相关批次')
        self.store.advance_studies(now=self._now,cutoff=cutoff)
        if self._remaining():
            self.store.prepare_due_appends(now=self._now,limit=10)
        self._processed_total += self._result['processed_issues']
        self._result['elapsed_ms'] = round((time.monotonic() - started) * 1000, 3)
        self.store.set_worker_status(dict(state=self._result['state'], message=self._result['message'],
                    last_tick_ms=self._result['elapsed_ms'], processed_issues=self._processed_total,
                    capture=self._result.get('capture'),maintenance_pending=self._result['maintenance_pending']), now=self._now)
        return self._result


def next_delay(result, *, active_backtest=False, failures=0, now=None):
    """Wake for due work, independent of one source's retry/repair backoff."""
    if failures:
        return min(60.0, 2 ** failures)
    if result.get('capture_pending') or active_backtest:
        return .25
    next_poll=(result.get('capture') or {}).get('next_poll_at')
    delay=15.0  # also bounds live polling, controls and worker heartbeats
    if result.get('maintenance_pending'):
        # User-requested deletion/reclamation and productive cleanup progress
        # quickly. A sweep over still-required input is quiet background work.
        delay=.25 if (result.get('management_pending') or result.get('maintenance_rows')
                      or result.get('freed_bytes')) else 5.0
    if next_poll:
        reference=_time(now) if now is not None else datetime.now(UTC)
        delay=min(delay,max(.25,(_time(next_poll)-reference).total_seconds()))
    return delay


def main():
    parser = argparse.ArgumentParser(description='轻量规则实验室模拟进程（不发送投注）')
    parser.add_argument('--once', action='store_true', help='仅执行一次有界工作周期')
    args = parser.parse_args()
    store = RuleLabStore()
    store.initialize()
    stopped = False
    def stop(signum, frame):
        nonlocal stopped
        stopped = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with (store.db_path.parent / 'worker.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('模拟进程已经运行')
        worker = RuleLabWorker(store, RuleLabSource())
        failures, last_message = 0, None
        while not stopped:
            try:
                result = worker.tick()
                message = (result['state'], result['message'])
                if message != last_message:
                    print(json.dumps({'state': message[0], 'message': message[1]}, ensure_ascii=False), flush=True)
                    last_message = message
                failures = min(failures + 1, 5) if result['state'] == 'error' else 0
                if args.once:
                    break
                active_backtest = any(b['mode'] == 'backtest' and b['status'] == 'running' for b in store.list_work_batches())
                delay = next_delay(result,active_backtest=active_backtest,failures=failures)
            except (RuleLabError, OSError) as exc:
                failures = min(failures + 1, 5)
                if failures == 1:
                    print(json.dumps({'state': 'error', 'message': '模拟进程暂不可用，保留进度后重试'}, ensure_ascii=False), flush=True)
                if args.once:
                    raise SystemExit(1) from exc
                delay = min(60.0, 2 ** failures)
            until = time.monotonic() + delay
            while not stopped and time.monotonic() < until:
                time.sleep(min(.25, max(0, until - time.monotonic())))


if __name__ == '__main__':
    main()
