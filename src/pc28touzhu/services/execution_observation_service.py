"""配对采集的所有权、双库协调、逐期比较与有界导出。"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import timedelta,timezone
from uuid import uuid4,UUID

from pc28touzhu.services import execution_observation as audit
from pc28touzhu.services.rule_lab_store import RuleLabError


MAX_SOURCE_DRAWS=5000
MAX_EXPORT_BYTES=64*1024*1024
_CN=timezone(timedelta(hours=8))
_CORE_FIELDS=('accepted','bet_value','planned_legs','stake_cents','feature_issue_no',
              'admission_day','accounting_day','net_cents','settlement_status','stop_reason','stop_scope')
_TIMING_FIELDS=('published_at','source_observed_at','source_available_at','decision_at',
                'draw_open_at','result_available_at','settled_at','processed_at')
_NON_ADMISSION_REASONS={'condition_unmatched','closed_window','prediction_missing','prediction_unavailable',
    'daily_risk_stopped','route_daily_risk_stopped','day_loss_limit','day_profit_target',
    'subscription_not_active','source_not_active','rule_not_active','cooldown'}


def _now():return audit.timestamp(audit.datetime.now(timezone.utc).isoformat())


def _error(code,message,status=409):raise RuleLabError(code,message,status)


def _id(value):
    if type(value) is not int or not 1<=value<=9007199254740991:_error('invalid_input','编号须为正整数',400)
    return value


def _uuid(value):
    try:
        if not isinstance(value,str) or str(UUID(value))!=value:raise ValueError()
    except (ValueError,TypeError,AttributeError):_error('invalid_input','采集编号无效',400)
    return value


def _reason(value):
    return {'daily_profit_target':'day_profit_target','daily_loss_limit':'day_loss_limit',
            'profit_target_hit':'round_profit_target','loss_limit_hit':'round_loss_limit',
            'profit_target':'round_profit_target','loss_limit':'round_loss_limit'}.get(value,value or '')


class ExecutionObservationService:
    def __init__(self,lab_service):
        self.lab=lab_service;self.store=lab_service.store;self.repo=lab_service.platform_repository
        if self.repo is None:_error('service_unavailable','执行账本不可用',503)

    def _owned(self,user_id,session_id):
        _id(user_id);_uuid(session_id)
        with self.repo._connect() as conn:row=audit.get_session(conn,session_id)
        if not row or row['user_id']!=user_id:_error('not_found','采集会话不存在',404)
        return row

    def _pair(self,row):
        with self.store._connect() as conn:other=audit.get_session(conn,row['id'])
        if other and other['user_id']!=row['user_id']:other=None
        return other

    @staticmethod
    def _same_pair(row,other):
        fields=('id','user_id','batch_id','experiment_id','rule_id','subscription_id','route_id','metric',
                'config_hash','source_hash','config_json','started_at','ends_at','expires_at')
        return bool(other and all(row[key]==other[key] for key in fields))

    def _public(self,row,other):
        paired=self._same_pair(row,other) and (row['state']==other['state'] or
            {row['state'],other['state']} <= {'active','incomplete','draining'})
        state=row['state']
        if row['state']=='incomplete' or other and other['state']=='incomplete':state='incomplete'
        elif not paired and state!='pending':state='incomplete'
        now=_now()
        if state=='pending' and now>=row['prepared_until']:state='incomplete'
        if state=='active' and now>=row['ends_at']:state='draining'
        if now>=row['expires_at']:state='incomplete'
        config=json.loads(row['config_json'])
        item={key:row[key] for key in ('id','batch_id','experiment_id','rule_id','subscription_id','route_id','metric',
            'started_at','ends_at','expires_at','created_at','stopped_at')}
        item.update(state=state,paired=paired,enabled=paired and (audit.collecting(row,now) or audit.collecting(other,now)),
            start_issue_no=config.get('start_issue_no'),config=config,
            sides={'rule':dict(state=row['state'],rows=row['row_count'],bytes=row['byte_count'],
                               reason=row['incomplete_reason'],last_issue_no=row['last_issue_no']),
                   'lab':dict(state=other['state'],rows=other['row_count'],bytes=other['byte_count'],
                              reason=other['incomplete_reason'],last_issue_no=other['last_issue_no']) if other else None})
        with self.repo._connect() as conn:lease=audit.trial_lease(conn,user_id=row['user_id'],rule_id=row['rule_id'])
        item['trial']=dict(run_until=lease['run_until'],expired=now>=lease['run_until']) if lease else None
        return item

    def list(self,user_id,*,batch_id=None,experiment_id=None,limit=20):
        _id(user_id)
        if type(limit) is not int or not 1<=limit<=50:_error('invalid_input','每页最多50组采集',400)
        clauses=['user_id=?'];params=[user_id]
        for key,value in (('batch_id',batch_id),('experiment_id',experiment_id)):
            if value is not None:clauses.append(key+'=?');params.append(_id(value))
        with self.repo._connect() as conn:
            rows=[dict(r) for r in conn.execute('SELECT * FROM execution_observation_sessions WHERE '+' AND '.join(clauses)+' ORDER BY created_at DESC,id LIMIT ?',params+[limit])]
        items=[self._public(row,self._pair(row)) for row in rows]
        return dict(enabled=any(item['enabled'] for item in items),items=items,
                    limits=dict(default_days=3,max_days=7,max_active_pairs=audit.MAX_ACTIVE_SESSIONS,
                                max_rows=audit.MAX_ROWS*2,max_bytes=audit.MAX_BYTES*2,retention_days=audit.RETENTION_DAYS))

    def _definition(self,user_id,payload):
        from pc28touzhu.services.rule_lab_auto_trigger import rule_origin,_public_source_identity
        from pc28touzhu.services.rule_lab_favorites import definition
        rule=self.repo.get_auto_trigger_rule(payload['rule_id'])
        if not rule or rule['user_id']!=user_id:_error('not_found','规则不存在',404)
        with self.store._connect() as conn:
            batch=conn.execute('SELECT * FROM lab_batches WHERE id=? AND user_id=?',(payload['batch_id'],user_id)).fetchone()
            exp=conn.execute('SELECT * FROM lab_experiments WHERE id=? AND batch_id=?',(payload['experiment_id'],payload['batch_id'])).fetchone()
            if not batch or not exp:_error('not_found','实验不存在',404)
            batch,exp=dict(batch),dict(exp);frozen=definition(batch,exp)
            frozen.setdefault('staking_policy',{})
            pending=conn.execute('SELECT 1 FROM lab_decisions WHERE experiment_id=? LIMIT 1',(exp['id'],)).fetchone()
        origin=rule_origin(self.repo,user_id,rule['id'],store=self.store).get('origin')
        if not origin or origin['source_batch_id']!=batch['id'] or origin['source_experiment_id']!=exp['id']:
            _error('origin_mismatch','请选择由本实验完整生成的规则')
        saved=origin['snapshot']
        if origin['adoption_mode']!='experiment_settings' or origin['condition_changed'] or origin['execution_changed'] or saved.get('differences'):
            _error('configuration_mismatch','仅支持完整采用实验配置且当前配置一致的新规则')
        if audit.digest(saved['experiment'])!=audit.digest(frozen):_error('configuration_mismatch','实验定义已变化，请重新生成规则')
        funds=frozen.get('staking_policy') or {}
        if (batch['mode']!='live' or batch['metric'] not in ('big_small','odd_even') or
                frozen['risk_policy'].get('execution_contract_version')!=2 or
                rule['daily_risk_control'].get('execution_contract_version')!=2 or
                funds.get('mode','fixed')!='fixed' or funds.get('entry',{}).get('enabled') or
                frozen['condition']['type'] not in ('always','miss_streak','hit_streak') or
                rule.get('trigger_mode')!='condition' or len(rule.get('conditions',[]))!=1 or rule.get('guard_groups') or
                len(rule.get('routes',[]))!=1 or len(rule.get('subscription_ids',[]))!=1):
            _error('unsupported_pair','当前支持大小/单双、均注、无条件或连中连错条件的单实验单规则单方案单目标配对')
        stats=json.loads(exp['stats_json'])
        if batch['processed_issues'] or pending or stats.get('trigger_count') or stats.get('settled_count'):
            _error('initial_baseline_not_empty','请先创建空的实时实验，再开启配对采集')
        with self.repo._connect() as conn:
            if conn.execute('SELECT 1 FROM subscription_progression_events WHERE auto_trigger_rule_id=? LIMIT 1',(rule['id'],)).fetchone():
                _error('initial_baseline_not_empty','规则已有执行记录，请从空实验重新完整生成规则')
            if conn.execute('SELECT 1 FROM auto_trigger_rule_runs WHERE rule_id=? LIMIT 1',(rule['id'],)).fetchone():
                _error('initial_baseline_not_empty','规则已有运行轮次，不能作为零基线配对')
        route=rule['routes'][0];sub=self.repo.get_subscription(rule['subscription_ids'][0])
        if not sub or sub['user_id']!=user_id:_error('not_found','方案不存在',404)
        source=self.repo.get_source(sub['source_id']);identity=_public_source_identity(source)
        if not identity or identity['predictor_id']!=batch['predictor_id']:_error('source_mismatch','实验与规则的预测来源不一致')
        if not self.lab.source.get_predictor(batch['predictor_id']):_error('source_unavailable','预测来源暂不可用',503)
        return batch,exp,frozen,rule,route,sub,identity

    def create(self,user_id,payload):
        fields={'batch_id','experiment_id','rule_id','duration_days','request_id'}
        if not isinstance(payload,dict) or set(payload)!=fields:_error('invalid_input','配对请求字段不完整或包含额外字段',400)
        for key in ('batch_id','experiment_id','rule_id'):_id(payload[key])
        if type(payload['duration_days']) is not int or not 1<=payload['duration_days']<=7:_error('invalid_input','采集时长须为1至7天',400)
        request_id=payload['request_id']
        if not isinstance(request_id,str) or not audit._KEY.fullmatch(request_id) or len(request_id)>96:_error('invalid_input','请求标识无效',400)
        request_hash=audit.digest(payload);now=_now()
        with self.repo._connect() as conn:
            existing=conn.execute('SELECT * FROM execution_observation_sessions WHERE user_id=? AND request_id=?',(user_id,request_id)).fetchone()
        if existing:
            row=dict(existing)
            if row['request_hash']!=request_hash:_error('request_conflict','同一请求标识不能修改配对配置')
            if row['state']=='pending' or (self._pair(row) or {}).get('state')=='pending':self._activate_pair(row,now)
            row=self._owned(user_id,row['id'])
            return dict(created=False,session=self._public(row,self._pair(row)))
        batch,exp,frozen,rule,route,sub,identity=self._definition(user_id,payload)
        draw=self.lab.source.latest_draw(observed_at=now)
        if not draw or max(audit._moment(draw['open_at']),audit._moment(draw['source_created_at']))>audit._moment(now):
            _error('source_clock_unavailable','等待已可见的有效最新开奖后再开启采集',503)
        if not 0<=(audit._moment(now)-audit._moment(draw['open_at'])).total_seconds()<210:
            _error('source_clock_unavailable','最新开奖时钟已过期，请稍后重试',503)
        ids=dict(user_id=user_id,batch_id=batch['id'],experiment_id=exp['id'],rule_id=rule['id'],
                 subscription_id=sub['id'],route_id=route['id'])
        with self.repo._connect() as conn:rule_hash=audit.configuration_fingerprint(conn,dict(ids,side='rule'))
        with self.store._connect() as conn:lab_hash=audit.configuration_fingerprint(conn,dict(ids,side='lab'))
        config=dict(metric=batch['metric'],stake_cents=batch['stake_cents'],execution_contract_version=2,
                    predictor_id=batch['predictor_id'],source_id=sub['source_id'],target_id=route['delivery_target_id'],
                    lab_hash=lab_hash,rule_hash=rule_hash,start_issue_no=str(int(draw['issue_no'])+1),
                    initial_capital_cents=round((frozen.get('staking_policy') or {}).get('initial_capital',0)*100),
                    condition={key:frozen['condition'].get(key) for key in audit._CONDITION_FIELDS})
        target=self.repo.get_delivery_target(route['delivery_target_id']) or {}
        config['protocol_mode']=(target.get('betting_protocol') or {}).get('mode','legacy')
        ends=audit.timestamp((audit._moment(now)+timedelta(days=payload['duration_days'])).isoformat())
        with self.repo._connect() as conn:
            try:
                row=audit.prepare_session(conn,session_id=str(uuid4()),**ids,metric=batch['metric'],side='rule',
                    request_id=request_id,request_hash=request_hash,config_hash=audit.digest(config),source_hash=audit.digest(identity),
                    config=config,started_at=now,ends_at=ends,now=now)
            except ValueError as exc:
                _error('capture_capacity' if 'capacity' in str(exc) else 'capture_conflict','采集数量已满或该配对已有采集，请先停止已有采集')
        self._activate_pair(row,now)
        row=self._owned(user_id,row['id'])
        return dict(created=True,session=self._public(row,self._pair(row)))

    def _activate_pair(self,row,now):
        if now>=row['prepared_until']:
            self._mark_pair(row,'preparation_expired',now);return
        try:
            other=self._pair(row)
            if (row['row_count'] or other and other['row_count']) and (not other or row['state']!=other['state']):
                self._mark_pair(row,'initial_baseline_incomplete',now);return
            if other and not self._same_pair(row,other):
                self._mark_pair(row,'pair_definition_mismatch',now);return
            if row['state']=='pending' and (other is None or other['state']=='pending'):
                try:
                    self._definition(row['user_id'],row)
                except RuleLabError as exc:
                    self._mark_pair(row,'initial_baseline_incomplete' if exc.code=='initial_baseline_not_empty' else 'configuration_changed',now)
                    return
            keys=('user_id','batch_id','experiment_id','rule_id','subscription_id','route_id','metric','request_id',
                  'request_hash','config_hash','source_hash','started_at','ends_at')
            with self.store._connect(write=True) as conn:
                audit.prepare_session(conn,session_id=row['id'],side='lab',config=json.loads(row['config_json']),now=row['created_at'],
                                      **{key:row[key] for key in keys})
                audit.activate_session(conn,row['id'],now=now)
            with self.repo._connect() as conn:audit.activate_session(conn,row['id'],now=now)
        except (sqlite3.Error,RuleLabError,OSError,ValueError):
            _error('pair_initialization_incomplete','配对准备尚未完成，请使用原请求重试；当前不能作为完整证据',503)

    def _mark_pair(self,row,reason,now):
        for database in ('rule','lab'):
            try:
                context=self.repo._connect() if database=='rule' else self.store._connect(write=True)
                with context as conn:audit.mark_incomplete(conn,row['id'],reason,now=now)
            except (sqlite3.Error,RuleLabError):audit._remember_failure(row['id'])

    def stop(self,user_id,session_id,payload):
        if payload!={}:_error('invalid_input','停止采集不接受额外字段',400)
        row=self._owned(user_id,session_id);now=_now()
        with self.repo._connect() as conn:audit.stop_session(conn,session_id,now=now)
        with self.store._connect(write=True) as conn:
            if audit.get_session(conn,session_id):audit.stop_session(conn,session_id,now=now)
        row=self._owned(user_id,session_id)
        return dict(session=self._public(row,self._pair(row)))

    def set_trial(self,user_id,session_id,payload):
        row=self._owned(user_id,session_id);other=self._pair(row);now=_now()
        if not isinstance(payload,dict) or set(payload)!={'run_until'}:_error('invalid_input','截止设置只接受run_until',400)
        try:until=audit.timestamp(payload['run_until'])
        except (ValueError,TypeError,OverflowError):_error('invalid_input','截止时间须包含明确时区',400)
        with self.repo._connect() as conn:existing=audit.trial_lease(conn,user_id=user_id,rule_id=row['rule_id'])
        if existing and existing['run_until']==until:
            return dict(session=self._public(row,other))
        if not 0<(audit._moment(until)-audit._moment(now)).total_seconds()<=7*86400:
            _error('invalid_input','试跑截止须在未来且不超过7天',400)
        if not self._same_pair(row,other):_error('pair_not_ready','请先完成实验与规则配对')
        with self.repo.transaction() as unit:
            rule=unit.get_auto_trigger_rule(row['rule_id'])
            origin=unit.get_auto_trigger_lab_origin(user_id,row['rule_id'])
            if (not rule or rule['user_id']!=user_id or rule['daily_risk_control'].get('execution_contract_version')!=2
                    or len(rule.get('routes',[]))!=1 or len(rule.get('subscription_ids',[]))!=1 or not origin
                    or origin['source_experiment_id']!=row['experiment_id']):
                _error('unsupported_trial','仅支持已配对的当前口径单目标规则')
            unit._transaction_connection.execute('''INSERT INTO execution_trial_leases(rule_id,user_id,run_until,created_at,updated_at)
                VALUES(?,?,?,?,?) ON CONFLICT(rule_id) DO UPDATE SET run_until=excluded.run_until,updated_at=excluded.updated_at''',
                (row['rule_id'],user_id,until,now,now))
        return dict(session=self._public(row,other))

    def _source_boundary(self,row,now):
        config=json.loads(row['config_json']);first=int(config['start_issue_no'])
        cutoff=min(audit._moment(now),audit._moment(row['ends_at']))
        if row.get('stopped_at'):cutoff=min(cutoff,audit._moment(row['stopped_at']))
        ended=audit._moment(now)>=audit._moment(row['ends_at']) or bool(row.get('stopped_at'))
        previous=first-2;last=first-1;after=str(max(0,first-2)).zfill(len(str(first)));scanned=0;reasons=[];last_available=None;seen_after=False
        try:
            while scanned<MAX_SOURCE_DRAWS:
                page=self.lab.source.draws_page(after_issue=after,limit=200,observed_at=now)
                if page.get('skip_counts'):reasons.append('source_coverage_unavailable')
                reached=False
                for draw in page['items']:
                    issue=int(draw['issue_no'])
                    available=max(audit._moment(draw['open_at']),audit._moment(draw['source_created_at']))
                    if issue!=previous+1:reasons.append('source_draw_gap')
                    if available>cutoff:reached=True;seen_after=True;break
                    previous=issue;last=issue;last_available=available
                scanned+=page['scanned_count']
                if reached or not page['has_more']:break
                after=page['next_issue']
            else:reasons.append('source_scan_budget_reached')
        except (RuleLabError,ValueError,TypeError,AttributeError,sqlite3.Error):reasons.append('source_coverage_unavailable')
        if last_available is None or (cutoff-last_available).total_seconds()>210:
            reasons.append('source_coverage_stale')
        if ended and not seen_after and last_available is not None and cutoff>last_available:
            # 需读到窗口末端之后的真实开奖，证明来源确实跨过结束边界。
            reasons.append('source_end_boundary_unconfirmed')
        return dict(first=first,closed_until=last+1 if ended else last,last_candidate=last+1,
                    ended=ended,cutoff=audit.timestamp(cutoff.isoformat()),reasons=reasons)

    def _refresh(self,row,now):
        other=self._pair(row)
        for side,session in (('rule',row),('lab',other)):
            if not session:continue
            context=self.repo._connect() if side=='rule' else self.store._connect(write=True)
            with context as conn:
                audit.check_configuration(conn,session,now=now)
                if session['state']=='pending' and now>=session['prepared_until']:
                    audit.mark_incomplete(conn,session['id'],'preparation_expired',now=now)
                if now>=session['expires_at']:audit.mark_incomplete(conn,session['id'],'evidence_expired',now=now)
                elif now>=session['ends_at']:
                    conn.execute("UPDATE execution_observation_sessions SET state='draining',updated_at=? WHERE id=? AND state='active'",(now,session['id']))
        row=self._owned(row['user_id'],row['id'])
        return row,self._pair(row)

    def _events(self,side,session_id,max_id):
        # 每页释放连接，避免慢客户端长期持有业务库读事务。
        cursor_issue=0;cursor_id=0
        while True:
            context=self.repo._connect() if side=='rule' else self.store._connect()
            with context as conn:
                page=[dict(r) for r in conn.execute('''SELECT * FROM execution_observation_events WHERE session_id=? AND id<=?
                    AND (CAST(issue_no AS INTEGER)>? OR (CAST(issue_no AS INTEGER)=? AND id>?)) ORDER BY CAST(issue_no AS INTEGER),id LIMIT 200''',
                    (session_id,max_id,cursor_issue,cursor_issue,cursor_id))]
            if not page:return
            for row in page:
                row['payload']=audit._payload(row['phase'],json.loads(row.pop('payload_json')))
                yield row
            cursor_issue,cursor_id=int(page[-1]['issue_no']),page[-1]['id']

    def _periods(self,side,row,max_id,cutoff):
        current=None;fold=None
        for event in self._events(side,row['id'],max_id):
            if event['phase'] in ('integrity','coverage'):continue
            if event['phase'] in ('candidate','admission') and event['observed_at']>cutoff:continue
            issue=event['issue_no'];payload=event['payload']
            if issue!=current:
                if fold is not None:yield current,fold
                current=issue;fold=dict(candidate=None,evaluated_candidate=None,source=None,admission=None,
                    settlement=None,delivery=[],accepted_ids=set(),latest_status=None,latest_status_at=None)
            if event['phase']=='candidate':
                if payload.get('reason')=='source_observed':fold['source']=payload
                else:
                    fold['candidate']=payload
                    if payload.get('condition_evaluated'):fold['evaluated_candidate']=payload
            elif event['phase']=='admission':
                if payload.get('accepted'):
                    fold['admission']=payload;fold['accepted_ids'].add(event['event_key'])
                elif not (fold['admission'] or {}).get('accepted'):fold['admission']=payload
            elif event['phase']=='settlement':fold['settlement']=payload
            elif event['phase']=='delivery':
                if len(fold['delivery'])<16:fold['delivery'].append(payload)
                else:fold['delivery'][-1]=payload
            if event['phase'] in ('candidate','admission') and payload.get('reason')!='source_observed':
                if fold['latest_status_at'] is None or event['observed_at']>=fold['latest_status_at']:
                    fold['latest_status']=payload;fold['latest_status_at']=event['observed_at']
        if fold is not None:yield current,fold

    @staticmethod
    def _canonical(fold):
        if fold is None:return None
        candidate=fold['candidate'] or {};admission=fold['admission'] or {};settlement=fold['settlement'] or {};source=fold.get('source') or candidate
        evaluated=fold.get('evaluated_candidate') or candidate
        accepted=admission.get('accepted') if type(admission.get('accepted')) is bool else None
        if not admission and not settlement and not fold['delivery']:
            evidence=evaluated if evaluated.get('condition_evaluated') else candidate
            if evidence.get('reason') in _NON_ADMISSION_REASONS and not evidence.get('continuing'):accepted=False
        selected=admission or evaluated
        latest=fold.get('latest_status') or candidate or admission
        # A later status explains a rejected candidate. It cannot rewrite an
        # accepted decision or its financial settlement.
        final=settlement or (admission if accepted else latest)
        risk=final.get('risk_day') or {}
        stop=_reason(settlement.get('stop_reason') or risk.get('stop_reason'))
        value=dict(accepted=accepted,bet_value=admission.get('bet_value') if accepted else None,
            planned_legs=admission.get('planned_legs') if accepted else [],stake_cents=admission.get('stake_cents') if accepted else 0,
            feature_issue_no=selected.get('feature_issue_no'),admission_day=admission.get('admission_day') if accepted else None,
            accounting_day=settlement.get('accounting_day'),net_cents=settlement.get('net_cents'),
            settlement_status=settlement.get('status'),stop_reason=stop,
            stop_scope=settlement.get('stop_scope') or ('day' if risk.get('stop_reason') else ''),
            condition_evaluated=evaluated.get('condition_evaluated') is True,
            condition_matched=evaluated.get('condition_matched'),condition_value=evaluated.get('condition_value'),
            continuing=evaluated.get('continuing',False),decision_at=selected.get('decision_at'),
            decision_reason=selected.get('reason'),decision_risk_day=selected.get('risk_day') or {},
            final_reason=final.get('status') or final.get('reason'),
            final_observed_at=(settlement.get('processed_at') or settlement.get('settled_at')) if settlement else
                admission.get('decision_at') if accepted else fold.get('latest_status_at'),
            settled_at=settlement.get('settled_at'),processed_at=settlement.get('processed_at'),
            published_at=source.get('published_at'),source_observed_at=source.get('source_observed_at'),
            source_available_at=source.get('source_available_at'),draw_open_at=settlement.get('draw_open_at'),
            result_available_at=settlement.get('result_available_at'),
            risk_day={key:risk[key] for key in ('net_cents','settled_count','hit_count','miss_count','refund_count') if key in risk},
            funds=settlement.get('funds') or admission.get('funds') or {},
            rejection_reason=admission.get('reason') or candidate.get('reason'),delivery=fold['delivery'],
            covered=bool(fold['candidate'] or fold['admission']),multiple_admissions=len(fold['accepted_ids'])>1)
        return value

    @staticmethod
    def _required_evidence(fold):
        if fold is None:return []
        reasons=[];candidate=fold['candidate'];admission=fold['admission'];settlement=fold['settlement']
        if candidate is not None:
            if type(candidate.get('condition_evaluated')) is not bool or not candidate.get('reason'):
                reasons.append('candidate_fields_missing')
            if candidate.get('condition_evaluated') and type(candidate.get('condition_matched')) is not bool:
                reasons.append('candidate_fields_missing')
        if admission is not None:
            if type(admission.get('accepted')) is not bool:reasons.append('admission_fields_missing')
            if admission.get('accepted'):
                required=('stake_cents','bet_value','planned_legs','decision_at','feature_issue_no','admission_day')
                legs=admission.get('planned_legs') or []
                amount=admission.get('stake_cents')
                if (any(admission.get(key) in (None,'',[]) for key in required) or type(amount) is not int or amount<=0
                        or sum(leg.get('stake_cents',0) for leg in legs)!=amount):reasons.append('admission_fields_missing')
        if settlement is not None:
            if any(key not in settlement for key in ('status','net_cents','stop_reason','stop_scope')):
                reasons.append('settlement_fields_missing')
            if settlement.get('status')=='settled':
                if any(settlement.get(key) in (None,'') for key in ('accounting_day','settled_at','draw_open_at','result_available_at')):
                    reasons.append('settlement_fields_missing')
                if type(settlement.get('net_cents')) is not int:reasons.append('settlement_fields_missing')
                risk=settlement.get('risk_day') or {}
                if any(type(risk.get(key)) is not int for key in ('net_cents','settled_count','hit_count','miss_count','refund_count')):
                    reasons.append('risk_day_evidence_missing')
        return reasons

    def _business_coverage(self,row,other,max_ids,days,boundary):
        reasons=[]
        cutoff=boundary['cutoff']
        with self.repo._connect() as conn:
            query='''SELECT e.id,e.status,e.issue_no,e.net_delta,e.accounting_stat_date FROM subscription_progression_events e
                WHERE e.auto_trigger_rule_id=? AND e.subscription_id=? AND e.auto_trigger_route_id=?
                AND julianday(e.created_at)>=julianday(?) AND julianday(e.created_at)<julianday(?) ORDER BY e.id LIMIT 5001'''
            events=conn.execute(query,(row['rule_id'],row['subscription_id'],row['route_id'],row['started_at'],cutoff)).fetchall()
            if len(events)>5000:return ['business_scan_budget_reached']
            for event in events:
                admission=conn.execute("SELECT 1 FROM execution_observation_events WHERE session_id=? AND id<=? AND event_key=?",
                    (row['id'],max_ids['rule'],'admission:event:'+str(event['id']))).fetchone()
                if not admission:reasons.append('rule_admission_evidence_missing');break
                if event['status'] in ('settled','void','reset'):
                    fact=conn.execute('SELECT payload_json FROM execution_observation_events WHERE session_id=? AND id<=? AND event_key=?',
                        (row['id'],max_ids['rule'],'settlement:event:%s:%s'%(event['id'],event['status']))).fetchone()
                    if not fact:reasons.append('rule_settlement_evidence_missing');break
                    value=json.loads(fact[0])
                    if event['status']=='settled' and (value.get('net_cents')!=round(event['net_delta']*100) or value.get('accounting_day')!=event['accounting_stat_date']):
                        reasons.append('rule_settlement_evidence_mismatch');break
            missing=conn.execute('''SELECT 1 FROM execution_attempts a JOIN execution_jobs j ON j.id=a.job_id
                JOIN subscription_progression_events e ON e.id=j.progression_event_id
                WHERE e.auto_trigger_rule_id=? AND julianday(e.created_at)>=julianday(?) AND julianday(e.created_at)<julianday(?)
                AND NOT EXISTS(SELECT 1 FROM execution_observation_events o WHERE o.session_id=? AND o.id<=?
                               AND o.event_key='delivery:attempt:'||a.id) LIMIT 1''',
                (row['rule_id'],row['started_at'],cutoff,row['id'],max_ids['rule'])).fetchone()
            if missing:reasons.append('delivery_evidence_missing')
            actual_days={}
            for event in events:
                if event['status']!='settled' or int(event['issue_no'])>boundary['closed_until']:continue
                day=event['accounting_stat_date'];entry=actual_days.setdefault(day,dict(stat_date=day,net_cents=0,settled_count=0))
                entry['net_cents']+=round(event['net_delta']*100);entry['settled_count']+=1
            if actual_days!=days['rule']:reasons.append('rule_daily_evidence_mismatch')
            later=conn.execute('SELECT 1 FROM subscription_progression_events WHERE auto_trigger_rule_id=? AND CAST(issue_no AS INTEGER)>? AND status=\'settled\' LIMIT 1',
                               (row['rule_id'],boundary['closed_until'])).fetchone()
            if not later:
                ledger={r['stat_date']:dict(stat_date=r['stat_date'],net_cents=r['financial_net_cents'],
                    settled_count=r['financial_hit_count']+r['financial_miss_count']+r['financial_refund_count']) for r in conn.execute(
                    'SELECT * FROM auto_trigger_risk_days WHERE rule_id=? AND route_id=0 AND financial_hit_count+financial_miss_count+financial_refund_count>0',(row['rule_id'],))}
                if ledger!=days['rule']:reasons.append('rule_risk_ledger_mismatch')
        if other:
            with self.store._connect() as conn:
                exp=conn.execute('SELECT stats_json,last_decided_issue,last_settled_issue FROM lab_experiments WHERE id=?',(row['experiment_id'],)).fetchone()
                if not exp:return reasons+['lab_experiment_missing']
                stats=json.loads(exp['stats_json'])
                count=conn.execute("SELECT COUNT(*) FROM execution_observation_events WHERE session_id=? AND id<=? AND phase='admission' AND json_extract(payload_json,'$.accepted')=1",(row['id'],max_ids['lab'])).fetchone()[0]
                # 全新基线且仍在窗口内时，原实验累计触发数必须一一有证据。
                if int(exp['last_decided_issue'] or 0)<=boundary['last_candidate'] and count!=stats.get('trigger_count',0):reasons.append('lab_admission_evidence_missing')
                if int(exp['last_settled_issue'] or 0)<=boundary['closed_until']:
                    actual={r['stat_date']:dict(r) for r in conn.execute('SELECT stat_date,net_cents,settled_count FROM lab_daily WHERE experiment_id=? AND settled_count>0',(row['experiment_id'],))}
                    if actual!=days['lab']:reasons.append('lab_daily_evidence_mismatch')
        return reasons

    def detail(self,user_id,session_id,*,limit=50,cursor=None):
        if type(limit) is not int or not 1<=limit<=200:_error('invalid_input','每页最多200期',400)
        if cursor is not None and (not isinstance(cursor,str) or not cursor.isascii() or not cursor.isdigit()):_error('invalid_input','分页游标无效',400)
        now=_now();row,other=self._refresh(self._owned(user_id,session_id),now)
        boundary=self._source_boundary(row,now);reasons=list(boundary['reasons']);public=self._public(row,other)
        if not self._same_pair(row,other):reasons.append('pair_side_missing_or_mismatched')
        for session in (row,other):
            if session and session['incomplete_reason']:reasons.append(session['incomplete_reason'])
        if row['state']=='pending' or other and other['state']=='pending':reasons.append('pair_not_active')
        max_ids={};snapshot_counts={}
        for side in ('lab','rule'):
            context=self.store._connect() if side=='lab' else self.repo._connect()
            with context as conn:
                snapshot=conn.execute('SELECT COALESCE(MAX(id),0),COUNT(*) FROM execution_observation_events WHERE session_id=?',(session_id,)).fetchone()
                max_ids[side],snapshot_counts[side]=snapshot
        streams={side:iter(self._periods(side,row,max_ids[side],boundary['cutoff'])) for side in ('lab','rule')}
        heads={side:next(stream,None) for side,stream in streams.items()}
        items=[];next_cursor=None;differences=timing=candidates=unsettled=gaps=0;first_difference=None
        days={'lab':{},'rule':{}};settled={'lab':0,'rule':0};accepted={'lab':0,'rule':0}
        remote_counts={'confirmed':0,'unknown':0,'rejected':0}
        source_first=boundary['first'];source_last=boundary['closed_until']
        if source_last-source_first>MAX_SOURCE_DRAWS:reasons.append('candidate_budget_reached');source_last=source_first-1
        expected_issue=source_first
        while expected_issue<=source_last or any(heads.values()):
            existing=[int(head[0]) for head in heads.values() if head]
            issue=min(existing+([expected_issue] if expected_issue<=source_last else []))
            pair={};folds={}
            for side in ('lab','rule'):
                head=heads[side]
                fold=head[1] if head and int(head[0])==issue else None
                folds[side]=fold;pair[side]=self._canonical(fold)
                if fold is not None:heads[side]=next(streams[side],None)
            closed=issue<=source_last and issue>=source_first
            fields=[];row_reasons=[]
            if closed:
                candidates+=1
                if not all(value and value['covered'] for value in pair.values()):row_reasons.append('candidate_coverage_gap')
                if any(value and value['multiple_admissions'] for value in pair.values()):row_reasons.append('multiple_admissions')
                for fold in folds.values():row_reasons.extend(self._required_evidence(fold))
                for side,value in pair.items():
                    if not value:continue
                    if value['accepted'] is None:row_reasons.append('admission_evidence_missing')
                    if value['accepted']:
                        accepted[side]+=1
                        if not value['feature_issue_no']:row_reasons.append('admission_cutoff_unavailable')
                        if not value['settlement_status']:unsettled+=1
                    if value['settlement_status']=='settled':
                        settled[side]+=1;day=value['accounting_day']
                        if not day or value['net_cents'] is None:row_reasons.append('settlement_fields_missing')
                        else:
                            entry=days[side].setdefault(day,dict(stat_date=day,net_cents=0,settled_count=0))
                            entry['net_cents']+=value['net_cents'];entry['settled_count']+=1
                    if side=='rule' and value['accepted']:
                        delivery=next((item for item in reversed(value['delivery']) if not item.get('ignored')),None)
                        state=(delivery or {}).get('acceptance_status')
                        remote_counts['confirmed' if state=='accepted' else 'rejected' if state=='rejected' else 'unknown']+=1
                left,right=pair['lab'],pair['rule']
                if left and right:
                    known=left['accepted'] is not None and right['accepted'] is not None
                    if known and left['accepted']!=right['accepted']:fields=['accepted']
                    elif known:
                        keys=_CORE_FIELDS
                        if left['accepted'] and not (left['settlement_status'] and right['settlement_status']):
                            keys=[key for key in keys if key not in ('stop_reason','stop_scope','accounting_day','net_cents','settlement_status')]
                        fields=[key for key in keys if left[key] is not None and right[key] is not None and left[key]!=right[key]]
                    if known and left['condition_evaluated'] and right['condition_evaluated'] and not (left['continuing'] or right['continuing']):
                        fields.extend(key for key in ('condition_matched','condition_value') if left[key] is not None and right[key] is not None and left[key]!=right[key])
                    if left['settlement_status'] and right['settlement_status']:
                        for key in set(left['risk_day'])&set(right['risk_day']):
                            if left['risk_day'][key]!=right['risk_day'][key]:fields.append('risk_day.'+key)
                    if json.loads(row['config_json']).get('initial_capital_cents') and left['accepted'] and right['accepted']:
                        for key in ('balance_cents','reserved_cents','available_cents'):
                            if key not in left['funds'] or key not in right['funds']:row_reasons.append('funding_evidence_missing')
                            elif left['funds'][key]!=right['funds'][key]:fields.append('funds.'+key)
                    if any(left.get(key)!=right.get(key) for key in _TIMING_FIELDS):timing+=1
                    if fields:
                        differences+=1
                        if first_difference is None:first_difference=dict(issue_no=str(issue),fields=fields,lab=left,rule=right)
            if issue<source_first or issue>boundary['last_candidate']:row_reasons.append('candidate_outside_source_boundary')
            if closed and row_reasons:gaps+=1
            reasons.extend(row_reasons)
            if cursor is None or issue>int(cursor):
                if len(items)<limit:items.append(dict(issue_no=str(issue),lab=pair['lab'],rule=pair['rule'],closed=closed,differences=fields,incomplete_reasons=row_reasons))
                elif next_cursor is None:next_cursor=items[-1]['issue_no']
            if issue==expected_issue:expected_issue+=1
        reasons.extend(self._business_coverage(row,other,max_ids,days,boundary))
        if row.get('stopped_at'):reasons.append('stopped_early')
        reasons=list(dict.fromkeys(reasons))
        if boundary['ended'] and unsettled:reasons.append('unsettled_at_window_end')
        status='incomplete' if reasons else 'different' if differences else 'collecting' if unsettled or not candidates else 'equal' if boundary['ended'] else 'equal_so_far'
        summary=dict(status=status,candidate_count=candidates,difference_count=differences,first_difference=first_difference,
            timing_difference_count=timing,evidence_gap_count=gaps,unsettled_count=unsettled,incomplete_reasons=reasons,
            lab_accepted=accepted['lab'],rule_accepted=accepted['rule'],lab_settled=settled['lab'],rule_settled=settled['rule'],
            lab_days=[days['lab'][day] for day in sorted(days['lab'])],rule_days=[days['rule'][day] for day in sorted(days['rule'])],
            financial_days_equal=days['lab']==days['rule'],complete=status=='equal',
            expected_start_issue=str(source_first),expected_end_issue=str(source_last),window_ended=boundary['ended'],
            acceptance_evidence='legacy_transport_only' if json.loads(row['config_json']).get('protocol_mode','legacy')=='legacy' else 'platform_receipt',
            remote_acceptance_counts=remote_counts,snapshot_ids=max_ids,snapshot_event_counts=snapshot_counts,observed_at=now)
        if status=='equal':
            for side in ('lab','rule'):
                context=self.store._connect() if side=='lab' else self.repo._connect()
                with context as conn:
                    current=conn.execute('SELECT COALESCE(MAX(id),0),COUNT(*) FROM execution_observation_events WHERE session_id=?',(session_id,)).fetchone()
                if tuple(current)!=(max_ids[side],snapshot_counts[side]):summary.update(status='collecting',complete=False)
        if summary['status']=='equal':
            for side in ('lab','rule'):
                context=self.store._connect(write=True) if side=='lab' else self.repo._connect()
                with context as conn:conn.execute("UPDATE execution_observation_sessions SET state='completed',updated_at=? WHERE id=? AND state IN ('active','draining')",(now,session_id))
            public.update(state='completed',enabled=False)
        return dict(session=public,comparison=summary,items=items,next_cursor=next_cursor)

    def export(self,user_id,session_id):
        result=self.detail(user_id,session_id,limit=1)
        summary=dict(result['comparison']);max_ids=summary['snapshot_ids'];row=self._owned(user_id,session_id)
        expected=summary['snapshot_event_counts']
        def stream():
            written=0;count=0;checksum=hashlib.sha256();error='';counts={'lab':0,'rule':0}
            def encode(value):return (json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode('utf-8')
            metadata=encode(dict(kind='metadata',session=result['session'],scope='actual_paired_observation',snapshot_ids=max_ids))
            written+=len(metadata);checksum.update(metadata);yield metadata
            try:
                for side in ('lab','rule'):
                    for event in self._events(side,session_id,max_ids[side]):
                        value={key:event[key] for key in ('id','event_key','issue_no','phase','observed_at','occurred_at','payload')}
                        line=encode(dict(kind='event',side=side,**value))
                        if written+len(line)>MAX_EXPORT_BYTES-16384:error='export_budget_reached';break
                        written+=len(line);count+=1;counts[side]+=1;checksum.update(line);yield line
                    if error:break
                if counts!=expected:error=error or 'export_evidence_missing'
            except (sqlite3.Error,RuleLabError,ValueError,TypeError):error='export_incomplete'
            if error:summary.update(status='incomplete',complete=False,incomplete_reasons=summary['incomplete_reasons']+[error])
            yield encode(dict(kind='summary',comparison=summary,event_count=count,trace_bytes=written,trace_sha256=checksum.hexdigest()))
        return stream()
