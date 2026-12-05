/* 配对明细仅管理观测；规则启停仍由原页面负责。 */
(function(){'use strict';
let initialized=false;
function initialize(){
 if(initialized||!window.RuleLabUI)return;initialized=true;
 const ui=window.RuleLabUI,$=id=>document.getElementById(id),base='/api/platform/rule-lab/execution-observations',panel=$('labExecutionObservation');
 if(!panel)return;
 const pendingRequests=new Map(),states={pending:'配对准备中',active:'采集中',draining:'采集已结束，等待补结',completed:'采集已完成',stopped:'已提前停止',incomplete:'证据不完整'};
 const comparisonNames={collecting:'正在采集或等待结算',equal_so_far:'已结算期业务字段一致',different:'存在业务差异',incomplete:'证据不完整',equal:'观察窗口业务字段一致'};
 const labels={accepted:'进入执行',bet_value:'投注方向',planned_legs:'计划投注',stake_cents:'投注金额',feature_issue_no:'条件截止期号',admission_day:'准入日期',accounting_day:'结算归属日期',net_cents:'净收益',settlement_status:'结算状态',stop_reason:'停止原因',stop_scope:'停止范围',condition_matched:'条件命中',condition_value:'条件值',condition_evaluated:'本期是否评价条件',continuing:'续轮',decision_reason:'准入判断原因',final_reason:'最终观察状态',final_observed_at:'最终状态时间',decision_at:'决策时间',published_at:'来源发布时间',source_observed_at:'本侧观察时间',source_available_at:'来源可用时间',draw_open_at:'实际开奖时间',result_available_at:'结果可用时间',settled_at:'账本结算时间',processed_at:'处理时间'};
 const reasons={admission_evidence_missing:'缺少实际准入结果，是否进入执行未知',candidate_coverage_gap:'存在候选期采集缺口',configuration_changed:'观察期间配置发生变化',pair_side_missing_or_mismatched:'配对一侧缺失或定义不一致',stopped_early:'已提前停止，未完成预定窗口',source_coverage_stale:'来源未覆盖到观察窗口末端',source_end_boundary_unconfirmed:'来源末端尚未核实',source_draw_gap:'来源开奖期号不连续',source_coverage_unavailable:'来源覆盖暂不可核实',preparation_expired:'配对准备超时',pair_not_active:'配对尚未完成',initial_baseline_incomplete:'初始执行基线不完整',evidence_expired:'明细已超过保留期限',capture_storage_error:'采集存储曾发生故障',observer_restarted:'观察进程重启，连续性不足',admission_fields_missing:'进入执行的必要字段缺失',settlement_fields_missing:'结算必要字段缺失',risk_day_evidence_missing:'日风控证据缺失',unsettled_at_window_end:'窗口内仍有未结算记录',rule_daily_evidence_mismatch:'规则日账与明细不一致',lab_daily_evidence_mismatch:'实验日账与明细不一致',rule_risk_ledger_mismatch:'规则风险日账与明细不一致',delivery_evidence_missing:'发送回执证据缺失',rule_admission_evidence_missing:'规则执行证据缺失',rule_settlement_evidence_missing:'规则结算证据缺失',lab_admission_evidence_missing:'实验执行证据缺失',row_budget_reached:'明细条数达到上限',byte_budget_reached:'明细空间达到上限',admission_cutoff_unavailable:'实际准入依据期号缺失'};
 const statuses={settled:'已结算',void:'已作废',reset:'已重置',pending:'待处理',placed:'待结算',delivered:'消息已送达',unconfirmed:'待核实',rejected:'已拒绝',sending:'发送中',failed:'发送失败',expired:'已过期',accepted:'已确认受理',unknown:'受理未知',day:'当天',round:'本轮'};
 const stops={day_profit_target:'当日止盈',daily_profit_target:'当日止盈',day_loss_limit:'当日止损',daily_loss_limit:'当日止损',round_profit_target:'本轮止盈',round_loss_limit:'本轮止损',daily_hit_rate_low:'当日命中率熔断',day_max_bets:'当日次数上限',day_max_rounds:'当日轮次上限',manual_stop:'手动停止',insufficient_base:'资金不足',insufficient_next_stake:'后续资金不足',stake_limit:'下注金额上限',cooldown:'冷却中'};
 let state={generation:0,phase:'closed',origin:null,session:null,items:[],cursor:null,rules:[],sessions:[],pending:null,eligible:false};
 const node=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=text;if(cls)n.className=cls;return n;};
 const message=(text,error=false)=>ui.feedback('labExecutionFeedback',text,error);
 const money=value=>typeof value==='number'?(value/100).toFixed(2)+' 元':'未记录';
 const date=value=>{if(!value)return '未记录';const d=new Date(value);return Number.isNaN(d.getTime())?'未记录':new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(d);};
 const decisions={execution_admitted:'已进入执行',conditions_matched:'条件已满足',condition_unmatched:'条件未满足',risk_scope_pending_settlement:'等待前期结算',daily_risk_stopped:'当日风控已停止',route_daily_risk_stopped:'目标当日风控已停止',route_has_open_run:'轮次继续运行',subscription_has_open_run:'轮次继续运行',continuing_round:'继续当前轮次',closed_window:'本期窗口已关闭',prediction_missing:'等待来源预测',prediction_unavailable:'来源预测尚不可用'};
 const display=(key,value)=>value===null||value===undefined?(key==='accepted'?'未知（缺少准入证据）':'未记录'):key==='decision_reason'||key==='final_reason'?(decisions[value]||stops[value]||statuses[value]||'其他状态'):key==='planned_legs'?(value.length?value.map(leg=>leg.bet_value+' '+money(leg.stake_cents)).join('；'):'无'):key==='stop_reason'?(value?stops[value]||'其他停止原因':'未停止'):key==='stop_scope'&&!value?'无':key.endsWith('_cents')?money(value):key.endsWith('_at')?date(value):typeof value==='boolean'?(value?'是':'否'):statuses[value]||String(value);
 function fieldLabel(key){if(labels[key])return labels[key];if(key==='decision_risk_day.net_cents')return '准入判断时日净收益';if(key.startsWith('risk_day.'))return '日风控 '+({net_cents:'净收益',settled_count:'结算数',hit_count:'盈利数',miss_count:'亏损数',refund_count:'退款数'}[key.slice(9)]||'状态');if(key.startsWith('funds.'))return '资金 '+({balance_cents:'余额',reserved_cents:'预留',available_cents:'可用'}[key.slice(6)]||'状态');return '执行字段';}
 function controls(){const working=['loading','saving'].includes(state.phase),active=state.session?.enabled===true;
  panel.setAttribute('aria-busy',String(working));$('labExecutionToggle').setAttribute('aria-checked',String(active));$('labExecutionToggle').textContent=active?'停止明细采集':'开启明细采集';
  $('labExecutionToggle').disabled=working||state.phase==='denied'||!!state.pending||(!active&&(!state.eligible||!state.rules.length||state.sessions.some(s=>s.enabled)));
  $('labExecutionRule').disabled=working||active||!!state.pending||!state.rules.length;$('labExecutionDays').disabled=working||active||!!state.pending;
  $('labExecutionRefresh').disabled=working||state.phase==='closed';$('labExecutionRetry').hidden=!state.pending;$('labExecutionRetry').disabled=working;
  $('labExecutionSession').disabled=working;
  if($('labExecutionTrialSave'))$('labExecutionTrialSave').disabled=working||state.phase==='denied'||!!state.pending;
  if($('labExecutionTrialUntil'))$('labExecutionTrialUntil').disabled=working||!!state.pending;
  $('labExecutionMore').hidden=!state.cursor;$('labExecutionMore').disabled=working;
 }
 function validSession(value){if(!value||!/^[0-9a-f-]{36}$/.test(value.id||'')||!states[value.state]||typeof value.enabled!=='boolean')throw Error('采集结果不完整，请重新读取');return value;}
 function clearDetails(){$('labExecutionSummary').replaceChildren();$('labExecutionFirstDifference').replaceChildren();$('labExecutionPeriods').replaceChildren();$('labExecutionExport').hidden=true;state.cursor=null;}
 function fail(error){if(error.status===401||error.status===403){state.phase='denied';state.session=null;state.pending=null;clearDetails();$('labExecutionSessionField').hidden=true;message('权限已失效，请重新登录后读取。',true);}else message(error.message||'读取失败，请重试。',true);}
 function renderSessionSelect(){const select=$('labExecutionSession');select.replaceChildren();state.sessions.forEach(s=>{const option=node('option',date(s.started_at)+' · '+states[s.state]);option.value=s.id;select.append(option);});if(state.session)select.value=state.session.id;$('labExecutionSessionField').hidden=state.sessions.length<2;}
 function renderTrial(box,session){const section=node('section',undefined,'lab-auto-risk');section.append(node('h4','独立试跑截止'));
  const trial=session.trial;section.append(node('p',trial?(trial.expired?'已到期：':'截止：')+date(trial.run_until)+'（北京时间）':'尚未设置试跑截止。采集时长只控制明细记录。','lab-note'));section.lastChild.id='labExecutionTrialStatus';
  section.append(node('p','设置截止不会启动规则。到期阻止新增执行和未发送任务，已发送记录继续回执与结算；关闭明细采集不会取消截止。','lab-muted'));
  const field=node('div',undefined,'lab-field'),label=node('label','试跑截止时间（北京时间，最多未来 7 天）'),input=node('input');input.id='labExecutionTrialUntil';input.type='datetime-local';label.htmlFor=input.id;
  const target=trial?.run_until||session.ends_at;if(target&&!Number.isNaN(Date.parse(target)))input.value=new Date(Date.parse(target)+8*3600000).toISOString().slice(0,16);
  field.append(label,input);const save=node('button','保存试跑截止','lab-button');save.id='labExecutionTrialSave';save.type='button';save.addEventListener('click',()=>mutate(false,true));section.append(field,save);box.append(section);
 }
 function renderSummary(result){const c=result.comparison,session=validSession(result.session);if(!c||!comparisonNames[c.status]||!Array.isArray(result.items))throw Error('对账结果不完整，请重新读取');state.session=session;state.cursor=result.next_cursor;const box=$('labExecutionSummary');box.replaceChildren();
  const caption=session.state==='incomplete'&&session.enabled?'持续采集中，历史证据不完整':states[session.state];
  const heading=node('p',caption+' · '+comparisonNames[c.status],'lab-execution-status');heading.dataset.status=c.status;box.append(heading,node('p',date(session.started_at)+' 至 '+date(session.ends_at)+' · 北京时间','lab-muted'));
  const dl=node('dl',undefined,'lab-execution-counts');[['比较候选期',c.candidate_count],['业务差异期',c.difference_count],['证据不足期',c.evidence_gap_count??0],['实验 / 规则结算',c.lab_settled+' / '+c.rule_settled],['时间存在差异',c.timing_difference_count]].forEach(([label,value])=>{const cell=node('div');cell.append(node('dt',label),node('dd',String(value??0)));dl.append(cell);});box.append(dl);
  const counts=c.remote_acceptance_counts||{};box.append(node('p',c.acceptance_evidence==='legacy_transport_only'?'当前投递协议只证明消息送达；平台受理状态未知。':'平台受理回执：已确认 '+(counts.confirmed||0)+'，待核实 '+(counts.unknown||0)+'，拒绝 '+(counts.rejected||0)+'。','lab-note'));
  if(c.incomplete_reasons?.length)box.append(node('p',[...new Set(c.incomplete_reasons.map(code=>reasons[code]||'部分证据尚不可核对'))].join('；')+'。','lab-note'));
  renderTrial(box,session);
  const diff=$('labExecutionFirstDifference');diff.replaceChildren();if(c.first_difference){const first=c.first_difference;diff.append(node('h4','首个业务差异 · '+first.issue_no+' 期'));const grid=node('div',undefined,'lab-execution-fields');grid.append(node('strong','差异字段'),node('strong','实验'),node('strong','规则'));first.fields.forEach(key=>{const value=(side)=>key.split('.').reduce((v,k)=>v?.[k],side);grid.append(node('span',fieldLabel(key)),node('span',display(key,value(first.lab))),node('span',display(key,value(first.rule))));});diff.append(grid);}
  $('labExecutionExport').href=base+'/'+session.id+'/export.jsonl';$('labExecutionExport').hidden=false;controls();
 }
 function renderPeriods(items,append=false){const box=$('labExecutionPeriods');if(!append)box.replaceChildren();if(!items.length&&!append){box.append(node('p','尚无逐期事实。开启采集后，按实际发生的候选、派单和结算逐步显示。','lab-empty'));return;}
  items.forEach(item=>{const detail=node('details',undefined,'lab-execution-period');detail.dataset.issue=item.issue_no;const a=item.lab,b=item.rule;detail.append(node('summary',item.issue_no+' 期 · '+(item.differences?.length?'存在差异':item.incomplete_reasons?.length?'证据不完整':item.closed?'已核对':'当前候选')+' · 实验 '+money(a?.net_cents)+' / 规则 '+money(b?.net_cents)));
   const table=node('div',undefined,'lab-execution-fields');table.append(node('strong','事实'),node('strong','实验'),node('strong','规则'));
   ['accepted','bet_value','stake_cents','feature_issue_no','decision_reason','final_reason','final_observed_at','decision_risk_day.net_cents','condition_evaluated','condition_value','admission_day','accounting_day','net_cents','settlement_status','stop_scope','stop_reason','published_at','source_observed_at','source_available_at','decision_at','draw_open_at','result_available_at','settled_at','processed_at','risk_day.net_cents','risk_day.settled_count','funds.balance_cents','funds.reserved_cents','funds.available_cents'].forEach(key=>{const value=side=>key.split('.').reduce((v,k)=>v?.[k],side);table.append(node('span',fieldLabel(key)),node('span',display(key,value(a))),node('span',display(key,value(b))));});detail.append(table);
   if(item.incomplete_reasons?.length)detail.append(node('p',[...new Set(item.incomplete_reasons.map(code=>reasons[code]||'部分必要明细缺失'))].join('；'),'lab-note'));
   if(b?.delivery?.length){const last=b.delivery[b.delivery.length-1];detail.append(node('p','规则投递：'+(statuses[last.transport_status]||'待核实')+'；'+(statuses[last.acceptance_status]||'受理未知')+(last.ignored?'；此回执未改变已生效结果':''),'lab-muted'));}
   box.append(detail);
  });
 }
 async function loadDetail(id,append=false){const generation=++state.generation;state.phase='loading';controls();try{const query=append&&state.cursor?'?limit=50&cursor='+encodeURIComponent(state.cursor):'?limit=50';const result=await ui.request(base+'/'+id+query);if(generation!==state.generation)return;renderSummary(result);renderPeriods(result.items,append);state.phase='ready';}catch(error){if(generation===state.generation){state.phase='ready';fail(error);}}finally{if(generation===state.generation)controls();}}
 async function refresh(){if(!state.origin||state.phase==='saving')return;const generation=++state.generation;state.phase='loading';controls();try{
   const [listing,links]=await Promise.all([ui.request(base+'?batch_id='+state.origin.batch_id+'&experiment_id='+state.origin.experiment_id),ui.request('/api/platform/rule-lab/auto-trigger-links','POST',{origin:{kind:'experiment',...state.origin},limit:50})]);
   if(generation!==state.generation)return;if(!Array.isArray(listing.items)||!Array.isArray(links.items))throw Error('采集列表不完整');
   state.sessions=listing.items.map(validSession);state.session=state.sessions.find(s=>s.id===state.session?.id)||state.sessions.find(s=>s.enabled)||state.sessions[0]||null;
   state.rules=links.items.filter(r=>r.adoption_mode==='experiment_settings'&&!r.condition_changed&&!r.execution_changed&&!['archived','deleted'].includes(r.rule_status));
   const selected=$('labExecutionRule').value;$('labExecutionRule').replaceChildren();state.rules.forEach(rule=>{const option=node('option',rule.rule_name||'规则 '+rule.rule_id);option.value=String(rule.rule_id);$('labExecutionRule').append(option);});if(state.rules.some(r=>String(r.rule_id)===selected))$('labExecutionRule').value=selected;
   const c=ui.getContext(),batch=c.detailBatch,exp=c.detailExperiment;state.eligible=batch?.mode==='live'&&['big_small','odd_even'].includes(batch.metric)&&batch.risk_policy?.execution_contract_version===2&&['always','miss_streak','hit_streak'].includes(exp?.condition?.type)&&!exp?.settled_count;
   $('labExecutionEligibility').textContent=state.session?.enabled?'正在保存选定配对的明细。规则与实验按各自原有状态运行。':!state.eligible?'开启配对需要空的实时实验，采用当前执行口径与大小或单双均注配置。':!state.rules.length?'请先用本实验完整生成一个单方案、单目标规则；生成后可保持未启用，再开启明细采集。':'先开启明细采集，再分别启动实验与所选规则。采集开关不负责启动业务。';
   state.phase='ready';renderSessionSelect();if(state.session)await loadDetail(state.session.id);else clearDetails();
  }catch(error){if(generation===state.generation){state.phase='ready';fail(error);}}finally{if(generation===state.generation)controls();}}
 async function mutate(retry=false,trial=false){if(state.phase==='saving'||state.phase==='loading'||!state.origin)return;const key=JSON.stringify(state.origin);if(!state.pending){
   if(trial){const value=$('labExecutionTrialUntil')?.value;if(!state.session||!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(value||'')||Number.isNaN(Date.parse(value+'+08:00'))){message('请填写有效的北京时间截止日期和时间。',true);return;}state.pending={url:base+'/'+state.session.id+'/trial',body:{run_until:new Date(value+'+08:00').toISOString()},trial:true};}
   else if(state.session?.enabled)state.pending={url:base+'/'+state.session.id+'/stop',body:{},stop:true};
   else{const days=Number($('labExecutionDays').value),rule=Number($('labExecutionRule').value);if(!Number.isInteger(days)||days<1||days>7||!state.rules.some(r=>r.rule_id===rule)){message('请选择规则，并填写 1 至 7 天的采集时长。',true);return;}state.pending={url:base,body:{...state.origin,rule_id:rule,duration_days:days,request_id:crypto.randomUUID()},stop:false};}
   pendingRequests.set(key,state.pending);
  }
  const request=state.pending,generation=state.generation;state.phase='saving';ui.setBusy(true);controls();message(request.trial?'正在保存试跑截止…':request.stop?'正在停止明细采集…':'正在开启配对明细…');
  try{const result=await ui.request(request.url,'POST',request.body);validSession(result?.session);if(request.trial&&!result.session.trial?.run_until)throw Error('服务器未返回试跑截止，请重试原提交');if(generation!==state.generation)return;pendingRequests.delete(key);state.pending=null;state.session=result.session;state.phase='ready';message(request.trial?'试跑截止已保存：'+date(result.session.trial.run_until)+'（北京时间）。':request.stop?'已停止采集，已保存明细仍可核对。':result.session.enabled?'配对明细已开启。实验与规则的运行状态保持原样。':'当前采集记录：'+states[result.session.state]+'。请核对详情，当前未开启新的明细采集。',result.session.state==='incomplete');await refresh();}
  catch(error){if(generation!==state.generation)return;state.phase='ready';if(error.status===401||error.status===403){pendingRequests.delete(key);fail(error);}else if(!error.status||error.status>=500||error.unknown){message('操作结果尚未确认，请重试原提交核对结果。'+(error.message||''),true);}else{pendingRequests.delete(key);state.pending=null;fail(error);}}
  finally{ui.setBusy(false);if(generation===state.generation)controls();}
 }
 function close(){state.generation++;state.phase='closed';state.origin=null;state.session=null;state.pending=null;clearDetails();panel.hidden=true;controls();}
 function detailChanged(){close();const c=ui.getContext();if(c.accessDenied||!c.detailBatch||!c.detailExperiment)return;state.origin={batch_id:c.detailBatch.id,experiment_id:c.detailExperiment.id};state.pending=pendingRequests.get(JSON.stringify(state.origin))||null;state.phase='ready';panel.hidden=false;message(state.pending?'操作结果尚未确认，请重试原提交。':'');refresh();}
 $('labExecutionRefresh').addEventListener('click',refresh);$('labExecutionToggle').addEventListener('click',()=>mutate());$('labExecutionRetry').addEventListener('click',()=>mutate(true));$('labExecutionMore').addEventListener('click',()=>state.session&&loadDetail(state.session.id,true));$('labExecutionSession').addEventListener('change',()=>loadDetail($('labExecutionSession').value));
 document.addEventListener('rulelab:detail',detailChanged);document.addEventListener('rulelab:detail-close',close);document.addEventListener('platform-auth:changed',()=>{pendingRequests.clear();close();});
 window.RuleLabExecutionObservation={refresh};detailChanged();
}
if(window.RuleLabUI)initialize();else document.addEventListener('rulelab:ready',initialize,{once:true});
}());
