/* Contract fields through the real DOM editors; HTTP persistence has a browser spec. */
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const {JSDOM}=require('/tmp/pc28-draw-trigger-ui-check/node_modules/jsdom');
const root=path.resolve(__dirname,'..'),ui=path.join(root,'src/pc28touzhu/ui');
const wait=async fn=>{for(let n=0;n<200;n++){if(fn())return;await new Promise(r=>setTimeout(r,10));}throw Error('DOM wait timed out');};
const v2={execution_contract_version:2,stat_date_basis:'draw',admission_date_basis:'decision'};
const control={enabled:true,profit_target:10,loss_limit:10,hit_rate_gate:{enabled:true,threshold:50,min_settled_count:2,basis:'financial'}};
const makeRule=(id,extra={})=>({id,name:'rule '+id,status:'inactive',scope_mode:'selected_subscriptions',subscription_ids:[1],
 conditions:[{type:'always',metric:'big_small'}],guard_groups:[],action:{play_filter_action:'keep',dispatch_latest_signal:true},
 cooldown_issues:0,cycle_policy:{mode:'rule',max_starts_per_day:0,max_starts_per_window:1,on_target:'wait_condition',on_bust:'wait_condition'},routes:[],...extra});
async function rules(){
 const writes=[],limits={version:1,initial_capital:100,max_stake:20,day_transition:'carry'};
 let items=[makeRule(1,{daily_risk_control:{...control,...v2},daily_stat:{execution_contract_version:1,stat_date_basis:'settlement',stat_date:'2026-12-01',hit_count:1,miss_count:0,settled_event_count:1},execution_contract_switch:{effective_stat_date:'2026-12-03'},routes:[{id:7,delivery_target_id:2,status:'active',route_risk_mode:'override',route_risk_control:{...control,...v2},staking_mode:'override',staking_policy:{mode:'fixed',fixed_amount:1,execution_limits:limits}}]}),
 makeRule(2,{daily_risk_control:{enabled:false,hit_rate_gate:{enabled:false,threshold:0,min_settled_count:20}}}),
 makeRule(3,{daily_risk_control:{...control,...v2},daily_stat:{...v2,stat_date:'2026-12-03',settled_event_count:1,hit_count:1,miss_count:0,refund_count:0,financial_settled_count:0,financial_hit_count:0,financial_miss_count:0,financial_refund_count:0}}),
 makeRule(4,{daily_risk_control:{...control,execution_contract_version:1,hit_rate_gate:{...control.hit_rate_gate,basis:'prediction'}}})];
 const dom=new JSDOM(fs.readFileSync(path.join(ui,'auto_triggers.html'),'utf8'),{url:'http://localhost/auto-triggers',runScripts:'outside-only'}),w=dom.window,d=w.document;w.scrollTo=()=>{};w.confirm=()=>true;
 w.fetch=async(url,opts={})=>{let data={items:[]};if(url==='/api/auth/me')data={user:{id:1}};
 else if(url==='/api/platform/sources')data={items:[{id:1,name:'source',status:'active'}]};
 else if(url==='/api/platform/subscriptions/summary')data={launch_workflow:'explicit_start_v1',items:[{id:1,source_id:1,name:'sub',status:'standby',strategy_v2:{staking_policy:{mode:'fixed',fixed_amount:1}}}]};
 else if(url==='/api/platform/delivery-targets')data={items:[{id:2,target_name:'target',status:'active'}]};
 else if(url.startsWith('/api/platform/auto-trigger-rules')){if(opts.method==='POST'){const body=JSON.parse(opts.body);writes.push(body);const id=Number(url.split('/').pop())||99;data={item:{...(items.find(x=>x.id===id)||makeRule(id)),...body}};items=items.map(x=>x.id===id?data.item:x);}else data={items,cycle_window_limits:true,schedule_signal_carry:true};}
 return {ok:true,status:200,json:async()=>data};};
 w.eval(fs.readFileSync(path.join(ui,'auto_triggers.js'),'utf8'));
 try{await wait(()=>d.querySelector('.edit-rule-btn'));const form=d.getElementById('ruleForm');
 form.elements.name.value='new current';d.getElementById('subscriptionSelect').options[0].selected=true;
 const submit=async()=>{const n=writes.length;form.dispatchEvent(new w.Event('submit',{bubbles:true,cancelable:true}));await wait(()=>writes.length>n&&!d.getElementById('saveRuleBtn').disabled);return writes.at(-1);};
 let body=await submit();assert.deepEqual(Object.fromEntries(Object.keys(v2).map(k=>[k,body.daily_risk_control[k]])),v2,'new rule defaults current contract');assert.equal(body.daily_risk_control.hit_rate_gate.basis,'financial');
 d.querySelector('.edit-rule-btn[data-id="1"]').click();assert.equal(form.elements.daily_stat_date_basis.value,'draw');assert.equal(form.elements.daily_stat_date_basis.disabled,true);
 assert.match(d.getElementById('ruleList').textContent,/所选日.*旧版.*结算/);assert.match(d.getElementById('ruleList').textContent,/2026-12-03.*切换/);
 form.elements.name.value='current renamed';body=await submit();assert.deepEqual(Object.fromEntries(Object.keys(v2).map(k=>[k,body.daily_risk_control[k]])),v2);assert.equal(body.routes[0].route_risk_control.stat_date_basis,'draw');assert.deepEqual(body.routes[0].staking_policy.execution_limits,limits);
 d.querySelector('.edit-rule-btn[data-id="2"]').click();form.elements.name.value='legacy renamed';body=await submit();assert.ok(Object.keys(v2).every(k=>!Object.hasOwn(body.daily_risk_control,k)),'legacy missing metadata stays absent');assert.equal(Object.hasOwn(body.daily_risk_control.hit_rate_gate,'basis'),false);
 d.querySelector('.edit-rule-btn[data-id="4"]').click();form.elements.name.value='explicit legacy';body=await submit();assert.equal(body.daily_risk_control.execution_contract_version,1);
 const card=d.querySelector('.edit-rule-btn[data-id="3"]').closest('article').textContent;assert.match(card,/整期盈亏.*0/);assert.match(card,/熔断有效样本 0 \/ 2/);assert.doesNotMatch(card,/熔断有效样本 1/);assert.match(card,/预测覆盖/);
 const legacy=d.querySelector('.edit-rule-btn[data-id="1"]').closest('article').textContent;assert.match(legacy,/整期盈亏.*未提供|整期盈亏.*暂无/);
 }finally{w.close();}
}
async function labRisk(){
 const dom=new JSDOM(fs.readFileSync(path.join(ui,'rule_lab.html'),'utf8'),{url:'http://localhost/rule-lab',runScripts:'outside-only'}),w=dom.window,d=w.document;w.structuredClone=structuredClone;w.confirm=()=>true;w.fetch=async()=>({ok:false,status:503,json:async()=>({error:'offline fixture'})});w.setInterval=()=>0;
 w.eval(fs.readFileSync(path.join(ui,'rule_lab.js'),'utf8'));
 try{const api=w.RuleLabUI;assert.ok(api);const policy={version:1,mode:'legacy',...v2};api.fillRisk('labEditRisk',policy);assert.deepEqual(JSON.parse(JSON.stringify(api.riskValue('labEditRisk'))),policy,'legacy mode retains v2 metadata');
 d.getElementById('labEditRiskMode').value='round';d.getElementById('labEditRiskMode').dispatchEvent(new w.Event('change',{bubbles:true}));assert.equal(api.riskValue('labEditRisk').execution_contract_version,2);
 api.fillRisk('labEditRisk',{version:1,mode:'legacy'});assert.deepEqual(JSON.parse(JSON.stringify(api.riskValue('labEditRisk'))),{version:1,mode:'legacy'});
 assert.match(api.riskSummary(policy),/开奖日.*决策日/);assert.match(api.riskSummary({version:1,mode:'legacy'}),/旧版/);
 }finally{await new Promise(r=>setTimeout(r,20));w.close();}
}
(async()=>{await rules();await labRisk();console.log('Execution contract DOM passed: new/editor roundtrip, old history, financial group samples and laboratory metadata.');})().catch(error=>{console.error(error);process.exitCode=1;});
