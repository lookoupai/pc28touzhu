/* Finite-funds configuration and comparisons share the existing lab drawers. */
(function () {
    'use strict';
    const $=id=>document.getElementById(id),node=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=text;if(cls)n.className=cls;return n;};
    const modeNames={fixed:'均注 · 资金模拟',martingale:'有限倍投',win_streak_roll:'单玩法过关'},limits={big_small:1000,odd_even:1000,combo:500};
    const states={waiting:'等待条件',active:'本轮进行中',continuation:'等待下一期续开',day_stopped:'当天停止',exhausted:'资金不足，已停止下注'};
    const reasons={calendar_reset:'跨日重开',insufficient_allocation:'本轮拨款不足1元',roll_target:'达到目标关数',roll_bust:'本轮资金耗尽',insufficient_base:'本金不足以起注',insufficient_next_stake:'余额不足以支付下一注',stake_limit:'超过单注上限，等待条件',martingale_cap:'达到倍投层数上限',day_loss_limit:'日止损',day_profit_target:'日止盈',daily_hit_rate_low:'日命中率熔断',day_max_bets:'当日下注次数已满',day_max_rounds:'当日开轮次数已满',round_profit_target:'单轮止盈',round_loss_limit:'单轮止损',round_max_bets:'本轮下注次数已满',no_valid_bets:'本轮没有有效投注'};
    const money=cents=>Number.isFinite(cents)?(cents/100).toFixed(2):'—',percent=value=>Number.isFinite(value)?value.toFixed(2)+'%':'—';
    function field(label,control){const f=node('div',undefined,'lab-field'),l=node('label',label);l.htmlFor=control.id;f.append(l,control);return f;}
    function input(id,type,value=''){const n=node('input');n.id=id;n.type=type;n.value=value;return n;}
    function select(id,choices,value){const n=node('select');n.id=id;choices.forEach(([v,t])=>{const o=node('option',t);o.value=v;n.append(o)});n.value=value;return n;}
    function button(label,id,callback,primary=false){const b=node('button',label,'lab-button'+(primary?' lab-button-primary':''));b.id=id;b.type='button';b.addEventListener('click',callback);return b;}
    function invalid(control,message){control.setAttribute('aria-invalid','true');control.focus();throw Error(message);}
    function number(control,label,min,max,places=2){const value=Number(control.value),scale=10**places;if(!control.value||!Number.isFinite(value)||value<min||value>max||Math.abs(value*scale-Math.round(value*scale))>1e-7)invalid(control,label+'须为 '+min+'～'+max+'，最多'+places+'位小数。');return value;}
    function createEditor(target,options={}){
        const prefix=options.prefix||'labFunding',candidate=Boolean(options.candidate),root=node('fieldset',undefined,'lab-risk-box lab-funding-editor');
        root.append(node('legend',candidate?'候选资金策略':'资金模拟'));target.append(root);
        const enabled=input(prefix+'Enabled','checkbox');enabled.checked=candidate;enabled.dataset.fundingEnabled='true';
        const toggle=node('label',undefined,'lab-self-check');toggle.append(enabled,node('span','按实际余额限制下注'));if(!candidate)root.append(toggle);
        const content=node('div'),common=node('div',undefined,'lab-form-grid'),strategy=node('div',undefined,'lab-form-grid');root.append(content);
        let version=options.version||1;
        const modes=options.modes||Object.entries(modeNames).filter(([id])=>!candidate||options.version===2||id!=='fixed');
        const mode=select(prefix+'Mode',modes,candidate?'martingale':'fixed'),capital=input(prefix+'Capital','number'),limit=input(prefix+'Limit','number');capital.min=1;capital.max=100000000;capital.step='.01';limit.min=1;limit.step='.01';
        mode.dataset.fundingMode='true';common.append(field('资金策略',mode));if(!candidate)common.append(field('初始本金（元）',capital),field('单注上限（元）',limit));
        const multiplier=input(prefix+'Multiplier','number',2),steps=input(prefix+'Steps','number',5);multiplier.min='1.0001';multiplier.max=10;multiplier.step='.0001';steps.min=1;steps.max=20;steps.step=1;
        const refund=select(prefix+'Refund',[['hold','保持当前层'],['reset','复位首层']],'hold'),cap=select(prefix+'Cap',[['stop_round','结束本轮'],['reset','复位首层'],['hold','保持末层']],'stop_round');
        strategy.append(field('倍投倍数',multiplier),field('最大层数（含首层）',steps),field('退本后',refund),field('末层亏损后',cap));
        const rollFields=node('div',undefined,'lab-form-grid'),targetStreak=input(prefix+'Target','number',3);targetStreak.min=1;targetStreak.max=100;targetStreak.step=1;
        const rollMode=select(prefix+'RollMode',[['chain','链条滚动'],['all_in','本轮余额全押']],'chain'),ends=[['wait_condition','等待条件'],['new_cycle','直接续开'],['close_day','当天停止']];
        const onTarget=select(prefix+'OnTarget',ends,'wait_condition'),onBust=select(prefix+'OnBust',ends,'wait_condition');
        rollFields.append(field('目标关数',targetStreak),field('滚仓方式',rollMode),field('达到目标后',onTarget),field('本轮资金耗尽后',onBust));
        const allocation=select(prefix+'AllocationMode',[['fixed','每轮固定起始金额'],['equity_percent','每轮按当前余额比例拨款']],'fixed'),fraction=input(prefix+'Percent','number',10),transition=select(prefix+'DayTransition',[['carry','延续当前轮'],['restart','关闭旧轮，按条件重新开轮']],'carry');fraction.min='.01';fraction.max=100;fraction.step='.01';
        const advanced=node('div',undefined,'lab-form-grid'),fractionField=field('每轮使用已结算余额（%）',fraction);advanced.append(field('每轮资金方式',allocation),fractionField,field('跨日处理',transition));rollFields.append(advanced);
        const help=node('p',undefined,'lab-muted');content.append(common,strategy,rollFields,help);
        if(!candidate)content.append(node('p','每个实验版本独立使用这笔本金；余额不足时停止，不自动补款。基础注额沿用上方金额。','lab-muted'));
        let customLimit=false;
        const max=()=>Math.min(...(options.metrics?.()||['big_small']).map(m=>limits[m]||1000));
        function refresh(){content.hidden=!enabled.checked;strategy.hidden=mode.value!=='martingale';rollFields.hidden=mode.value!=='win_streak_roll';limit.max=max();if(!customLimit)limit.value=max();root.dataset.fundingVersion=String(version);advanced.hidden=version!==2;fractionField.hidden=allocation.value!=='equity_percent';help.textContent=mode.value==='martingale'?'实赔复位、亏损升层；退本和末层亏损按所选动作处理。':mode.value==='win_streak_roll'?'每轮按所选方式从已结算余额拨款，比例只在开轮时计算。链条滚动使用上期返还，本轮全押使用本轮余额及尾差；退本不加关，跨日和重开均不补钱。':'每期使用相同基础注额，资金不足则停止。';}
        allocation.addEventListener('change',refresh);enabled.addEventListener('change',refresh);mode.addEventListener('change',refresh);limit.addEventListener('input',()=>customLimit=true);limit.addEventListener('change',()=>customLimit=true);
        function value(){root.querySelectorAll('[aria-invalid]').forEach(n=>n.removeAttribute('aria-invalid'));if(!enabled.checked)return {};
            const result=candidate?{mode:mode.value}:{version,mode:mode.value,initial_capital:number(capital,'初始本金',1,100000000),max_stake:number(limit,'单注上限',1,max())};
            if(!candidate){const base=options.base?.()||1;if(base<1||base>max())throw Error('资金模拟基础注额须在1～'+max()+'元范围内。');if(result.initial_capital<base)invalid(capital,'初始本金不得低于基础注额。');if(result.max_stake<base)invalid(limit,'单注上限不得低于基础注额。');}
            if(mode.value==='martingale')Object.assign(result,{multiplier:number(multiplier,'倍投倍数',1.0001,10,4),max_steps:number(steps,'最大层数',1,20,0),refund_action:refund.value,cap_action:cap.value});
            if(mode.value==='win_streak_roll')Object.assign(result,{target_streak:number(targetStreak,'目标关数',1,100,0),roll_mode:rollMode.value,on_target:onTarget.value,on_bust:onBust.value});
            if(mode.value==='win_streak_roll'&&version===2)Object.assign(result,{cycle_funding:allocation.value==='fixed'?{mode:'fixed'}:{mode:'equity_percent',percent:number(fraction,'每轮余额比例',.01,100)},day_transition:transition.value});
            return result;
        }
        function set(policy={}){version=policy.version||options.version||1;allocation.value=policy.cycle_funding?.mode||'fixed';fraction.value=policy.cycle_funding?.percent??10;transition.value=policy.day_transition||'carry';enabled.checked=candidate||Boolean(policy.mode);mode.value=policy.mode||(candidate?'martingale':'fixed');capital.value=policy.initial_capital??'';customLimit=policy.max_stake!=null;limit.value=policy.max_stake??max();multiplier.value=policy.multiplier??2;steps.value=policy.max_steps??5;refund.value=policy.refund_action||'hold';cap.value=policy.cap_action||(version===2?'reset':'stop_round');targetStreak.value=policy.target_streak??3;rollMode.value=policy.roll_mode||'chain';onTarget.value=policy.on_target||'wait_condition';onBust.value=policy.on_bust||'wait_condition';refresh();}
        set(options.policy);return {root,value,set,refresh,enabled:()=>enabled.checked,mode:()=>mode.value,version:()=>version,naturalExit:()=>enabled.checked&&(version===2||mode.value==='win_streak_roll')};
    }
    function describe(policy){if(!policy?.mode)return '均注 · 未模拟本金限制';return (modeNames[policy.mode]||policy.mode)+' · 本金 '+Number(policy.initial_capital).toFixed(2)+' · 单注上限 '+Number(policy.max_stake).toFixed(2)+(policy.mode==='martingale'?' · '+policy.multiplier+'倍 / '+policy.max_steps+'层':policy.mode==='win_streak_roll'?' · '+policy.target_streak+'关 / '+(policy.roll_mode==='chain'?'链条滚动':'本轮余额全押')+' / '+(policy.cycle_funding?.mode==='equity_percent'?'每轮余额 '+policy.cycle_funding.percent+'%':'固定起始金额'):'');}
    function status(funds){return [states[funds.state]||funds.state,reasons[funds.stop_reason]||funds.stop_reason,funds.stop_issue?'期号 '+funds.stop_issue:''].filter(Boolean).join(' · ');}
    function renderFunds(target,funds){target.replaceChildren();if(!funds){target.hidden=true;return;}target.hidden=false;
        target.append(node('h3','实际资金与策略状态'),node('p',status(funds),'lab-note'));
        const entries=[['初始本金',money(funds.initial_capital_cents)],['当前总权益',money(funds.balance_cents)],['可用余额',money(funds.available_cents)],['待结算占款',money(funds.reserved_cents)],['实际净利',money(funds.net_cents)],['本金收益率',percent(funds.capital_return_percent)],['最大回撤（逐笔）',money(funds.max_drawdown_cents)],['最大回撤率（逐笔）',percent(funds.max_drawdown_percent)],['最低结算权益',money(funds.min_equity_cents)],['最大实际单注',money(funds.max_stake_cents)],['累计实际投注额',money(funds.total_stake_cents)],['平均实际注额',money(funds.average_stake_cents)],['最大单注 / 初始本金',percent(funds.max_stake_percent_initial)],['累计投注 / 初始本金',Number.isFinite(funds.turnover_multiple)?funds.turnover_multiple.toFixed(2)+' 倍':'—']];
        if(funds.mode==='martingale')entries.push(['当前 / 最高实际层级',funds.step+' / '+funds.max_step],['封顶次数',funds.cap_hits]);
        if(funds.mode==='win_streak_roll')entries.push(['当前 / 最高关数',funds.win_streak+' / '+funds.max_win_streak],['本轮余额',money(funds.roll_balance_cents)],['成功 / 耗尽 / 其他结束',funds.roll_success+' / '+funds.roll_bust+' / '+funds.roll_other],['完成 / 未完成 / 无效轮',funds.roll_completed+' / '+funds.roll_unfinished+' / '+funds.roll_invalid],['成功率（成功 / 有效结束）',percent(funds.roll_success_percent)+' · '+funds.roll_success+' / '+funds.roll_completed],['盈利 / 亏损 / 持平轮',funds.roll_profit_rounds+' / '+funds.roll_loss_rounds+' / '+funds.roll_flat_rounds],['最佳 / 最差轮净利',money(funds.best_roll_net_cents)+' / '+money(funds.worst_roll_net_cents)]);
        entries.push(['起注 / 加码资金不足次数',funds.insufficient_base_count+' / '+funds.insufficient_next_count],['单注超限次数',funds.stake_limit_stops]);
        if(funds.mode==='win_streak_roll')entries.push(['每轮拨款',funds.cycle_funding?.mode==='equity_percent'?'开轮时余额的 '+funds.cycle_funding.percent+'%':'固定起始金额'],['跨日处理',funds.day_transition==='restart'?'关闭旧轮，按条件重新开轮':'延续当前轮']);
        const dl=node('dl',undefined,'lab-summary');entries.forEach(([name,value])=>{const d=node('div');d.append(node('dt',name),node('dd',String(value)));dl.append(d)});target.append(dl);
        if(funds.mode==='martingale'){const detail=node('details',undefined,'lab-budget');detail.append(node('summary','各层实际下注次数'),node('p',(funds.step_counts||[]).map((count,index)=>count?'第'+(index+1)+'层 '+count+'次':'').filter(Boolean).join(' · ')||'尚无实际下注','lab-muted'));target.append(detail);}
        if(funds.mode==='win_streak_roll'){const detail=node('details',undefined,'lab-budget');detail.append(node('summary','各关到达轮数'),node('p',(funds.stage_counts||[]).map((count,index)=>count?'第'+(index+1)+'关 '+count+'轮':'').filter(Boolean).join(' · ')||'尚无已到达关数','lab-muted'));target.append(detail);}
        if(funds.stop_counts){const summary=node('details',undefined,'lab-budget');summary.append(node('summary','停止原因累计'),node('p',Object.entries(funds.stop_counts).map(([reason,count])=>(reasons[reason]||reason)+' '+count+'次').join(' · ')||'尚未发生停止','lab-muted'));target.append(summary);}
        target.append(node('p','历史模拟只使用开奖前40秒已生成的预测，按冻结赔率结算；未还原外部拒单、网络故障和到账延迟。资金不足不会自动补款。','lab-muted'));
        target.append(node('p','更改本金或基础注额需在“管理实验”中修改并新建回测。停止下注后仍会继续核对剩余输入，资金不会恢复。','lab-muted'));
    }
    function renderDiagnostics(target,data){
        if(!data)return;const box=node('div',undefined,'lab-staking-diagnostics');box.append(node('p',data.explanation,'lab-muted'));
        if(data.requested_stakes_cents?.length)box.append(node('p','配置注额路径：'+data.requested_stakes_cents.map(money).join(' → ')+' 元','lab-note'));
        if(data.sequence_loss_cents!=null)box.append(node('p','连续亏损至末层累计需要 '+money(data.sequence_loss_cents)+' 元；末层动作决定是否复位、保持或结束。'));
        if(data.cycle_allocation_cents!=null)box.append(node('p','首次开轮拨款 '+money(data.cycle_allocation_cents)+' 元，占初始本金 '+percent(data.allocation_percent)+'。'));
        (data.paths||[]).forEach(p=>{const details=node('details',undefined,'lab-budget');details.append(node('summary',(p.scenario==='consecutive_losses'?'连续亏损':'连续正常实赔')+' · '+p.direction+' · 完成'+p.reached+'笔'+(p.stop_reason?' · '+(reasons[p.stop_reason]||p.stop_reason):'')));
            const list=node('ol');p.rows.forEach(r=>list.append(node('li','第'+r.level+'笔：投 '+money(r.stake_cents)+'，返 '+money(r.payout_cents)+'，累计净利 '+money(r.cumulative_net_cents)+'，账户 '+money(r.balance_cents))));details.append(list);box.append(details)});
        if(data.win_recovery?.length){const details=node('details',undefined,'lab-budget');details.append(node('summary','各层首次实赔后的本序列净利'));data.win_recovery.forEach(p=>details.append(node('p',p.direction+'：'+p.rows.map(r=>'第'+r.level+'层 '+money(r.sequence_net_cents)).join('；'))));box.append(details)}
        (data.warnings||[]).forEach(w=>box.append(node('p',w.message,'lab-note')));
        box.append(node('p','历史模拟采用已接纳信号和冻结赔率；未还原外部拒单、网络故障及到账延迟。不会因换日或重开补足本金。','lab-muted'));target.append(box);
    }
    let initialized=false;
    function initialize(){if(initialized||!window.RuleLabUI||!$('labStakingPanel'))return;initialized=true;
        const ui=window.RuleLabUI,base='/api/platform/rule-lab',panel=$('labStakingPanel'),body=$('labStakingBody');let current=null,busy=false,dirty=false,preview=null,payload=null,retry=null;
        function message(text,error=false){ui.feedback('labStakingFeedback',text,error);}
        function guard(){if(busy)return false;if(dirty){$('labStakingLeave').hidden=false;$('labStakingStay').focus();return false;}return true;}
        function reset(){current=null;dirty=false;preview=null;payload=null;retry=null;body.replaceChildren();$('labStakingLeave').hidden=true;}
        ui.register({drawerId:'labStakingPanel',close:guard,reset});$('labStakingClose').addEventListener('click',()=>ui.closeActiveDrawer(true));$('labStakingStay').addEventListener('click',()=>{$('labStakingLeave').hidden=true;});$('labStakingDiscard').addEventListener('click',()=>{reset();ui.dismissDrawer('labStakingPanel',true)});
        async function run(fn){if(busy||ui.getContext().accessDenied)return;const locked=[...panel.querySelectorAll('input,select,button')].map(n=>[n,n.disabled]);busy=true;ui.setBusy(true);panel.setAttribute('aria-busy','true');locked.forEach(([n])=>n.disabled=true);
            try{await fn();}catch(error){if(error.status===401||error.status===403){ui.denyAccess();ui.feedback('statusMessage',error.message,true);}else message(error.message+(error.unknown?'；可重试原请求核对结果。':''),true);}finally{busy=false;locked.forEach(([n,was])=>{if(n.isConnected)n.disabled=was});ui.setBusy(false);panel.setAttribute('aria-busy','false');controls();}}
        function controls(){if(!$('labStakingSave'))return;for(const id of ['labStakingSave','labStakingQueue'])$(id).disabled=busy||!preview?.available;$('labStakingAdd').disabled=busy||current.candidates.length>=2;}
        function openComparison(source,origin,trigger){
            if(ui.openDrawer('labStakingPanel',trigger||$('labResearchButton'))===false)return;
            reset();current={source,origin,candidates:[]};message('');
            const form=node('form');form.noValidate=true;form.dataset.fundedExit='true';body.append(form);
            const grid=node('div',undefined,'lab-form-grid');
            const name=input('labStakingName','text',(origin.name+' · 资金对照').slice(0,80)),start=input('labStakingStart','date',origin.start_date||''),end=input('labStakingEnd','date',origin.end_date||''),capital=input('labStakingCapital','number'),limit=input('labStakingLimit','number',limits[origin.metric]),stake=input('labStakingStake','number',origin.stake_amount);
            name.maxLength=80;capital.min=1;capital.max=100000000;capital.step='.01';limit.min=1;limit.max=limits[origin.metric];limit.step='.01';stake.min=1;stake.max=limits[origin.metric];stake.step='.01';
            grid.append(field('对照名称',name),field('开始日期（北京时间）',start),field('结束日期（北京时间）',end),field('共同初始本金（元）',capital),field('共同单注上限（元）',limit),field('共同起注 / 固定轮资金（元）',stake));
            form.append(node('p',origin.predictor_name+' · '+origin.condition_name,'lab-note'),node('p','来源、条件和冻结赔率保持一致；本金独立，起注与风控可在本次对照中调整。改变这些参数后按整体方案比较。','lab-muted'),grid);
            const riskDetails=node('details',undefined,'lab-risk-box'),riskTarget=node('div');riskDetails.id='labStakingCommonRiskDetails';riskDetails.append(node('summary','共同轮次退出与日账户风控'),riskTarget);form.append(riskDetails);riskTarget.dataset.fundedExit='true';
            ui.createRiskEditor('labStakingCommonRisk',riskTarget);ui.renderRiskPresets('labStakingCommonRisk',origin.metric);ui.fillRisk('labStakingCommonRisk',origin.risk_policy);
            form.append(node('h3','基准：相同本金的均注'),node('p','基准使用共同起注与风控。也可添加自定金额的均注候选；金额由你预先指定，不根据本轮成绩自动拟合所谓等风险。','lab-muted'));
            const candidates=node('div');form.append(candidates);form.append(button('添加第二个候选','labStakingAdd',()=>{addCandidate();invalidate()}));
            function addCandidate(){
                const index=current.candidates.length+1,prefix='labStakingCandidate'+index,card=node('section',undefined,'lab-self-card'),label=input(prefix+'Label','text',index===1?'有限倍投':'方案二');label.maxLength=60;card.append(field('候选'+index+'名称',label));
                const editor=createEditor(card,{prefix,candidate:true,version:2,metrics:()=>[origin.metric],base:()=>Number(stake.value)});
                const defaultLabels=new Set(['有限倍投','方案二','均注 · 资金模拟','单玩法过关']);editor.root.querySelector('[data-funding-mode]').addEventListener('change',()=>{if(defaultLabels.has(label.value))label.value=modeNames[editor.mode()]});
                const own=input(prefix+'Override','checkbox'),toggle=node('label',undefined,'lab-self-check');toggle.append(own,node('span','单独设置此方案的起注与风控'));card.append(toggle);
                const overrides=node('div'),amount=input(prefix+'Stake','number',stake.value),risk=node('div'),details=node('details',undefined,'lab-risk-box');amount.min=1;amount.max=limits[origin.metric];amount.step='.01';details.append(node('summary','此方案的轮次退出与日风控'),risk);overrides.append(field('此方案起注（元）',amount),details);overrides.hidden=true;card.append(overrides);risk.dataset.fundedExit='true';
                ui.createRiskEditor(prefix+'Risk',risk);ui.renderRiskPresets(prefix+'Risk',origin.metric);ui.fillRisk(prefix+'Risk',ui.riskValue('labStakingCommonRisk'));
                own.addEventListener('change',()=>{overrides.hidden=!own.checked;if(own.checked){amount.value=stake.value;ui.fillRisk(prefix+'Risk',ui.riskValue('labStakingCommonRisk'))}});
                candidates.append(card);current.candidates.push({label,editor,card,own,amount,riskPrefix:prefix+'Risk'});
                if(index===2)card.append(button('移除第二个候选','labStakingRemove',()=>{card.remove();current.candidates.pop();invalidate()}));controls();
            }
            addCandidate();const result=node('div');result.id='labStakingPreviewResult';const actions=node('div',undefined,'lab-actions');
            actions.append(button('预览对照', 'labStakingPreview',()=>run(async()=>{
                payload=value();preview=await ui.request(base+'/staking-studies/preview','POST',payload);result.replaceChildren(node('p','将创建 '+preview.new_experiments+' 个独立版本 · '+(preview.comparison_basis==='configured_plans'?'整体方案比较：起注或风控不同':'资金策略比较：相同起注与风控'),'lab-note'));
                preview.variants.forEach(v=>{const section=node('section',undefined,'lab-self-card');section.append(node('h3',v.label),node('p',describe(v.staking_policy)+' · 起注 '+v.stake_amount+' 元'),node('p',ui.riskSummary(v.risk_policy),'lab-muted'));if(v.changes?.length)section.append(node('p',v.changes.join('；'),'lab-note'));renderDiagnostics(section,v.diagnostics);result.append(section)});
                [...(preview.blockers||[]),...(preview.warnings||[])].forEach(v=>result.append(node('p',v.message||v,'lab-muted')));message('已预览完整配置与假设路径。');
            })),button('保存草稿','labStakingSave',()=>save(false),true),button('保存并加入队列','labStakingQueue',()=>save(true),true));form.append(result,actions);
            function invalidate(){preview=null;payload=null;retry=null;dirty=true;result.textContent='配置已修改，请重新预览。';controls()}
            function checkedRisk(prefix){const value=ui.riskValue(prefix),error=ui.riskError(value,true);if(value.mode!=='round')throw Error('资金策略请选择按轮模拟。');if(error)throw Error(error);return value}
            function value(){
                return {source,start_date:start.value,end_date:end.value,initial_capital:number(capital,'初始本金',1,100000000),max_stake:number(limit,'单注上限',1,limits[origin.metric]),policy_version:2,stake_amount:number(stake,'共同起注',1,limits[origin.metric]),risk_policy:checkedRisk('labStakingCommonRisk'),candidates:current.candidates.map(c=>({label:c.label.value.trim(),strategy:c.editor.value(),...(c.own.checked?{stake_amount:number(c.amount,'此方案起注',1,limits[origin.metric]),risk_policy:checkedRisk(c.riskPrefix)}:{})}))};
            }
            function save(enqueue){run(async()=>{if(!preview?.available||!payload)return;const data={...payload,name:name.value.trim(),enqueue,preview_revision:preview.preview_revision};const signature=JSON.stringify(data);if(!retry||retry.signature!==signature)retry={signature,body:{...data,request_id:crypto.randomUUID()}};const response=await ui.request(base+'/staking-studies','POST',retry.body);dirty=false;ui.dismissDrawer('labStakingPanel',false);reset();await ui.refresh(false);await ui.openStudy(response.study.id)})}
            form.addEventListener('input',invalidate);form.addEventListener('change',invalidate);form.addEventListener('submit',event=>{event.preventDefault();$('labStakingPreview').click()});controls();
        }
        window.RuleLabStaking.openComparison=openComparison;
        $('labStakingDetailButton').addEventListener('click',()=>{const context=ui.getContext(),b=context.detailBatch,e=context.detailExperiment;if(!b||!e)return;openComparison({kind:'experiment',batch_id:b.id,experiment_id:e.id},{...b,condition_name:e.name,name:b.name,stake_amount:b.stake_amount},$('labResearchButton'));});
    }
    window.RuleLabStaking={createEditor,describe,renderFunds,renderDiagnostics,status,modeNames};document.addEventListener('rulelab:ready',initialize);initialize();
}());
