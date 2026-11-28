/* Finite-funds configuration and comparisons share the existing lab drawers. */
(function () {
    'use strict';
    const $=id=>document.getElementById(id),node=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=text;if(cls)n.className=cls;return n;};
    const modeNames={fixed:'均注 · 资金模拟',martingale:'有限倍投',win_streak_roll:'单玩法过关'},limits={big_small:1000,odd_even:1000,combo:500};
    const states={waiting:'等待条件',active:'本轮进行中',continuation:'等待下一期续开',day_stopped:'当天停止',exhausted:'资金不足，已停止下注'};
    const reasons={roll_target:'达到目标关数',roll_bust:'本轮资金耗尽',insufficient_base:'本金不足以起注',insufficient_next_stake:'余额不足以支付下一注',stake_limit:'超过单注上限，等待条件',martingale_cap:'达到倍投层数上限',day_loss_limit:'日止损',day_profit_target:'日止盈',daily_hit_rate_low:'日命中率熔断',day_max_bets:'当日下注次数已满',day_max_rounds:'当日开轮次数已满',round_profit_target:'单轮止盈',round_loss_limit:'单轮止损',round_max_bets:'本轮下注次数已满',no_valid_bets:'本轮没有有效投注'};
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
        const modes=options.modes||Object.entries(modeNames).filter(([id])=>!candidate||id!=='fixed');
        const mode=select(prefix+'Mode',modes,candidate?'martingale':'fixed'),capital=input(prefix+'Capital','number'),limit=input(prefix+'Limit','number');capital.min=1;capital.max=100000000;capital.step='.01';limit.min=1;limit.step='.01';
        mode.dataset.fundingMode='true';common.append(field('资金策略',mode));if(!candidate)common.append(field('初始本金（元）',capital),field('单注上限（元）',limit));
        const multiplier=input(prefix+'Multiplier','number',2),steps=input(prefix+'Steps','number',5);multiplier.min='1.0001';multiplier.max=10;multiplier.step='.0001';steps.min=1;steps.max=20;steps.step=1;
        const refund=select(prefix+'Refund',[['hold','保持当前层'],['reset','复位首层']],'hold'),cap=select(prefix+'Cap',[['stop_round','结束本轮'],['reset','复位首层'],['hold','保持末层']],'stop_round');
        strategy.append(field('倍投倍数',multiplier),field('最大层数（含首层）',steps),field('退本后',refund),field('末层亏损后',cap));
        const rollFields=node('div',undefined,'lab-form-grid'),targetStreak=input(prefix+'Target','number',3);targetStreak.min=1;targetStreak.max=100;targetStreak.step=1;
        const rollMode=select(prefix+'RollMode',[['chain','链条滚动'],['all_in','本轮余额全押']],'chain'),ends=[['wait_condition','等待条件'],['new_cycle','直接续开'],['close_day','当天停止']];
        const onTarget=select(prefix+'OnTarget',ends,'wait_condition'),onBust=select(prefix+'OnBust',ends,'wait_condition');
        rollFields.append(field('目标关数',targetStreak),field('滚仓方式',rollMode),field('达到目标后',onTarget),field('本轮资金耗尽后',onBust));
        const help=node('p',undefined,'lab-muted');content.append(common,strategy,rollFields,help);
        if(!candidate)content.append(node('p','每个实验版本独立使用这笔本金；余额不足时停止，不自动补款。基础注额沿用上方金额。','lab-muted'));
        let customLimit=false;
        const max=()=>Math.min(...(options.metrics?.()||['big_small']).map(m=>limits[m]||1000));
        function refresh(){content.hidden=!enabled.checked;strategy.hidden=mode.value!=='martingale';rollFields.hidden=mode.value!=='win_streak_roll';limit.max=max();if(!customLimit)limit.value=max();help.textContent=mode.value==='martingale'?'实赔复位、亏损升层；退本和末层亏损按所选动作处理。':mode.value==='win_streak_roll'?'每轮从剩余总本金拨出基础金额。链条滚动使用上期返还，本轮全押只使用本轮余额；退本不加关，重开不补钱。':'每期使用相同基础注额，资金不足则停止。';}
        enabled.addEventListener('change',refresh);mode.addEventListener('change',refresh);limit.addEventListener('input',()=>customLimit=true);limit.addEventListener('change',()=>customLimit=true);
        function value(){root.querySelectorAll('[aria-invalid]').forEach(n=>n.removeAttribute('aria-invalid'));if(!enabled.checked)return {};
            const result=candidate?{mode:mode.value}:{version:1,mode:mode.value,initial_capital:number(capital,'初始本金',1,100000000),max_stake:number(limit,'单注上限',1,max())};
            if(!candidate){const base=options.base?.()||1;if(base<1||base>max())throw Error('资金模拟基础注额须在1～'+max()+'元范围内。');if(result.initial_capital<base)invalid(capital,'初始本金不得低于基础注额。');if(result.max_stake<base)invalid(limit,'单注上限不得低于基础注额。');}
            if(mode.value==='martingale')Object.assign(result,{multiplier:number(multiplier,'倍投倍数',1.0001,10,4),max_steps:number(steps,'最大层数',1,20,0),refund_action:refund.value,cap_action:cap.value});
            if(mode.value==='win_streak_roll')Object.assign(result,{target_streak:number(targetStreak,'目标关数',1,100,0),roll_mode:rollMode.value,on_target:onTarget.value,on_bust:onBust.value});
            return result;
        }
        function set(policy={}){enabled.checked=candidate||Boolean(policy.mode);mode.value=policy.mode||(candidate?'martingale':'fixed');capital.value=policy.initial_capital??'';customLimit=policy.max_stake!=null;limit.value=policy.max_stake??max();multiplier.value=policy.multiplier??2;steps.value=policy.max_steps??5;refund.value=policy.refund_action||'hold';cap.value=policy.cap_action||'stop_round';targetStreak.value=policy.target_streak??3;rollMode.value=policy.roll_mode||'chain';onTarget.value=policy.on_target||'wait_condition';onBust.value=policy.on_bust||'wait_condition';refresh();}
        set(options.policy);return {root,value,set,refresh,enabled:()=>enabled.checked,mode:()=>mode.value};
    }
    function describe(policy){if(!policy?.mode)return '均注 · 未模拟本金限制';return (modeNames[policy.mode]||policy.mode)+' · 本金 '+Number(policy.initial_capital).toFixed(2)+' · 单注上限 '+Number(policy.max_stake).toFixed(2)+(policy.mode==='martingale'?' · '+policy.multiplier+'倍 / '+policy.max_steps+'层':policy.mode==='win_streak_roll'?' · '+policy.target_streak+'关 / '+(policy.roll_mode==='chain'?'链条滚动':'本轮余额全押'):'');}
    function status(funds){return [states[funds.state]||funds.state,reasons[funds.stop_reason]||funds.stop_reason,funds.stop_issue?'期号 '+funds.stop_issue:''].filter(Boolean).join(' · ');}
    function renderFunds(target,funds){target.replaceChildren();if(!funds){target.hidden=true;return;}target.hidden=false;
        target.append(node('h3','实际资金与策略状态'),node('p',status(funds),'lab-note'));
        const entries=[['初始本金',money(funds.initial_capital_cents)],['当前总权益',money(funds.balance_cents)],['可用余额',money(funds.available_cents)],['待结算占款',money(funds.reserved_cents)],['实际净利',money(funds.net_cents)],['本金收益率',percent(funds.capital_return_percent)],['最大回撤（逐笔）',money(funds.max_drawdown_cents)],['最大回撤率（逐笔）',percent(funds.max_drawdown_percent)],['最低结算权益',money(funds.min_equity_cents)],['最大实际单注',money(funds.max_stake_cents)]];
        if(funds.mode==='martingale')entries.push(['当前 / 最高实际层级',funds.step+' / '+funds.max_step],['封顶次数',funds.cap_hits]);
        if(funds.mode==='win_streak_roll')entries.push(['当前 / 最高关数',funds.win_streak+' / '+funds.max_win_streak],['本轮余额',money(funds.roll_balance_cents)],['成功 / 耗尽 / 其他结束',funds.roll_success+' / '+funds.roll_bust+' / '+funds.roll_other],['完成 / 未完成 / 无效轮',funds.roll_completed+' / '+funds.roll_unfinished+' / '+funds.roll_invalid],['成功率（成功 / 有效结束）',percent(funds.roll_success_percent)+' · '+funds.roll_success+' / '+funds.roll_completed],['盈利 / 亏损 / 持平轮',funds.roll_profit_rounds+' / '+funds.roll_loss_rounds+' / '+funds.roll_flat_rounds],['最佳 / 最差轮净利',money(funds.best_roll_net_cents)+' / '+money(funds.worst_roll_net_cents)]);
        entries.push(['起注 / 加码资金不足次数',funds.insufficient_base_count+' / '+funds.insufficient_next_count],['单注超限次数',funds.stake_limit_stops]);
        const dl=node('dl',undefined,'lab-summary');entries.forEach(([name,value])=>{const d=node('div');d.append(node('dt',name),node('dd',String(value)));dl.append(d)});target.append(dl);
        if(funds.mode==='martingale'){const detail=node('details',undefined,'lab-budget');detail.append(node('summary','各层实际下注次数'),node('p',(funds.step_counts||[]).map((count,index)=>count?'第'+(index+1)+'层 '+count+'次':'').filter(Boolean).join(' · ')||'尚无实际下注','lab-muted'));target.append(detail);}
        if(funds.mode==='win_streak_roll'){const detail=node('details',undefined,'lab-budget');detail.append(node('summary','各关到达轮数'),node('p',(funds.stage_counts||[]).map((count,index)=>count?'第'+(index+1)+'关 '+count+'轮':'').filter(Boolean).join(' · ')||'尚无已到达关数','lab-muted'));target.append(detail);}
        target.append(node('p','更改本金或基础注额需在“管理实验”中修改并新建回测。停止下注后仍会继续核对剩余输入，资金不会恢复。','lab-muted'));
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
        function openComparison(source,origin,trigger){if(ui.openDrawer('labStakingPanel',trigger||$('labResearchButton'))===false)return;reset();current={source,origin,candidates:[]};message('');
            const form=node('form');form.noValidate=true;body.append(form);const grid=node('div',undefined,'lab-form-grid');
            const name=input('labStakingName','text',(origin.name+' · 资金对照').slice(0,80)),start=input('labStakingStart','date',origin.start_date||''),end=input('labStakingEnd','date',origin.end_date||''),capital=input('labStakingCapital','number'),limit=input('labStakingLimit','number',limits[origin.metric]);name.maxLength=80;capital.min=1;capital.max=100000000;capital.step='.01';limit.min=1;limit.max=limits[origin.metric];limit.step='.01';
            grid.append(field('对照名称',name),field('开始日期（北京时间）',start),field('结束日期（北京时间）',end),field('共同初始本金（元）',capital),field('共同单注上限（元）',limit));form.append(node('p',origin.predictor_name+' · '+origin.condition_name+' · 基础金额 '+origin.stake_amount+' 元','lab-note'),node('p','沿用所选条件、冻结赔率和完整风控；每个方案独立使用相同本金，成绩从零计算。','lab-muted'),grid,node('h3','固定基准：均注 · 资金模拟'));
            const candidates=node('div');form.append(candidates);const add=button('添加第二个候选','labStakingAdd',()=>{addCandidate();invalidate();});form.append(add);
            function addCandidate(){const index=current.candidates.length+1,card=node('section',undefined,'lab-self-card'),label=input('labStakingCandidate'+index+'Label','text',index===1?'有限倍投':'倍投方案二');label.maxLength=60;card.append(field('候选'+index+'名称',label));const editor=createEditor(card,{prefix:'labStakingCandidate'+index,candidate:true,metrics:()=>[origin.metric],base:()=>origin.stake_amount});candidates.append(card);current.candidates.push({label,editor,card});if(index===2)card.append(button('移除第二个候选','labStakingRemove',()=>{card.remove();current.candidates.pop();invalidate();}));controls();}
            addCandidate();const result=node('div');result.id='labStakingPreviewResult';const actions=node('div',undefined,'lab-actions');
            actions.append(button('预览对照','labStakingPreview',()=>run(async()=>{payload=value();preview=await ui.request(base+'/staking-studies/preview','POST',payload);result.replaceChildren(node('p','将创建 '+preview.new_experiments+' 个独立版本，剩余容量 '+preview.capacity.remaining_saved+'。','lab-note'));preview.variants.forEach(v=>result.append(node('p',v.label+'：'+describe(v.staking_policy))));[...(preview.blockers||[]),...(preview.warnings||[])].forEach(v=>result.append(node('p',v.message||v,'lab-muted')));message('已预览，请选择保存草稿或加入队列。');})),button('保存草稿','labStakingSave',()=>save(false),true),button('保存并加入队列','labStakingQueue',()=>save(true),true));form.append(result,actions);
            function invalidate(){preview=null;payload=null;retry=null;dirty=true;result.textContent='配置已修改，请重新预览。';controls();}
            function value(){const initial=number(capital,'初始本金',1,100000000),maxStake=number(limit,'单注上限',1,limits[origin.metric]);if(initial<origin.stake_amount)invalid(capital,'初始本金不得低于基础注额。');return {source,start_date:start.value,end_date:end.value,initial_capital:initial,max_stake:maxStake,candidates:current.candidates.map(c=>({label:c.label.value.trim(),strategy:c.editor.value()}))};}
            function save(enqueue){run(async()=>{if(!preview?.available||!payload)return;const body={...payload,name:name.value.trim(),enqueue,preview_revision:preview.preview_revision};const signature=JSON.stringify(body);if(!retry||retry.signature!==signature)retry={signature,body:{...body,request_id:crypto.randomUUID()}};const response=await ui.request(base+'/staking-studies','POST',retry.body);dirty=false;ui.dismissDrawer('labStakingPanel',false);reset();await ui.refresh(false);await ui.openStudy(response.study.id);});}
            form.addEventListener('input',invalidate);form.addEventListener('change',invalidate);form.addEventListener('submit',e=>{e.preventDefault();$('labStakingPreview').click()});controls();
        }
        window.RuleLabStaking.openComparison=openComparison;
        $('labStakingDetailButton').addEventListener('click',()=>{const context=ui.getContext(),b=context.detailBatch,e=context.detailExperiment;if(!b||!e)return;openComparison({kind:'experiment',batch_id:b.id,experiment_id:e.id},{...b,condition_name:e.name,name:b.name,stake_amount:b.stake_amount},$('labResearchButton'));});
    }
    window.RuleLabStaking={createEditor,describe,renderFunds,status,modeNames};document.addEventListener('rulelab:ready',initialize);initialize();
}());
