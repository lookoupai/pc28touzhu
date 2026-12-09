(function () {
    'use strict';
    let initialized=false;
    function initialize() {
        if(initialized||!window.RuleLabUI)return;initialized=true;
        const ui=window.RuleLabUI,$=id=>document.getElementById(id),base='/api/platform/rule-lab';
        const metricNames={big_small:'大小',odd_even:'单双',combo:'组合',kill_group:'杀组'},statusNames={queued:'等待运行',running:'运行中',paused:'手动暂停',completed:'已完成',removed:'已移出队列',error:'需要处理',resource_paused:'资源限制暂停'};
        const body=$('labSelfBody'),panel=$('labSelfServicePanel'),drafts=new Map(),receipts=new Map();let view=null,busy=false,leaveAction=null,templates=[];
        const node=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=text;if(cls)n.className=cls;return n;};
        const button=(text,fn,id,primary=false)=>{const b=node('button',text,'lab-button'+(primary?' lab-button-primary':''));b.type='button';if(id)b.id=id;b.addEventListener('click',fn);return b;};
        const note=text=>node('p',text,'lab-muted');
        const conditionLabel=c=>c.metric==='kill_group'?ui.conditionName(c):c.name;
        function input(id,type='text',value=''){const n=node('input');n.id=id;n.type=type;if(type==='checkbox')n.checked=Boolean(value);else n.value=value;return n;}
        function select(id,options,value){const n=node('select');if(id)n.id=id;options.forEach(([key,label])=>{const o=node('option',label);o.value=key;n.append(o);});if(value!==undefined)n.value=value;return n;}
        function field(label,control){const wrap=node('div',undefined,'lab-field'),caption=node('label',label);if(control.id)caption.htmlFor=control.id;else{control.id='labSelfField'+(++field.sequence);caption.htmlFor=control.id;}wrap.append(caption,control);return wrap;}field.sequence=0;
        function checkbox(text,attrs={},checked=false){const l=node('label',undefined,'lab-self-check'),c=input('', 'checkbox',checked);Object.assign(c.dataset,attrs);l.append(c,node('span',text));return l;}
        function message(text,error=false){ui.feedback('labSelfFeedback',text,error);}
        const key=t=>t.builtin?'builtin:'+t.ref.key+':'+t.metrics[0]:'custom:'+t.id;
        const clone=v=>structuredClone(v);
        function copyName(template){const names=new Set(templates.filter(t=>t.kind===template.kind).map(t=>t.name));for(let i=1;i<=101;i++){const suffix=i===1?'（副本）':'（副本'+i+'）',name=Array.from(template.name).slice(0,60-Array.from(suffix).length).join('')+suffix;if(!names.has(name))return name;}throw Error('副本名称已满，请新建并设置名称。');}
        async function readTemplates(){const response=await ui.request(base+'/templates');templates=response.templates;return templates;}
        async function run(task){
            if(busy||ui.getContext().mutating||ui.getContext().accessDenied)return;
            const locked=[...panel.querySelectorAll('input,select,textarea,button')].map(n=>[n,n.disabled]);
            busy=true;panel.setAttribute('aria-busy','true');ui.setBusy(true);locked.forEach(([n])=>n.disabled=true);
            try{return await task();}catch(error){if(error.status===401||error.status===403){ui.denyAccess();ui.feedback('statusMessage',error.message,true);}else message(error.message+(error.unknown?'；可再次提交原请求核对结果。':''),true);}
            finally{busy=false;locked.forEach(([n,was])=>{if(n.isConnected)n.disabled=was;});ui.setBusy(false);panel.setAttribute('aria-busy','false');if(view?.controls)view.controls();}
        }
        async function write(path,payload){const signature=path+JSON.stringify(payload);if(!receipts.has(signature))receipts.set(signature,crypto.randomUUID());const result=await ui.request(base+path,'POST',{...payload,request_id:receipts.get(signature)});receipts.delete(signature);return result;}
        function mark(){if(view)view.dirty=true;}
        function saveView(){if(view?.dirty){const fragment=document.createDocumentFragment();fragment.append(...body.childNodes);view.fragment=fragment;drafts.set(view.kind,view);}}
        function dismiss(restore=true){$('labSelfLeave').hidden=true;ui.dismissDrawer('labSelfServicePanel',restore);}
        function guard(restore=true,then=null){if(!view?.dirty)return true;leaveAction=()=>{dismiss(restore);if(then)then();};$('labSelfLeave').hidden=false;$('labSelfStay').focus();return false;}
        function enter(kind,title,trigger,build){
            if(busy||ui.getContext().accessDenied)return;
            const proceed=()=>{
                if(view?.kind===kind&&body.childNodes.length&&view.dirty){ui.openDrawer('labSelfServicePanel',trigger);return;}
                saveView();const prior=drafts.get(kind);body.replaceChildren();view=prior||{kind,dirty:false};$('labSelfTitle').textContent=title;message('');
                if(prior){body.append(prior.fragment);drafts.delete(kind);}else build(view);
                ui.openDrawer('labSelfServicePanel',trigger);
            };
            if(!panel.hidden&&view?.dirty&&view.kind!==kind){guard(false,proceed);return;}proceed();
        }
        $('labSelfClose').addEventListener('click',()=>ui.closeActiveDrawer(true));
        $('labSelfKeep').addEventListener('click',()=>{const next=leaveAction;leaveAction=null;$('labSelfLeave').hidden=true;if(next)next();});
        $('labSelfDiscard').addEventListener('click',()=>{if(view){view.dirty=false;drafts.delete(view.kind);}body.replaceChildren();const next=leaveAction;leaveAction=null;if(next)next();});
        $('labSelfStay').addEventListener('click',()=>{$('labSelfLeave').hidden=true;leaveAction=null;});
        window.addEventListener('beforeunload',event=>{if(view?.dirty||drafts.size){event.preventDefault();event.returnValue='';}});
        function reset(){drafts.clear();receipts.clear();templates=[];leaveAction=null;view=null;body.replaceChildren();dismiss(false);}
        ui.register({drawerId:'labSelfServicePanel',close:guard,reset,bulk:()=>enter('bulk','新建实验',$('labNewExperiment'),buildBulk),compare:()=>enter('compare','选择风控对照',$('labCompareButton'),buildComparison)});
        $('labTemplatesButton').addEventListener('click',()=>enter('templates','模板库',$('labTemplatesButton'),v=>run(async()=>{await readTemplates();library(v);})));
        $('labQueueButton').addEventListener('click',()=>enter('queue','运行队列',$('labQueueButton'),buildQueue));
        $('labChaseStudyButton').addEventListener('click',()=>enter('chase','来源倍投实验',$('labChaseStudyButton'),buildChase));

        function buildChase(v){
            run(async()=>{
                const options=await ui.request(base+'/options'),context=ui.getContext();body.replaceChildren();v.dirty=false;
                const form=node('form');form.noValidate=true;form.addEventListener('submit',e=>e.preventDefault());
                const name=input('labChaseName','text','来源 · 四玩法追损段对照'),source=select('labChaseSource',options.predictors.map(p=>[String(p.id),p.name]),String(context.batch?.predictor_id||options.predictors[0]?.id||''));name.maxLength=80;
                const start=input('labChaseStart','date',context.batch?.start_date||''),end=input('labChaseEnd','date',context.batch?.end_date||''),capital=input('labChaseCapital','number',1000),total=input('labChaseTotal','number',3),cooldown=input('labChaseCooldown','number',10),odds=select('labChaseOdds',options.settlement_rules.map(r=>[r.id,r.name]),'pc28_high_regular');
                capital.min=1;capital.step='.01';total.min=1;total.max=500;total.step=1;cooldown.min=0;cooldown.step=1;
                const grid=node('div',undefined,'lab-form-grid'),metrics=node('div',undefined,'lab-actions');
                grid.append(field('比较组名称',name),field('预测来源',source),field('开始日期（北京时间）',start),field('结束日期（完整历史日）',end),field('每个版本的初始本金（元）',capital),field('每期基础总投入（元）',total),field('结算赔率',odds),field('开轮间隔（期）',cooldown));
                Object.entries(metricNames).forEach(([metric,label])=>metrics.append(checkbox(label,{chaseMetric:metric},true)));
                form.append(note('每种玩法使用综合条件 v2 的全部条件，包含无条件基准；每个条件独立模拟资金。'),grid,metrics,
                    note('每种玩法包含：均注3层段、均注4层段、2倍3层、2倍4层、3倍3层、4倍3层。倍投与相同层数的均注配对。'),
                    note('单期净盈利结束追损段；净亏损升层，末层亏损结束；整期持平保持。结束后重新等待条件及开轮间隔，跨日继续，不补本金。'),
                    note('统一关闭轮止盈止损、日止盈止损和命中率熔断；保留实际余额和每注500元上限（杀组为每组合）。包含杀组时，基础总投入须为3的整数倍，三笔均分。'));
                let preview=null,prepared=null;const summary=node('p',undefined,'lab-note');summary.id='labChaseSummary';const details=node('div'),actions=node('div',undefined,'lab-actions');
                function value(){return {predictor_id:Number(source.value),metrics:[...metrics.querySelectorAll('input:checked')].map(n=>n.dataset.chaseMetric),start_date:start.value,end_date:end.value,initial_capital:Number(capital.value),base_total_amount:Number(total.value),settlement_rule_id:odds.value,cooldown_issues:Number(cooldown.value)}}
                const inspect=button('预览来源实验',()=>run(async()=>{prepared=value();preview=await ui.request(base+'/chase-studies/preview','POST',prepared);summary.textContent='将创建 '+preview.batch_count+' 个方案，合计 '+preview.new_experiments+' 个独立版本；按玩法与层数配对均注。';details.replaceChildren();preview.metrics.forEach(m=>{const box=node('section',undefined,'lab-self-card');box.append(node('h3',m.name+' · '+m.condition_count+'个条件'),note('起注 '+m.stake_amount+' 元'+(m.metric==='kill_group'?' / 每组合；一期三笔':' / 每注')));m.variants.forEach(p=>box.append(note(p.label+'：整期金额 '+p.sequence_stakes.join(' → ')+'；整段全亏 '+p.sequence_loss_amount+' 元')));details.append(box)});if(preview.blockers.length)message(preview.blockers.map(b=>b.message).join('；'),true);}), 'labChasePreview');
                const save=button('保存草稿',()=>submit(false),'labChaseSave'),queue=button('保存并开始回测',()=>submit(true),'labChaseQueue',true);actions.append(inspect,save,queue);form.append(summary,details,actions);body.append(form);
                v.controls=()=>{save.disabled=busy||!preview?.available;queue.disabled=busy||!preview?.available};
                function invalidate(){preview=null;prepared=null;summary.textContent='配置已修改，请重新预览。';mark();v.controls()}
                form.addEventListener('input',invalidate);form.addEventListener('change',invalidate);
                async function submit(enqueue){await run(async()=>{if(!preview?.available)return;const result=await write('/chase-studies',{...prepared,name:name.value.trim(),preview_revision:preview.preview_revision,enqueue});v.dirty=false;preview=null;prepared=null;message('已创建来源倍投比较组 #'+result.study.id+(enqueue?'，先核对输入再计算。':'，保存为草稿。'));await ui.refresh(false);});}
                v.controls();
            });
        }

        function copyTemplate(v,t,kind){editor(v,{...clone(t),id:null,builtin:false,name:copyName(t),copy:true},kind);}
        function confirmTemplateDelete(v,t,kind,container,trigger){
            if(busy||ui.getContext().mutating)return;
            const existing=body.querySelector('[data-template-delete-panel]');
            if(existing){existing.querySelector('[data-template-delete-cancel]').focus();return;}
            const confirmation=node('section',undefined,'lab-delete-confirm');confirmation.dataset.templateDeletePanel='';
            confirmation.setAttribute('aria-labelledby','labTemplateDeleteTitle');
            const title=node('h3','删除模板“'+t.name+'”？');title.id='labTemplateDeleteTitle';
            confirmation.append(title,note('删除后不再用于新建实验。已经创建的实验、成绩和排队任务会保留。'));
            if(v.dirty)confirmation.append(note('当前未保存的模板修改也会放弃。'));
            const cancel=button('取消',()=>{confirmation.remove();trigger.focus();});cancel.dataset.templateDeleteCancel='';
            const confirm=button('确认删除模板',()=>run(async()=>{
                await write('/templates/'+t.id+'/delete',{expected_revision:t.revision});
                // A committed delete should still be visible if refreshing the library fails.
                templates=templates.filter(item=>item.id!==t.id);v.dirty=false;library(v,kind);
                message('模板已删除；原实验与成绩保留。');$('labTemplateNew').focus();
            }));confirm.dataset.templateDeleteConfirm='';confirm.classList.add('lab-button-danger');
            const actions=node('div',undefined,'lab-actions');actions.append(cancel,confirm);confirmation.append(actions);container.append(confirmation);
            cancel.focus();confirmation.scrollIntoView({block:'nearest'});
        }
        function deleteTemplateButton(v,t,kind,container){
            const control=button('删除模板',()=>confirmTemplateDelete(v,t,kind,container,control));
            control.dataset.templateAction='delete';control.classList.add('lab-button-danger');return control;
        }
        function library(v,kind=v.templateKind||'condition'){
            body.replaceChildren();v.dirty=false;v.templateKind=kind;v.controls=null;
            const tabs=node('div',undefined,'lab-actions'),search=input('labTemplateSearch','search'),metric=select('labTemplateFilter',[['','全部玩法'],...Object.entries(metricNames)]),list=node('div');
            search.placeholder='搜索模板名称';tabs.append(button('条件模板',()=>library(v,'condition')),button('风控模板',()=>library(v,'risk')),button('倍投对比模板',()=>library(v,'staking'),'labStakingTemplatesTab'),button('新建模板',()=>editor(v,null,kind),'labTemplateNew',true));
            body.append(tabs,field('搜索模板',search),field('适用玩法',metric),note('自己新建或复制的模板可以编辑、删除。系统预置模板不能删除，可复制后修改。删除模板不影响已有实验和成绩。'),list);
            function render(){list.replaceChildren();const rows=templates.filter(t=>t.kind===kind&&(!metric.value||t.metrics.includes(metric.value))&&t.name.toLowerCase().includes(search.value.toLowerCase()));
                const own=node('section'),system=node('section');own.append(node('h3','我创建的模板'));list.append(own);
                const custom=rows.filter(t=>!t.builtin),presets=rows.filter(t=>t.builtin);
                if(!custom.length)own.append(note(search.value||metric.value?'没有符合筛选的自建模板。':'还没有自建模板。点击“新建模板”，或复制下方系统预置；保存后即可编辑、删除。'));
                if(presets.length){system.append(node('h3','系统预置模板'),note('系统预置只供查看和复制，不能直接编辑或删除。'));list.append(system);}
                [...custom,...presets].forEach(t=>{const row=node('article',undefined,'lab-self-card');row.dataset.templateRef=key(t);row.append(node('h3',t.name),note(t.metrics.map(m=>metricNames[m]).join(' / ')+' · '+(t.builtin?'系统预置 · 不能删除':'我创建的 · 可编辑、删除')+' · v'+t.revision+(t.condition_count?' · '+t.condition_count+' 条条件':'')));if(t.description)row.append(note(t.description));
                    const actions=node('div',undefined,'lab-actions');const action=(label,kind,fn)=>{const b=button(label,fn);b.dataset.templateAction=kind;actions.append(b);};
                    action('查看','view',()=>editor(v,t,kind,true));action('复制','copy',()=>copyTemplate(v,t,kind));
                    if(!t.builtin){action('编辑','edit',()=>editor(v,t,kind));actions.append(deleteTemplateButton(v,t,kind,row));}row.append(actions);(t.builtin?system:own).append(row);
                });}
            search.addEventListener('input',render);metric.addEventListener('change',render);render();
        }
        const conditionTypes=[['miss_streak','预测连错'],['hit_streak','预测连中'],['draw_streak','连续开出'],['draw_absence','连续不出'],['hit_rate','近 N 期预测方向命中率']];
        function editor(v,template,kind,readonly=false){
            body.replaceChildren();message('');v.dirty=false;v.controls=null;
            const form=node('form');form.id='labTemplateForm';form.noValidate=true;
            if(template?.builtin)form.append(note('这是系统预置模板，不能直接编辑或删除。可以复制为自己的模板，再修改或删除。'));
            const name=input('labTemplateName','text',template?.name||''),description=node('textarea');name.maxLength=60;description.id='labTemplateDescription';description.maxLength=300;description.value=template?.description||'';
            const metric=select('labTemplateMetric',Object.entries(metricNames),template?.metrics?.[0]||ui.getContext().batch?.metric||'odd_even'),top=node('div',undefined,'lab-form-grid');
            top.append(field('名称（1～60字符）',name),field('玩法',metric));form.append(top,field('说明（最多300字符）',description));
            const list=node('div'),result=node('div');result.id='labTemplatePreview';let riskPrefix='labTemplateRisk';
            const currentMetric=()=>metric.value;
            function addCondition(c={type:'miss_streak',operator:'gte',threshold:3}){
                const row=node('div',undefined,'lab-condition-editor');row.dataset.conditionRow='';
                const enabled=input('', 'checkbox',true),type=select('',conditionTypes,c.type),operator=select('',[['gte','≥'],['lte','≤']],c.operator||'gte'),threshold=input('','text',c.threshold??3),windowSize=select('',[['20','20'],['50','50'],['100','100']],String(c.window_size||20));
                const direction=select('',[],c.bet_value),remove=button('移除',()=>{row.remove();mark();});
                function directions(){const values=currentMetric()==='big_small'?['大','小']:currentMetric()==='odd_even'?['单','双']:['大单','大双','小单','小双'],previous=direction.value;direction.replaceChildren();values.forEach(value=>{const option=node('option',value);option.value=value;direction.append(option);});direction.value=values.includes(previous)?previous:(c.bet_value||values[0]);}
                directions();for(const [k,n] of Object.entries({enabled,type,operator,threshold,window_size:windowSize,bet_value:direction}))n.dataset.conditionField=k;
                const enabledLabel=checkbox('启用',{},true);enabledLabel.replaceChildren(enabled,node('span','启用'));
                const directionField=field('方向',direction),windowField=field('窗口',windowSize);row.append(enabledLabel,field('条件类型',type),directionField,field('比较',operator),field('阈值（逗号分隔多值）',threshold),windowField,remove);
                function update(){
                    const grouped=currentMetric()==='kill_group',labels={miss_streak:'预测连续未覆盖',hit_streak:'预测连续覆盖',draw_streak:'连续不出（杀组连续覆盖）',draw_absence:'连续开出（杀组连续未覆盖）',hit_rate:'近 N 期预测覆盖率'};
                    [...type.options].forEach(option=>{option.textContent=grouped?labels[option.value]:conditionTypes.find(([key])=>key===option.value)[1];});
                    directionField.querySelector('label').textContent=grouped?'开奖组合':'方向';
                    directionField.hidden=!['draw_streak','draw_absence'].includes(type.value);windowField.hidden=type.value!=='hit_rate';threshold.placeholder=type.value==='hit_rate'?'例如 35,40,45':'例如 3,5,7';
                }
                type.addEventListener('change',update);metric.addEventListener('change',()=>{directions();update();mark();});update();list.append(row);
            }
            let stakingDefinition;
            if(kind==='staking'){
                const definition=template?.definition||{},multipliers=input('labTemplateMultipliers','text',(definition.multipliers||[2,3,4]).join(',')),steps=input('labTemplateSteps','text',(definition.max_steps||[2,3,4,5,6]).join(',')),refund=select('labTemplateRefund',[['hold','保持当前层'],['reset','复位首层']],definition.refund_action||'hold'),cap=select('labTemplateCap',[['stop_round','结束本轮'],['reset','复位首层'],['hold','保持末层']],definition.cap_action||'stop_round');
                const metrics=node('div',undefined,'lab-actions');Object.entries(metricNames).forEach(([m,label])=>metrics.append(checkbox(label,{stakingMetric:m},template?.metrics?.includes(m)||(!template&&m===metric.value))));
                form.append(note('倍数×层数展开为对照候选，最多15个；层数包含首层。应用时沿用所选实验的起注、条件、赔率、方向与风控，并独立设置相同本金。'),node('h3','适用玩法'),metrics,field('整数倍数（逗号分隔，例如2,3,4）',multipliers),field('层数（逗号分隔，例如2,3,4,5,6）',steps),field('整期持平后',refund),field('末层亏损后',cap));
                stakingDefinition=()=>{const parse=n=>{const items=n.value.split(/[,，\s]+/).filter(Boolean).map(Number);if(!items.length||items.some(x=>!Number.isInteger(x)))throw Error('倍数和层数必须填写整数。');return items};return {metrics:[...metrics.querySelectorAll('input:checked')].map(n=>n.dataset.stakingMetric),multipliers:parse(multipliers),max_steps:parse(steps),refund_action:refund.value,cap_action:cap.value}};
            }else if(kind==='condition'){
                form.append(note('每条条件是一个独立实验；无条件基准固定保留。最多50条去重后的条件，阈值范围1～100；命中率0～100%。'),node('p','✓ 无条件基准（固定保留）','lab-note'),list,button('添加条件',()=>{addCondition();mark();},'labConditionAdd'));
                (template?.definition?.conditions||[]).filter(c=>c.type!=='always').forEach(addCondition);
            }else{
                const metrics=node('div',undefined,'lab-actions');metrics.id='labRiskTemplateMetrics';Object.entries(metricNames).forEach(([m,label])=>metrics.append(checkbox(label,{riskMetric:m},template?.metrics?.includes(m)||(!template&&m===metric.value))));form.append(node('h3','适用玩法'),metrics);
                const target=node('div');form.append(target);ui.createRiskEditor(riskPrefix,target);ui.renderRiskPresets(riskPrefix,metric.value);
                ui.fillRisk(riskPrefix,template?.definition?.policy||ui.getContext().batch?.risk_policy||{version:1,mode:'legacy'});
                metric.addEventListener('change',()=>ui.renderRiskPresets(riskPrefix,metric.value));
                form.append(button('复制当前实验风控',()=>{if(ui.getContext().batch){ui.fillRisk(riskPrefix,ui.getContext().batch.risk_policy);mark();}}));
            }
            function payload(){
                const value={kind,name:name.value.trim(),description:description.value.trim()};
                if(!value.name||value.name.length>60)throw Error('请填写1～60字符的模板名称。');
                if(kind==='staking')value.definition=stakingDefinition();
                else if(kind==='risk'){const policy=ui.riskValue(riskPrefix),issue=ui.riskError(policy);if(issue)throw Error(issue);value.definition={metrics:[...form.querySelectorAll('[data-risk-metric]:checked')].map(n=>n.dataset.riskMetric),policy};if(!value.definition.metrics.length)throw Error('请至少选择一种适用玩法。');}
                else {const conditions=[{type:'always'}];list.querySelectorAll('[data-condition-row]').forEach(row=>{const f=k=>row.querySelector('[data-condition-field="'+k+'"]');if(!f('enabled').checked)return;const type=f('type').value,values=f('threshold').value.split(/[,，\s]+/).filter(Boolean);if(!values.length)throw Error('请填写条件阈值。');values.forEach(value=>{const c={type,operator:f('operator').value,threshold:Number(value)};if(!Number.isFinite(c.threshold))throw Error('阈值必须是有效数字。');if(type==='hit_rate')c.window_size=Number(f('window_size').value);if(['draw_streak','draw_absence'].includes(type))c.bet_value=f('bet_value').value;conditions.push(c);});});value.definition={metric:metric.value,conditions};}
                return value;
            }
            const actions=node('div',undefined,'lab-actions');actions.append(button('预览条件与校验',()=>run(async()=>{const preview=await ui.request(base+'/templates/preview','POST',payload());result.replaceChildren(note((kind==='condition'?preview.condition_count+' 条条件；去重 '+preview.duplicates_removed+' 条。':kind==='staking'?preview.candidates.length+' 个倍投候选，加一个均注基准。':'风控参数校验通过。')+(preview.warnings||[]).join('；')));(preview.conditions||[]).forEach(c=>result.append(note(conditionLabel(c))));(preview.candidates||[]).forEach(c=>result.append(note(c.label)));}),'labTemplatePreviewButton'));
            const save=button('保存模板',()=>{} ,'labTemplateSave',true);save.type='submit';actions.append(save,button('返回模板库',()=>{if(v.dirty){message('修改尚未保存。请保存，或使用下方“放弃修改”。');return;}library(v,kind);}),button('放弃修改',()=>library(v,kind)));
            form.append(result,actions);body.append(form);form.addEventListener('input',mark);form.addEventListener('change',mark);
            form.addEventListener('submit',event=>{event.preventDefault();if(readonly)return;run(async()=>{const data=payload(),editing=template?.id&&!template.copy;if(editing)delete data.kind;await write(editing?'/templates/'+template.id+'/edit':'/templates',{...data,...(editing?{expected_revision:template.revision}:{})});v.dirty=false;await readTemplates();library(v,kind);message('模板已保存；已有实验保持原冻结配置。');});});
            if(readonly){form.dataset.readonly='true';form.querySelectorAll('input,select,textarea,button').forEach(n=>n.disabled=true);body.append(button('返回模板库',()=>library(v,kind)));}
            if(template){
                const controls=node('div',undefined,'lab-actions');
                if(readonly){controls.append(button('复制为我的模板',()=>copyTemplate(v,template,kind),'labTemplateCopy'));
                    if(!template.builtin)controls.append(button('编辑模板',()=>editor(v,template,kind),'labTemplateEdit'));}
                if(template.id&&!template.builtin&&!template.copy)controls.append(deleteTemplateButton(v,template,kind,form));
                if(controls.childNodes.length)form.append(controls);
            }
        }
        function capacityText(capacity={}){const storage=capacity.storage_used_bytes==null?'空间状态未知':Math.round(capacity.storage_used_bytes/1048576)+' / '+Math.round((capacity.storage_budget_bytes||0)/1048576)+' MiB';return '已保存 '+(capacity.saved??'—')+' 版本；目录已用 '+storage+'。当前运行 '+(capacity.running??'—')+' / '+(capacity.max_running??'—')+'。';}
        function buildBulk(v){
            body.replaceChildren(note('正在读取可选来源与模板…'));
            run(async()=>{
                await readTemplates();body.replaceChildren();const context=ui.getContext(),options=context.options;if(!options)throw Error('实验配置未加载，请先刷新主页面。');
                const form=node('form');form.noValidate=true;form.id='labBulkForm';
                const sourceSearch=input('labBulkSourceSearch','search'),sourceList=node('div',undefined,'lab-choice-list');sourceSearch.placeholder='搜索来源';
                (options.predictors||[]).forEach(p=>sourceList.append(checkbox(p.name,{sourceId:String(p.id)},p.id===context.batch?.predictor_id)));
                sourceSearch.addEventListener('input',()=>{[...sourceList.children].forEach(l=>l.hidden=!l.textContent.toLowerCase().includes(sourceSearch.value.toLowerCase()));});
                const mode=select('labBulkMode',[['backtest','历史回测'],['live','前向模拟']],'backtest'),start=input('labBulkStart','date',context.batch?.start_date||''),end=input('labBulkEnd','date',context.batch?.end_date||''),stake=input('labBulkStake','number',options.default_stake_amount||1),grid=node('div',undefined,'lab-form-grid');stake.min='0.01';stake.max='10000';stake.step='1';grid.append(field('观察方式',mode),field('每注模拟金额',stake),field('开始日期（北京时间）',start),field('结束日期（北京时间）',end));
                const metrics=node('div',undefined,'lab-actions'),configs=node('div'),configViews=new Map(),names=new Map();
                Object.entries(metricNames).forEach(([metric,label])=>metrics.append(checkbox(label,{metricCheck:metric},metric===(context.batch?.metric||'odd_even'))));
                form.append(note('新实验采用当前口径 v2：开奖日记账、决策日准入、开轮日计次。复制原风控数值后需要重新运行；旧成绩不作为新口径成绩。'),node('h3','1. 来源与回测区间'),field('搜索来源（最多20个）',sourceSearch),sourceList,grid,node('h3','2. 各玩法条件与风控'),metrics,configs,note('各玩法可独立选择一至两套赔率，默认 OK 游戏网盘与高赔常规，保存时冻结。条件之间互相独立。杀组金额按三笔核算，请与其他玩法分开创建。前向模拟只保存草稿。'));
                const fundingTarget=node('div');grid.after(fundingTarget);
                const funding=window.RuleLabStaking?.createEditor(fundingTarget,{prefix:'labBulkFunding',version:2,metrics:()=>[...metrics.querySelectorAll('input:checked')].map(c=>c.dataset.metricCheck),base:()=>Number(stake.value),baseInput:stake});
                metrics.addEventListener('change',event=>{const chosen=event.target;if(chosen.checked){if(chosen.dataset.metricCheck==='kill_group')metrics.querySelectorAll('input').forEach(n=>{if(n!==chosen)n.checked=false});else{const kill=metrics.querySelector('[data-metric-check="kill_group"]');if(kill)kill.checked=false}}funding?.refresh()});
                let preview=null,previewPayload=null;
                const summary=node('p',undefined,'lab-note');summary.id='labBulkPreviewSummary';const rows=node('div');rows.id='labBulkPreviewRows';const actions=node('div',undefined,'lab-actions');
                const previewButton=button('预览创建清单',()=>run(async()=>{const payload=value(),response=await ui.request(base+'/batches/preview','POST',payload);preview=response;previewPayload=payload;renderPreview(response);}), 'labBulkPreviewButton');
                const save=button('保存草稿',()=>submit(false),'labBulkSaveDraft',true),enqueue=button('保存并加入队列',()=>submit(true),'labBulkSaveQueue',true);actions.append(previewButton,save,enqueue);form.append(node('h3','3. 预览与保存'),summary,rows,actions);body.append(form);
                v.controls=()=>{save.disabled=busy||!preview?.available;enqueue.disabled=busy||!preview?.available||mode.value==='live';};
                function invalidate(){preview=null;previewPayload=null;summary.textContent='配置已修改，请重新预览后保存。';mark();v.controls();}
                function metricConfig(metric){
                    if(configViews.has(metric))return configViews.get(metric);
                    const section=node('section',undefined,'lab-self-card'),conditionSelect=select('',templates.filter(t=>t.kind==='condition'&&t.metrics.includes(metric)).map(t=>[key(t),t.name+' · v'+t.revision]),'builtin:basic_v2:'+metric);conditionSelect.dataset.conditionTemplate=metric;
                    const conditions=node('div',undefined,'lab-choice-list'),riskSelect=select('',[['manual','手动配置 / 当前实验风控'],...templates.filter(t=>t.kind==='risk'&&t.metrics.includes(metric)).map(t=>[key(t),t.name+' · v'+t.revision])],'manual');riskSelect.dataset.riskTemplate=metric;
                    const details=node('details',undefined,'lab-risk-box'),target=node('div'),prefix='labBulkRisk'+metric;details.append(node('summary','查看与编辑完整风控参数'),target);section.append(node('h3',metricNames[metric]),field('条件模板',conditionSelect),conditions,field('风控模板',riskSelect),details);configs.append(section);
                    const odds=node('div');odds.dataset.oddsMetric=metric;section.append(odds);const oddsEditor=ui.createOddsEditor(odds);
                    ui.createRiskEditor(prefix,target,{currentExecution:true});ui.renderRiskPresets(prefix,metric);const defaults=metric==='kill_group'?ui.riskValue(prefix):{version:1,mode:'legacy'};if(metric==='kill_group'){defaults.round.enabled=false;defaults.day.enabled=false;}ui.fillRisk(prefix,context.batch?.metric===metric?context.batch.risk_policy:defaults);
                    function renderConditions(){conditions.replaceChildren();const t=templates.find(t=>key(t)===conditionSelect.value);(t?.definition?.conditions||[]).forEach(c=>{const choice=checkbox(conditionLabel(c),{conditionKey:c.condition_key},true);choice.querySelector('input').disabled=c.type==='always';conditions.append(choice);});}
                    conditionSelect.addEventListener('change',renderConditions);riskSelect.addEventListener('change',()=>{const t=templates.find(t=>key(t)===riskSelect.value);if(t)ui.fillRisk(prefix,t.definition.policy);});target.addEventListener('change',()=>riskSelect.value='manual');renderConditions();
                    const result={section,conditionSelect,conditions,riskSelect,prefix,oddsEditor};configViews.set(metric,result);return result;
                }
                function updateMetrics(){metrics.querySelectorAll('input').forEach(c=>{if(c.checked)metricConfig(c.dataset.metricCheck).section.hidden=false;else if(configViews.has(c.dataset.metricCheck))configViews.get(c.dataset.metricCheck).section.hidden=true;});}
                metrics.addEventListener('change',updateMetrics);updateMetrics();
                mode.addEventListener('change',()=>{start.disabled=mode.value==='live';end.disabled=mode.value==='live';});
                form.addEventListener('input',event=>{if(event.target!==sourceSearch)invalidate();});form.addEventListener('change',event=>{if(event.target!==sourceSearch)invalidate();});form.addEventListener('submit',event=>{event.preventDefault();previewButton.click();});
                function value(){const sources=[...sourceList.querySelectorAll('input:checked')].map(n=>Number(n.dataset.sourceId));if(!sources.length||sources.length>20)throw Error('请选择1～20个来源。');const selected=[...metrics.querySelectorAll('input:checked')].map(c=>c.dataset.metricCheck);if(!selected.length)throw Error('请至少选择一种玩法。');
                    const metric_configs=selected.map(metric=>{const c=configViews.get(metric),t=templates.find(t=>key(t)===c.conditionSelect.value);if(!t)throw Error('请选择'+metricNames[metric]+'条件模板。');const condition_keys=[...c.conditions.querySelectorAll('input:checked')].map(n=>n.dataset.conditionKey),risk=templates.find(t=>key(t)===c.riskSelect.value),policy=ui.riskValue(c.prefix),issue=ui.riskError(policy,funding?.naturalExit());if(issue)throw Error(metricNames[metric]+'：'+issue);return {metric,condition_selection:{template_ref:t.ref,expected_revision:t.revision,condition_keys},risk_selection:risk?{template_ref:risk.ref,expected_revision:risk.revision}:{policy},settlement_rule_ids:c.oddsEditor.value()};});
                    return {current_execution_contract:true,mode:mode.value,sources,start_date:mode.value==='backtest'?start.value:null,end_date:mode.value==='backtest'?end.value:null,stake_amount:Number(stake.value),...(funding?.enabled()?{staking_policy:funding.value()}:{}),metric_configs,name_pattern:'{source} · {metric} · {template}',names:[...names.values()]};}
                function renderPreview(response){summary.textContent='将创建 '+response.batch_count+' 批次 / '+response.new_experiments+' 个版本。'+capacityText(response.capacity);rows.replaceChildren();
                    (response.blockers||[]).forEach(text=>rows.append(node('p',typeof text==='string'?text:text.message,'lab-feedback is-error')));(response.warnings||[]).forEach(text=>rows.append(note(typeof text==='string'?text:text.message)));
                    (response.batches||[]).forEach(b=>{const row=node('article',undefined,'lab-self-card'),name=input('', 'text',b.name);name.maxLength=80;name.addEventListener('change',()=>{names.set(b.predictor_id+':'+b.metric,{predictor_id:b.predictor_id,metric:b.metric,name:name.value.trim()});});row.append(field('批次名称',name),note(b.predictor_name+' · '+metricNames[b.metric]+' · '+b.condition_count+' 条件 / '+b.experiment_count+' 版本'),note((b.start_date||'前向')+' → '+(b.end_date||'持续观察')+' · 模板 v'+(b.template_snapshot?.revision||'—')),note(ui.riskSummary(b.risk_policy)),note('冻结赔率：'+(b.settlement_rules||[]).map(r=>r.name).join('、')));if(b.staking_policy){row.append(note(window.RuleLabStaking.describe(b.staking_policy)));(b.staking_diagnostics||[]).forEach(d=>{row.append(node('h4',d.settlement_rule_name));window.RuleLabStaking.renderDiagnostics(row,d.diagnostics)});}rows.append(row);});v.controls();}
                function submit(enqueueValue){run(async()=>{if(!preview?.available||!previewPayload)throw Error('请先完成有效预览。');const result=await write('/batches/bulk',{...previewPayload,preview_revision:preview.preview_revision,enqueue:enqueueValue});v.dirty=false;preview=null;message('已创建 '+result.batches.length+' 批次 / '+result.generated_count+' 版本'+(result.queued_count?'，'+result.queued_count+' 批次已加入队列。':'，已保存为草稿。'));rows.replaceChildren();summary.textContent='保存成功；可在结果页选择批次，或打开运行队列。';await ui.refresh(false);});}
                v.controls();
            });
        }

        function buildComparison(v){
            const batch=ui.getContext().batch;if(!batch){message('请先选择一个历史批次。',true);return;}
            body.replaceChildren(note('读取原实验冻结条件与赔率…'));
            run(async()=>{
                const responses=await Promise.allSettled([ui.request(base+'/batches/'+batch.id+'/comparison-preview'),readTemplates()]);for(const response of responses)if(response.status==='rejected')throw response.reason;const original=responses[0].value;
                body.replaceChildren();const form=node('form');form.noValidate=true;const name=input('labSelectiveName','text',batch.name+' · 风控对照');name.maxLength=80;
                const range=original.range,start=input('labCompareStart','date',range?.start_date||''),end=input('labCompareEnd','date',range?.end_date||''),dates=node('div',undefined,'lab-dates');
                start.required=true;end.required=true;start.max=end.max=new Date(Date.now()+8*3600000-86400000).toISOString().slice(0,10);
                const rangeBasis=note(range?(range.basis==='completed'?'默认采用原实验已完成区间。':'采用原配置区间，尚未验证输入。')+(range.message||''):'尚未读取到比较区间，请关闭后重新打开。');rangeBasis.id='labCompareRangeBasis';
                const dateError=node('p',undefined,'lab-field-error');dateError.id='labCompareDateError';start.setAttribute('aria-describedby','labCompareRangeBasis labCompareDateError');end.setAttribute('aria-describedby','labCompareRangeBasis labCompareDateError');
                dates.append(field('比较开始日期',start),field('比较结束日期',end),note('日期按北京时间计算。整个所选区间会自动运行，无需开启每日自动续算。'),rangeBasis,dateError);
                const preparation=note('保存后先完整准备并核对输入，完成前不计算成绩。');preparation.id='labComparePreparation';
                const conditionList=node('div',undefined,'lab-choice-list'),oddsList=node('div',undefined,'lab-choice-list'),candidates=node('div',undefined,'lab-choice-list');
                const selected=ui.getContext().selectedCondition?.condition_key;
                (original.conditions||[]).forEach(c=>conditionList.append(checkbox(conditionLabel(c),{compareCondition:c.condition_key},c.condition_key===selected)));
                if(batch.metric==='kill_group')conditionList.prepend(note('连续开出/不出按实际开奖统计。“杀小单连续覆盖”表示小单连续不出；“杀小单连续未覆盖”表示小单连续开出。这是开轮条件，下注方向仍按原实验的杀组设置。'));
                (original.settlement_rules||[]).forEach(r=>oddsList.append(checkbox(r.name,{compareOdds:r.id},true)));
                const fundingCompare=button('比较所选条件的倍投 / 资金方案',async()=>{
                    const chosen=await run(async()=>{
                        const conditions=[...conditionList.querySelectorAll('input:checked')],odds=[...oddsList.querySelectorAll('input:checked')];
                        if(conditions.length!==1||odds.length!==1)throw Error('倍投对比请先选择一个条件和一套赔率。');
                        const result=await ui.request(base+'/batches/'+batch.id),experiment=result.experiments.find(e=>e.condition_key===conditions[0].dataset.compareCondition&&e.settlement_rule_id===odds[0].dataset.compareOdds);
                        if(!experiment)throw Error('原条件已不可用，请刷新。');return {batch:result.batch,experiment};
                    });
                    if(!chosen)return;v.dirty=false;dismiss(false);
                    window.RuleLabStaking.openComparison({kind:'experiment',batch_id:batch.id,experiment_id:chosen.experiment.id},{...chosen.batch,condition_name:ui.conditionName(chosen.experiment.condition)},$('labCompareButton'));
                },'labCompareFunding');
                const baseline=checkbox('原风控基准（固定保留）',{},true);baseline.querySelector('input').disabled=true;candidates.append(baseline);
                const presets=[['round_tp_half','提前止盈'],['round_sl_half','提前止损'],['day_sl_half','降低日止损'],['gate_off','关闭全部启用日层的命中率熔断']];
                presets.forEach(([key,label])=>{const variant=(original.variants||[]).find(x=>x.key===key),choice=checkbox(label,{candidateKey:key});if(variant?.available===false){choice.querySelector('input').disabled=true;choice.append(node('small','：'+variant.reason));}candidates.append(choice);});
                templates.filter(t=>t.kind==='risk'&&t.metrics.includes(batch.metric)).forEach(t=>candidates.append(checkbox(t.name+' · v'+t.revision+'（完整政策，可能包含多项变化）',{candidateTemplate:String(t.id)})));
                const thresholds=input('labCompareThresholds','text',''),samples=input('labCompareSamples','text','');thresholds.placeholder='例如 25,40,50';samples.placeholder='例如 20,30';
                const custom=checkbox('添加本次自定义风控（不保存为模板）',{candidateCustom:'true'}),customEditor=node('details'),customTarget=node('div');customEditor.append(node('summary','编辑本次自定义风控'),customTarget);ui.createRiskEditor('labCompareRisk',customTarget);ui.renderRiskPresets('labCompareRisk',batch.metric);ui.fillRisk('labCompareRisk',batch.risk_policy);
                const summary=node('p',undefined,'lab-note');summary.id='labSelectiveSummary';const changes=node('div');changes.id='labSelectiveChanges';let preview=null,payload=null,unconfirmed=null,frozenFields=null;
                const previewButton=button('预览方案差异',()=>run(async()=>{payload=value();preview=await ui.request(base+'/studies/preview','POST',payload);summary.textContent='比较区间：'+payload.start_date+' ～ '+payload.end_date+'。'+preview.candidate_count+' 个互异方案 · '+preview.new_experiments+' 个版本。'+capacityText(preview.capacity);preparation.textContent=preview.input_preparation?.message||'保存后先完整准备并核对输入，完成前不计算成绩。';changes.replaceChildren();(preview.variants||[]).forEach(item=>{const card=node('article',undefined,'lab-self-card');card.append(node('h3',item.label+(item.available===false?' · 不生成':'')),note(item.reason||''));(item.changes||[]).forEach(change=>card.append(note(change)));changes.append(card);});for(const text of [...(preview.warnings||[]),...(preview.blockers||[])])changes.append(note(typeof text==='string'?text:text.message));v.controls();}),'labSelectivePreview');
                const save=button('保存对照草稿',()=>submit(false),'labSelectiveSave',true),enqueue=button('保存并加入队列',()=>submit(true),'labSelectiveEnqueue',true),retry=button('重试原提交',()=>submit(false,true),'labSelectiveRetry'),actions=node('div',undefined,'lab-actions');retry.hidden=true;actions.append(previewButton,save,enqueue,retry);
                form.append(note('基于“'+batch.name+'”的冻结条件与赔率，所有方案从零重算。请选择要比较的条件，原风控基准固定保留。'),field('比较组名称',name),dates,node('h3','1. 选择条件'),conditionList,node('h3','2. 选择原实验赔率'),oddsList,fundingCompare,node('p','比较倍数和层数：选择一个条件、一套赔率，点击上方按钮并应用倍投对比模板。','lab-muted'),node('h3','3. 选择风控方案'),candidates,field('实赔命中率熔断阈值（逗号分隔，%）',thresholds),field('最少有效单数（逗号分隔）',samples),note('阈值与样本数组展开组合；同时修改全部启用的日风控层。与原基准相同的方案会去重，最多12个互异方案。'),custom,customEditor,summary,preparation,changes,actions);body.append(form);
                v.controls=()=>{save.disabled=busy||!preview?.available||Boolean(unconfirmed);enqueue.disabled=save.disabled;previewButton.disabled=busy||Boolean(unconfirmed);retry.hidden=!unconfirmed;retry.disabled=busy;if(unconfirmed&&!frozenFields){frozenFields=[...form.querySelectorAll('input,select,textarea')].map(n=>[n,n.disabled]);frozenFields.forEach(([n])=>n.disabled=true);}else if(!unconfirmed&&frozenFields){frozenFields.forEach(([n,disabled])=>n.disabled=disabled);frozenFields=null;}};
                function invalidate(){preview=null;payload=null;mark();summary.textContent='配置已修改，请重新预览。';dateError.textContent='';start.removeAttribute('aria-invalid');end.removeAttribute('aria-invalid');v.controls();}form.addEventListener('input',invalidate);form.addEventListener('change',invalidate);form.addEventListener('submit',e=>{e.preventDefault();previewButton.click();});
                function value(){const span=(Date.parse(end.value)-Date.parse(start.value))/86400000;let invalid='';if(!start.value||!end.value||!Number.isFinite(span))invalid='请填写比较开始日期和结束日期。';else if(start.value>end.value)invalid='比较开始日期不能晚于结束日期。';else if(end.value>end.max)invalid='完整日比较的结束日期不能晚于北京时间昨天。';else if(span>=3660)invalid='单次比较最多3660天，请调整区间。';if(invalid){dateError.textContent=invalid;start.setAttribute('aria-invalid','true');end.setAttribute('aria-invalid','true');throw Error(invalid);}const condition_keys=[...conditionList.querySelectorAll('input:checked')].map(n=>n.dataset.compareCondition),settlement_rule_ids=[...oddsList.querySelectorAll('input:checked')].map(n=>n.dataset.compareOdds);if(!condition_keys.length||!settlement_rule_ids.length)throw Error('请至少选择一个条件和一套赔率。');const chosen=[...candidates.querySelectorAll('[data-candidate-key]:checked')].map(n=>({kind:'preset',key:n.dataset.candidateKey}));
                    candidates.querySelectorAll('[data-candidate-template]:checked').forEach(n=>{const t=templates.find(t=>t.id===Number(n.dataset.candidateTemplate));chosen.push({kind:'risk_template',template_id:t.id,expected_revision:t.revision});});
                    const numbers=text=>text.trim()?text.trim().split(/[,，\s]+/).map(Number):[];const rates=numbers(thresholds.value),counts=numbers(samples.value);if(rates.length||counts.length){if(!rates.length||!counts.length)throw Error('阈值和最少有效单数需同时填写。');if(rates.length*counts.length>48)throw Error('阈值组合过多，请减少后预览。');rates.forEach(threshold=>counts.forEach(min_settled_count=>chosen.push({kind:'gate',threshold,min_settled_count})));}
                    if(custom.querySelector('input').checked){const policy=ui.riskValue('labCompareRisk'),issue=ui.riskError(policy,batch.staking_policy?.mode==='win_streak_roll');if(issue)throw Error(issue);chosen.push({kind:'policy',label:'本次自定义风控',policy});}if(!chosen.length)throw Error('请至少选择一个不同于基准的风控方案。');return {source_batch_id:batch.id,start_date:start.value,end_date:end.value,condition_keys,settlement_rule_ids,candidates:chosen};}
                function submit(enqueueValue,retrying=false){run(async()=>{if(!retrying&&(!preview?.available||!payload))throw Error('请先预览有效对照。');if(!name.value.trim())throw Error('请填写比较组名称。');const submitted=retrying?unconfirmed:{...payload,name:name.value.trim(),preview_revision:preview.preview_revision,enqueue:enqueueValue};if(!submitted)throw Error('没有需要重试的提交。');try{await write('/studies',submitted);}catch(error){if(error.unknown){unconfirmed=submitted;error.message='提交结果尚未确认，请核对比较组或重试原提交。';}else if(retrying){unconfirmed=null;}throw error;}unconfirmed=null;v.dirty=false;preview=null;message(submitted.enqueue?'已创建风控比较组并加入队列。后台先准备并核对输入，完整后自动计算全部方案。':'已创建风控比较组草稿。启动比较队列后准备输入并计算。');await ui.refresh(false);});}v.controls();
            });
        }

        function buildQueue(v){
            body.replaceChildren();v.dirty=false;v.controls=null;
            const stateSelect=select('labQueueState',[['active','进行中与草稿'],['completed','已完成'],['all','全部']],'active'),source=input('labQueueSearch','search'),metric=select('labQueueMetric',[['','全部玩法'],...Object.entries(metricNames)]),summary=node('p',undefined,'lab-note'),list=node('div');list.id='labQueueList';source.placeholder='搜索批次或来源';
            const actions=node('div',undefined,'lab-actions');actions.append(field('队列范围',stateSelect),button('刷新队列',()=>run(load),'labQueueRefresh'));body.append(actions,field('搜索批次 / 来源',source),field('玩法',metric),summary,list);let result=null;
            async function load(){result=await ui.request(base+'/queue?state='+stateSelect.value);summary.textContent=capacityText(result.capacity);render();}
            function matches(row){return (!metric.value||(row.metrics||[row.metric]).includes(metric.value))&&(!source.value||(row.name+' '+(row.predictor_name||'')).toLowerCase().includes(source.value.toLowerCase()));}
            function render(){list.replaceChildren();const items=(result?.items||[]).filter(matches),draftRows=(result?.drafts||[]).filter(matches);if(!items.length&&!draftRows.length)list.append(note('当前筛选下没有队列任务。保存历史实验草稿后可在这里加入队列。'));
                items.forEach(item=>{const row=node('article',undefined,'lab-self-card');row.dataset.queueOwner=String(item.owner_id);row.dataset.queueKind=item.owner_kind;row.append(node('h3',item.name),note((statusNames[item.state]||item.state)+' · '+item.experiment_count+' 版本 · 已处理 '+item.processed_issues+(item.total_issues?' / '+item.total_issues:'')+' 期'+(item.queue_order?' · 顺序 '+item.queue_order:'')));if(item.owner_kind==='study')row.append(node('p',ui.historyPreparationText(item.history,item.state),'lab-note'));if(item.waiting_reason)row.append(node('p',item.waiting_reason,'lab-note'));if(item.error)row.append(node('p',item.error,'lab-feedback is-error'));const actions=node('div',undefined,'lab-actions');(item.actions||[]).forEach(action=>{const labels={pause:'暂停',resume:'继续排队',remove:'移出队列',retry:'修复后重试',view:'查看结果'};if(action==='view')return;const b=button(labels[action]||action,()=>run(async()=>{await write('/queue/'+item.id+'/state',{expected_revision:item.expected_revision,action});await load();await ui.refresh(false);message('队列已更新；实验成绩与进度保留。');}));b.dataset.queueAction=action;actions.append(b);});actions.append(button('查看结果',async()=>{dismiss(true);if(item.owner_kind==='study')await ui.openStudy(item.owner_id);else await ui.selectBatch(item.owner_id);}));row.append(actions);list.append(row);});
                if(draftRows.length)list.append(node('h3','尚未入队的历史草稿'));draftRows.forEach(draft=>{const row=node('article',undefined,'lab-self-card');row.dataset.draftId=String(draft.owner_id);row.append(node('h3',draft.name),note('草稿 · '+draft.experiment_count+' 版本'),button('加入队列',()=>run(async()=>{await write('/queue/enqueue',{owner_kind:draft.owner_kind,owner_id:draft.owner_id,expected_revision:draft.expected_revision});await load();await ui.refresh(false);message('已加入运行队列。');})));list.append(row);});}
            stateSelect.addEventListener('change',()=>run(load));source.addEventListener('input',render);metric.addEventListener('change',render);run(load);
        }
    }
    if(window.RuleLabUI)initialize();else document.addEventListener('rulelab:ready',initialize,{once:true});
}());
