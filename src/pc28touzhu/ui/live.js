(() => {
    'use strict';
    const $ = id => document.getElementById(id);
    const esc = value => String(value ?? '').replace(/[&<>"']/g, x => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[x]));
    const money = cents => `${(cents / 100).toFixed(2)}U`;
    const pnl = n => `<span class="${n < 0 ? 'neg' : 'pos'}">${n > 0 ? '+' : ''}${money(n)}</span>`;
    const button = (name, action, id = 0) => `<button type="button" data-action="${action}" data-id="${id}">${name}</button>`;
    const metric = (title, value) => `<div><small>${title}</small><strong>${value}</strong></div>`;
    const states = {running:'直播中', paused:'已暂停', closing:'等待结算', ended:'已结束', pending:'待开奖', settled:'已结算',
        rejected:'拒单', unknown:'待核实', void:'作废', ready:'排队中', sending:'发送中', failed:'失败'};
    const kinds = {test:'连接测试', board:'置顶看板', hall:'大厅', daily:'日报', final:'最终战报', bet:'投注', result:'回执与结算',
        private:'私聊', channel:'频道', group:'群组', supergroup:'超级群', forum:'话题群', stream:'逐笔直播', report:'战报'};
    const sourceKey = s => `${s.source}:${s.source_id || s.id}`;
    const typeName = s => s.source === 'manual' ? '手动跟单' : '自动规则';
    const empty = label => `<p class="empty">${label}</p>`;
    let data, tab = 'current', sid = 0, detail, busy = false, revision = 0, initialLink = true, accountId;
    let command = '';

    async function request(body, query = '') {
        const response = await fetch('/api/platform/live' + query, body ? {
            method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)
        } : {cache:'no-store'});
        const value = await response.json();
        if (!response.ok) throw Error(value.error || '请求失败');
        return value;
    }

    function message(error) {
        $($('editor').open ? 'formError' : 'statusMessage').textContent = error;
    }

    function controls(s) {
        let actions = '';
        if (s.status === 'running') actions += button('暂停','pause',s.id);
        if (s.status === 'paused') actions += button('恢复','resume',s.id);
        if (s.status === 'paused' || s.status === 'running') actions += button('结束','stop',s.id);
        return actions;
    }

    function title(s) {
        return `<h3>${esc(s.name)}<span class="state ${s.status}">${states[s.status]}</span></h3>
            <p>第 ${s.id} 场 · ${typeName(s)} · ${new Date(s.started*1000).toLocaleString('zh-CN')}</p>`;
    }

    function sessions() {
        const list = data.sessions.filter(s => (s.status === 'ended') === (tab === 'history'));
        return list.map(s => `<article class="line"><div>${title(s)}
            <p>${s.shared ? '共享' : '独立'}本金 ${money(s.initial)} · ${s.count} 笔 · ${s.pending} 待结算或核实</p></div>
            <div class="metrics">${metric('今日盈亏',pnl(s.today))}${metric('本场盈亏',pnl(s.net))}
            ${metric(s.shared ? '共享账本余额' : '模拟余额',money(s.balance))}</div>
            <div class="actions">${button('查看明细','detail',s.id)}${controls(s)}</div></article>`).join('') ||
            empty(tab === 'history' ? '暂无已结束场次' : '暂无进行中的直播');
    }

    function targets() {
        const add = data.bound ? `${button('绑定我的私聊','private')}${button('生成群组绑定命令','code')}${button('添加频道或群组','chat')}` :
            '<a href="/autobet/bot">绑定收益 Bot</a>';
        return `<div class="line"><div class="actions">${add}</div></div>` +
            (command ? `<code id="command">${esc(command)}</code><p>群组或话题绑定命令 · 10 分钟内有效</p>` : '') +
            data.targets.map(t => `<div class="line"><div><h3>${esc(t.name)}</h3><p>${kinds[t.kind]} · ${t.enabled?'已启用':'已停用'} ${esc(t.error)}</p></div>
            <div class="actions">${t.enabled && t.kind === 'forum' ? button('新建话题','topic',t.id) : ''}
            ${t.enabled ? button('测试发送','test',t.id) + button('停用','disable',t.id) : button('启用','enable',t.id)}</div></div>`).join('');
    }

    function queue() {
        return data.queue.map(q => `<div class="line"><div><h3>${esc(q.name)} · ${kinds[q.kind]}</h3>
            <p>${q.session_id ? `第 ${q.session_id} 场 · ` : ''}${states[q.status]} ${esc(q.error)}</p></div>
            <div class="actions">${['unknown','failed'].includes(q.status) ? button('已送达','confirm',q.id)+button('重试','retry',q.id) : ''}</div></div>`).join('') || empty('暂无待发布消息');
    }

    function entries(items) {
        return items.map(e => `<details data-entry="${e.id}"><summary>#${e.id} · 第 ${esc(e.issue)} 期 · ${money(e.stake)} · ${states[e.status]} ${e.status==='settled'?pnl(e.net):''}</summary>
            <p>${esc(e.sent)} · ${esc(e.details.rule)} ${esc(e.details.draw)} ${e.day ? ' · 账务日 '+esc(e.day) : ''}</p>
            ${(e.details.legs || []).map(l => `<p>${esc(l.value)} ${money(l.amount)} ${l.odds ? ' · 常规赔率 '+esc(l.odds):''} ${esc(({hit:'命中',miss:'未中',refund:'退本'})[l.result])} ${esc(l.refund)} ${l.result?pnl(l.net):''}</p>`).join('')}</details>`).join('');
    }

    function showDetail() {
        const {session:s, stats:v, links, entries:items} = detail;
        return `<div class="line"><div>${title(s)}<p>${links.map(t=>`${kinds[t.role]} · ${esc(t.name)}`).join(' / ') || '仅平台记录'}</p></div>
            <div class="actions">${controls(s)}${button('返回列表','back')}</div></div>
            <div class="metrics">${metric('本场累计',pnl(v.net))}${metric('今日盈亏',pnl(v.today))}${metric('待开奖金额',money(v.reserved))}
            ${metric('已结算 / 总笔数',`${v.settled_count} / ${v.count}`)}</div>
            <h3>${v.shared ? '共享' : '独立'}模拟账本</h3>
            <div class="metrics">${metric('起始本金',money(v.initial))}${metric('当前余额',money(v.balance))}
            ${metric('最高余额',money(v.peak))}${metric('最大回撤', v.drawdown+'%')}</div>
            ${v.curve.length>1?'<canvas id="chart" aria-label="模拟账本余额曲线"></canvas>':''}
            <div class="line"><h3>直播流水</h3></div>${entries(items) || empty('暂无流水')}
            ${items.length && items.length%50===0 ? button('更多记录','more',items.at(-1).id) : ''}`;
    }

    function draw() {
        const canvas = $('chart');
        if (!canvas || !detail) return;
        const values = detail.stats.curve, w = canvas.clientWidth, h = canvas.clientHeight, scale = window.devicePixelRatio || 1;
        canvas.width = w*scale; canvas.height = h*scale;
        const ctx = canvas.getContext('2d');
        ctx.scale(scale,scale);
        const high = values.reduce((a,b)=>Math.max(a,b)), low = values.reduce((a,b)=>Math.min(a,b));
        const y = n => high === low ? h/2 : 12 + (high-n)*(h-24)/(high-low);
        ctx.font = '12px sans-serif'; ctx.fillStyle = '#586a79';
        for (const n of new Set([high,low])) {
            ctx.fillText(money(n),0,y(n)+4,90);
            ctx.fillStyle = '#e0e9ed'; ctx.fillRect(96,y(n),w-96,1); ctx.fillStyle = '#586a79';
        }
        ctx.strokeStyle = '#08786c'; ctx.lineWidth = 2; ctx.beginPath();
        values.forEach((n,i)=>ctx.lineTo(96+(w-100)*i/(values.length-1),y(n)));
        ctx.stroke();
    }

    function render() {
        $('newLive').disabled = !data;
        if (!data) { $('content').innerHTML = ''; $('worker').textContent='未登录'; return; }
        $('worker').textContent = data.online ? (data.publishing?'采集与发布在线':'采集在线 · Bot 未启用') : '直播进程离线 · 等待采集';
        document.querySelectorAll('[data-tab]').forEach(el => el.setAttribute('aria-pressed',String(el.dataset.tab===tab)));
        const opened = [...document.querySelectorAll('details[data-entry][open]')].map(el=>el.dataset.entry);
        $('content').innerHTML = sid && detail ? showDetail() : tab === 'targets' ? targets() : tab === 'queue' ? queue() : sessions();
        opened.forEach(id=>{const el=document.querySelector(`[data-entry="${id}"]`); if(el)el.open=true;});
        draw();
    }

    function bookMode() {
        const existing = Number($('mode').value)>0;
        $('initialField').hidden = $('initial').disabled = existing;
        $('bookField').hidden = $('mode').value !== 'shared';
    }

    function openEditor(key) {
        $('launch').reset(); $('formError').textContent = '';
        const open = data.sessions.filter(s=>s.status!=='ended').map(sourceKey);
        $('source').innerHTML = '<option value="">请选择方案或规则</option>' + data.sources.filter(s=>!open.includes(sourceKey(s)))
            .map(s=>`<option value="${sourceKey(s)}">${typeName(s)} #${s.id} · ${esc(s.name)}</option>`).join('');
        if (key) $('source').value=key;
        $('mode').innerHTML = '<option value="single">独立本金</option><option value="shared">新建共享本金</option>' +
            data.books.map(b=>`<option value="${b.id}">共享 #${b.id} · ${esc(b.name)}</option>`).join('');
        bookMode();
        const enabled = data.targets.filter(t=>t.enabled);
        $('destinations').innerHTML = enabled.length ? ['stream','hall','report'].map(role=>
            `<fieldset><legend>${kinds[role]}</legend><div class="actions">${enabled.map(t=>`<label><input type="checkbox" name="${role}" value="${t.id}">${esc(t.name)}</label>`).join('')}</div></fieldset>`).join('') : '<p>未绑定分享目标 · 仅平台记录</p>';
        $('editor').showModal();
    }

    async function refresh() {
        const stamp = ++revision;
        try {
            const state = await request();
            if (stamp!==revision) return;
            data = state;
            let launch;
            if (initialLink) {
                initialLink = false;
                const query = new URLSearchParams(location.search);
                const source = data.sources.find(s=>query.get(s.source)===String(s.id));
                if (source) {
                    const match = data.sessions.find(s=>s.status!=='ended' && sourceKey(source)===sourceKey(s));
                    if (match) sid=match.id; else launch=sourceKey(source);
                }
            }
            const next = sid ? await request(null,`?id=${sid}`) : null;
            if (stamp!==revision) return;
            detail = next;
            render();
            if (launch) openEditor(launch);
        } catch (e) {
            if (stamp!==revision) return;
            data=null; render(); message(e.message);
        }
    }

    async function submit(body) {
        if (busy) return;
        busy=true; message('');
        const user = accountId;
        try {
            const result = await request(body);
            if (user!==accountId) return;
            if (result.command) command=result.command;
            if (body.action==='create') { $('editor').close(); sid=result.id; tab='current'; }
            if (body.action==='stop') sid=0;
            await refresh();
        } catch (e) { message(e.message); }
        finally { busy=false; }
    }

    $('launch').onsubmit = event => {
        event.preventDefault();
        const [source,id]=$('source').value.split(':');
        const mode=$('mode').value, form=new FormData(event.target);
        const body={action:'create',source,source_id:Number(id),name:$('alias').value,shared:mode==='shared',
            initial:$('initial').value,book_name:$('bookName').value,delay:Number($('delay').value),board:$('board').checked,daily:$('daily').checked};
        if (Number(mode)>0) body.book_id=Number(mode);
        for(const role of ['stream','hall','report']) body[role]=form.getAll(role).map(Number);
        if (!body.stream.length && !body.hall.length && !body.report.length && !confirm('未选择 Telegram 目标，本场仅在平台记录。确认开始？')) return;
        submit(body);
    };
    $('mode').onchange=bookMode;
    $('cancel').onclick=()=>$('editor').close();
    $('newLive').onclick=()=>openEditor();
    $('refresh').onclick=refresh;
    $('tabs').onclick=event=>{
        if(!event.target.dataset.tab || busy) return;
        tab=event.target.dataset.tab; sid=0; message(''); refresh();
    };
    $('content').onclick=async event=>{
        const {action,id}=event.target.dataset;
        if (!action || busy) return;
        const body={action,id:Number(id)};
        if(action==='back'||action==='detail'){ sid=body.id; return refresh(); }
        if(action==='more'){
            const old=detail;
            try {
                const result=await request(null,`?id=${sid}&before=${id}`);
                if(old!==detail) return;
                detail.entries.push(...result.entries); render();
                if(!result.entries.length) $('content').querySelector('[data-action=more]')?.remove();
            } catch(e){message(e.message);}
            return;
        }
        const confirmText={stop:'结束本场直播？已记录的待开奖投注会继续结算。',test:'向该目标发送一条连接测试消息？',
            retry:'请先核对 Telegram 中是否已送达。重试可能重复发布，确认继续？',enable:'启用目标并继续发送积压消息？'};
        if(confirmText[action] && !confirm(confirmText[action]))return;
        if(action==='chat' && !(body.chat=prompt('频道或群组的 @用户名 或数字 ID')))return;
        if(action==='topic' && !(body.name=prompt('新建 Telegram 话题名称')))return;
        if(action==='confirm' && !(body.message_id=Number(prompt('已送达的 Telegram 消息编号'))))return;
        await submit(body);
    };
    function login(user){
        revision++; sid=0; command=''; data=null; detail=null; accountId=user?.id;
        if($('editor').open) $('editor').close();
        render(); message('');
        window.PlatformAuthPanel.sync({user,loading:false});
        if(user) refresh();
    }
    document.addEventListener('platform-auth:changed',e=>login(e.detail.user));
    window.addEventListener('resize',draw);
    setInterval(()=>{
        if(accountId && !busy && !$('editor').open && !document.hidden && (detail?.entries.length || 0)<=50 && !$('content').contains(document.activeElement))refresh();
    },15000);
    fetch('/api/auth/me').then(r=>r.json()).then(result=>login(result.user)).catch(()=>message('账号加载失败'));
})();
