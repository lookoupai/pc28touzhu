/* Reproduce the full 39-condition kill-group risk comparison using a disposable ledger. */
const assert=require('node:assert/strict'),{spawn}=require('node:child_process'),path=require('node:path');
const {chromium}=require('/tmp/pc28-cycle-ui-tools/node_modules/playwright-core');
(async()=>{
  const root=path.resolve(__dirname,'..'),fixture=spawn('python3',['-u','-m','tests.rule_lab_staking_ui_server'],{cwd:root,stdio:['pipe','pipe','pipe']});let browser,stderr='';fixture.stderr.on('data',s=>stderr+=s);
  try{
    const info=await new Promise((resolve,reject)=>{let s='';const timer=setTimeout(()=>reject(Error(stderr||'fixture timeout')),20000);fixture.once('exit',code=>reject(Error('fixture '+code+' '+stderr)));fixture.stdout.on('data',v=>{s+=v;if(s.includes('\n')){clearTimeout(timer);resolve(JSON.parse(s.split('\n')[0]))}})});
    browser=await chromium.launch({headless:true,executablePath:'/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',args:['--no-sandbox']});const context=await browser.newContext({viewport:{width:1440,height:1000}});await context.addCookies([{name:info.cookie_name,value:info.cookie,url:info.url}]);await context.route('**/*',r=>new URL(r.request().url()).origin===info.url?r.continue():r.abort());
    const api=async(url,body)=>{const r=await context.request[body===undefined?'get':'post'](info.url+'/api/platform/rule-lab'+url,body===undefined?{}:{data:body});assert.ok(r.ok(),await r.text());return r.json()};
    const policy={version:2,mode:'win_streak_roll',initial_capital:1000,max_stake:500,target_streak:3,roll_mode:'chain',on_target:'close_day',on_bust:'close_day',selection:{mode:'follow'},entry:{enabled:true,windows:[{start:'00:00',end:'00:59'}],allow_pre_window_signal:true,max_starts_per_day:1,max_starts_per_window:1}};
    const source=(await api('/batches',{name:'杀组39条件风控入口',mode:'backtest',predictor_id:1,metric:'kill_group',stake_amount:10,start_date:'2026-11-26',end_date:'2026-11-26',risk_policy:{version:1,mode:'round',round:{enabled:false},day:{enabled:false},cooldown_issues:0},staking_policy:policy})).batch;
    assert.equal(source.experiment_count,78);const before=await api('/batches/'+source.id);
    const page=await context.newPage(),errors=[];page.on('pageerror',e=>errors.push(String(e)));page.setDefaultTimeout(12000);
    const ready=()=>page.waitForFunction(()=>!document.getElementById('labRefreshButton').disabled),click=async id=>{await page.locator('#'+id).click();await ready()};
    for(const [type,label] of [['draw_streak','小单连续不出 ≥ 5 期（杀小单连续覆盖）'],['draw_absence','小单连续开出 ≥ 5 期（杀小单连续未覆盖）']]){
      const experiment=before.experiments.find(e=>e.condition.type===type&&e.condition.bet_value==='小单'&&e.condition.threshold===5);
      await page.goto(info.url+'/rule-lab?batch_id='+source.id+'&experiment_id='+experiment.id);
      await page.locator('#labDetailTitle').filter({hasText:label}).waitFor();
      await click('labCloseDetailButton');
      if(!await page.locator('#labBatchTools').evaluate(n=>n.open))await page.locator('#labBatchTools summary').click();
      await click('labCompareButton');
      const choice=page.locator('[data-compare-condition="'+experiment.condition_key+'"]').locator('..');
      assert.equal(await choice.locator('span').innerText(),label,'Comparison uses the same event meaning as the detail');
      await click('labSelfClose');
    }
    await page.goto(info.url+'/rule-lab');await ready();await page.locator('#labBatchSelect').selectOption(String(source.id));await ready();if(!await page.locator('#labBatchTools').evaluate(n=>n.open))await page.locator('#labBatchTools summary').click();await click('labCompareButton');
    assert.equal(await page.locator('#labSelfFeedback').innerText(),'');assert.equal(await page.locator('[data-compare-condition]').count(),39);assert.equal(await page.locator('[data-compare-odds]').count(),2);
    for(const key of ['round_tp_half','round_sl_half','day_sl_half','gate_off'])assert.ok(await page.locator('[data-candidate-key="'+key+'"]').isDisabled());
    await page.locator('[data-compare-condition]').first().check();await page.locator('[data-candidate-custom]').check();await page.locator('#labCompareRiskMode').locator('xpath=ancestor::details').locator('summary').first().click();await page.locator('#labCompareRiskRoundEnabled').check();await page.locator('#labCompareRiskRoundMax').fill('2');await click('labSelectivePreview');
    assert.match(await page.locator('#labSelectiveSummary').innerText(),/2 个互异方案 · 4 个版本/,await page.locator('#labSelfFeedback').innerText());
    for(const width of [1440,390]){await page.setViewportSize({width,height:1000});assert.equal(await page.locator('#labSelfServicePanel').evaluate(n=>n.scrollWidth<=n.clientWidth),true)}
    await click('labSelectiveEnqueue');assert.match(await page.locator('#labSelfFeedback').innerText(),/已创建风控比较组/);
    const study=(await api('/studies')).studies.find(s=>s.source_batch_id===source.id);assert.ok(study);assert.equal(study.children.length,2);
    await context.request.post(info.url+'/__fixture/tick',{data:{}});const final=await api('/studies/'+study.id);assert.equal(final.study.status,'completed');assert.equal(final.study.comparable,true,final.study.comparison_reason);
    for(const child of final.study.children){const saved=await api('/batches/'+child.batch_id);assert.deepEqual(saved.batch.staking_policy,source.staking_policy);assert.equal(saved.experiments.length,2);for(const e of saved.experiments){const original=before.experiments.find(o=>o.condition_key===e.condition_key&&o.settlement_rule_id===e.settlement_rule_id);assert.deepEqual(e.settlement_odds,original.settlement_odds);assert.ok(e.settled_count>0)}}
    assert.deepEqual(await api('/batches/'+source.id),before);assert.deepEqual(errors,[]);
    await page.goto(info.url+'/rule-lab');await ready();
    await page.locator('#labBatchSelect').selectOption(String(source.id));await ready();
    await click('labTemplatesButton');await click('labTemplateNew');await page.locator('#labTemplateName').fill('条件语义核对');
    await page.locator('#labTemplateMetric').selectOption('kill_group');await click('labConditionAdd');
    const editor=page.locator('[data-condition-row]').first(),type=editor.locator('[data-condition-field="type"]');
    await type.selectOption('draw_absence');
    assert.equal(await type.locator('option:checked').innerText(),'连续开出（杀组连续未覆盖）');
    await editor.locator('[data-condition-field="bet_value"]').selectOption('小单');await editor.locator('[data-condition-field="threshold"]').fill('5');
    await click('labTemplatePreviewButton');assert.match(await page.locator('#labTemplatePreview').innerText(),/小单连续开出 ≥ 5 期（杀小单连续未覆盖）/);
    await page.locator('#labTemplateMetric').selectOption('combo');assert.equal(await type.locator('option:checked').innerText(),'连续不出');
    await page.locator('#labTemplateMetric').selectOption('kill_group');await type.selectOption('draw_streak');
    assert.equal(await type.locator('option:checked').innerText(),'连续不出（杀组连续覆盖）');
    await click('labTemplatePreviewButton');assert.match(await page.locator('#labTemplatePreview').innerText(),/小单连续不出 ≥ 5 期（杀小单连续覆盖）/);
    assert.deepEqual(errors,[]);
    console.log('Kill risk comparison passed: 39 conditions/2 odds, disabled shortcuts, custom preview, queue, real replay, unchanged source/funding/odds and mobile.');
  }finally{if(browser)await browser.close();fixture.stdin.end();fixture.kill('SIGTERM')}
})().catch(e=>{console.error(e);process.exitCode=1});
