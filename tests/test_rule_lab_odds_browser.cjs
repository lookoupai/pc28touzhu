/* Real isolated API/browser coverage for all-play odds selection and frozen copies. */
const assert=require('node:assert/strict'),{spawn}=require('node:child_process'),path=require('node:path'),fs=require('node:fs');
const {chromium}=require('/tmp/pc28-cycle-ui-tools/node_modules/playwright-core');
const OK=['pc28_netdisk_regular','pc28_high_regular'],FULL=['pc28_fullpay_netdisk_regular','pc28_fullpay_2_8_regular'];
(async()=>{
  const root=path.resolve(__dirname,'..'),fixture=spawn('python3',['-u','-m','tests.rule_lab_staking_ui_server'],{cwd:root,stdio:['pipe','pipe','pipe']});
  let browser,stderr='';fixture.stderr.on('data',v=>stderr+=v);
  try{
    const info=await new Promise((resolve,reject)=>{let s='';const timer=setTimeout(()=>reject(Error(stderr||'fixture timeout')),20000);fixture.once('exit',c=>reject(Error('fixture '+c+' '+stderr)));fixture.stdout.on('data',v=>{s+=v;if(s.includes('\n')){clearTimeout(timer);resolve(JSON.parse(s.split('\n')[0]))}})});
    browser=await chromium.launch({headless:true,executablePath:'/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',args:['--no-sandbox']});
    const context=await browser.newContext({viewport:{width:1440,height:1000}});await context.addCookies([{name:info.cookie_name,value:info.cookie,url:info.url}]);
    await context.route('**/*',r=>new URL(r.request().url()).origin===info.url?r.continue():r.abort());
    const page=await context.newPage(),errors=[];page.on('pageerror',e=>errors.push(String(e)));page.setDefaultTimeout(12000);
    const ready=()=>page.waitForFunction(()=>!document.getElementById('labRefreshButton').disabled),click=async id=>{await page.locator('#'+id).click();await ready()},api=async url=>{const r=await context.request.get(info.url+'/api/platform/rule-lab'+url);assert.ok(r.ok());return r.json()};
    await page.goto(info.url+'/rule-lab');await ready();await click('labNewExperiment');
    await page.locator('#labBulkStart').fill('2026-11-26');await page.locator('#labBulkEnd').fill('2026-11-26');await page.locator('[data-source-id="1"]').check();
    for(const metric of ['big_small','odd_even','combo','kill_group']){
      for(const n of await page.locator('[data-metric-check]').all())await n.uncheck();
      await page.locator('[data-metric-check="'+metric+'"]').check();
      const choices=page.locator('[data-odds-metric="'+metric+'"]');
      assert.equal(await choices.locator('[data-odds-rule]').count(),4,'Every play offers all four odds choices');
      assert.deepEqual(await choices.locator('input:checked').evaluateAll(ns=>ns.map(n=>n.dataset.oddsRule)),OK);
    }
    // Each ordinary play retains its own choice when hidden and restored.
    await page.locator('[data-metric-check="odd_even"]').check();
    if(await page.locator('#labBulkFundingEnabled').isChecked())await page.locator('#labBulkFundingEnabled').uncheck();
    let choices=page.locator('[data-odds-metric="odd_even"]');
    for(const n of await choices.locator('input').all())await n.uncheck();
    await click('labBulkPreviewButton');assert.match(await page.locator('#labSelfFeedback').innerText(),/一至两套/);assert.ok(await page.locator('#labBulkSaveDraft').isDisabled());
    for(const rid of [...OK,FULL[1]])await choices.locator('[data-odds-rule="'+rid+'"]').check();
    await click('labBulkPreviewButton');assert.match(await page.locator('#labSelfFeedback').innerText(),/一至两套/);
    for(const rid of OK)await choices.locator('[data-odds-rule="'+rid+'"]').uncheck();
    await page.locator('[data-metric-check="odd_even"]').uncheck();await page.locator('[data-metric-check="combo"]').check();await page.locator('[data-metric-check="combo"]').uncheck();await page.locator('[data-metric-check="odd_even"]').check();
    assert.deepEqual(await choices.locator('input:checked').evaluateAll(ns=>ns.map(n=>n.dataset.oddsRule)),[FULL[1]]);
    for(const n of await page.locator('[data-condition-key]:visible:not(:disabled)').all())await n.uncheck();
    await click('labBulkPreviewButton');assert.match(await page.locator('#labBulkPreviewSummary').innerText(),/1 批次 \/ 1 个版本/);assert.match(await page.locator('#labBulkPreviewRows').innerText(),/彩28满赔2.8/);
    await choices.locator('[data-odds-rule="'+OK[0]+'"]').check();assert.ok(await page.locator('#labBulkSaveDraft').isDisabled());await choices.locator('[data-odds-rule="'+OK[0]+'"]').uncheck();
    await click('labBulkPreviewButton');await click('labBulkSaveDraft');await click('labSelfClose');
    const batch=(await api('')).batches.find(b=>b.metric==='odd_even'&&b.experiment_count===1);assert.ok(batch);
    let saved=await api('/batches/'+batch.id);assert.deepEqual(saved.experiments.map(e=>e.settlement_rule_id),[FULL[1]]);
    await page.locator('#labBatchSelect').selectOption(String(batch.id));await ready();
    if(!await page.locator('#labBatchTools').evaluate(n=>n.open))await page.locator('#labBatchTools summary').click();await click('labManageBatchButton');await click('labManagementEdit');
    assert.deepEqual(await page.locator('#labDefinitionOdds input:checked').evaluateAll(ns=>ns.map(n=>n.dataset.oddsRule)),[FULL[1]]);
    await page.locator('#labDefinitionName').fill('冻结赔率保留');await click('labDefinitionSave');await click('labManagementClose');
    saved=await api('/batches/'+batch.id);assert.deepEqual(saved.experiments.map(e=>e.settlement_rule_id),[FULL[1]]);
    await click('labManageBatchButton');await click('labManagementFork');await page.locator('#labDefinitionTemplate').selectOption('basic_v2');
    choices=page.locator('#labDefinitionOdds');assert.deepEqual(await choices.locator('input:checked').evaluateAll(ns=>ns.map(n=>n.dataset.oddsRule)),OK);
    for(const n of await choices.locator('input').all())await n.uncheck();await choices.locator('[data-odds-rule="'+FULL[0]+'"]').check();
    await page.locator('#labDefinitionFundingEnabled').check();await page.locator('#labDefinitionFundingCapital').fill('1000');await page.locator('#labDefinitionRiskMode').selectOption('round');await page.locator('#labDefinitionRiskRoundEnabled').uncheck();await page.locator('#labDefinitionRiskDayEnabled').uncheck();await click('labDefinitionFundingPreviewButton');
    assert.match(await page.locator('#labDefinitionFundingPreview').innerText(),/彩28网盘/,await page.locator('#labManagementFeedback').innerText());
    assert.doesNotMatch(await page.locator('#labDefinitionFundingPreview').innerText(),/OK游戏/);
    const evidence='/tmp/pc28-odds-release';fs.mkdirSync(evidence,{recursive:true});
    for(const width of [1440,390]){await page.setViewportSize({width,height:1000});await choices.scrollIntoViewIfNeeded();assert.equal(await choices.locator('label').first().evaluate(n=>{const box=n.querySelector('input').getBoundingClientRect(),text=n.querySelector('span').getBoundingClientRect();return box.width<=20&&box.height<=20&&text.height<=26&&text.left>=box.right}),true,'Odds checkbox and label stay compact and readable');assert.equal(await page.locator('#labManagementPanel').evaluate(n=>n.scrollWidth<=n.clientWidth),true);await page.locator('#labManagementPanel').screenshot({path:evidence+'/odds-'+width+'.png'})}
    await click('labDefinitionSave');const original=await api('/batches/'+batch.id);assert.deepEqual(original.experiments.map(e=>e.settlement_rule_id),[FULL[1]]);
    const copies=(await api('')).batches.filter(b=>b.id!==batch.id&&b.name.includes('冻结赔率保留'));assert.equal(copies.length,1);
    assert.deepEqual([...new Set((await api('/batches/'+copies[0].id)).experiments.map(e=>e.settlement_rule_id))],[FULL[0]]);
    assert.deepEqual(errors,[]);console.log('All-play odds UI passed: OK defaults, independent choices, validation, preview invalidation, persistence, immutable edit/fork and mobile.');
  }finally{if(browser)await browser.close();fixture.stdin.end();fixture.kill('SIGTERM')}
})().catch(e=>{console.error(e);process.exitCode=1});
