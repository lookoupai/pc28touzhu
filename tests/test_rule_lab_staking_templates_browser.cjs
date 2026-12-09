/* Reusable multiplier/layer templates and risk-to-funding navigation on temporary DBs. */
const assert=require('node:assert/strict'),{spawn}=require('node:child_process'),path=require('node:path');
const {chromium}=require('/tmp/pc28-cycle-ui-tools/node_modules/playwright-core');
(async()=>{
 const root=path.resolve(__dirname,'..'),fixture=spawn('python3',['-u','-m','tests.rule_lab_staking_ui_server'],{cwd:root,stdio:['pipe','pipe','pipe']});let browser,stderr='';fixture.stderr.on('data',v=>stderr+=v);
 try{
  const info=await new Promise((resolve,reject)=>{let s='';const timer=setTimeout(()=>reject(Error(stderr||'fixture timeout')),20000);fixture.once('exit',c=>reject(Error('fixture '+c+' '+stderr)));fixture.stdout.on('data',v=>{s+=v;if(s.includes('\n')){clearTimeout(timer);resolve(JSON.parse(s.split('\n')[0]))}})});
  browser=await chromium.launch({headless:true,executablePath:'/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',args:['--no-sandbox']});const context=await browser.newContext({viewport:{width:1440,height:1000}});await context.addCookies([{name:info.cookie_name,value:info.cookie,url:info.url}]);await context.route('**/*',r=>new URL(r.request().url()).origin===info.url?r.continue():r.abort());
  const api=async(url,body)=>{const r=await context.request[body===undefined?'get':'post'](info.url+'/api/platform/rule-lab'+url,body===undefined?{}:{data:body});assert.ok(r.ok(),await r.text());return r.json()};
  const risk={version:1,mode:'round',round:{enabled:true,profit_target:10,loss_limit:10,max_bets:0},day:{enabled:true,profit_target:20,loss_limit:20,max_bets:0,max_rounds:0,hit_rate_gate:{enabled:true,threshold:25,min_settled_count:20}},cooldown_issues:10,execution_contract_version:2,stat_date_basis:'draw',admission_date_basis:'decision'};
  const source=(await api('/batches',{name:'杀组均注模板对照',mode:'backtest',predictor_id:1,metric:'kill_group',stake_amount:1,start_date:'2026-11-26',end_date:'2026-11-26',risk_policy:risk,staking_policy:{version:2,mode:'fixed',initial_capital:1000,max_stake:500,selection:{mode:'follow'},entry:{enabled:false}}})).batch;
  const before=await api('/batches/'+source.id),chosen=before.experiments.find(e=>e.condition.type==='draw_streak'&&e.condition.bet_value==='小单'&&e.condition.threshold===5&&e.settlement_rule_id==='pc28_high_regular');
  const page=await context.newPage(),errors=[];page.on('pageerror',e=>errors.push(String(e)));page.setDefaultTimeout(15000);
  const ready=()=>page.waitForFunction(()=>!document.getElementById('labRefreshButton').disabled),click=async id=>{await page.locator('#'+id).click();await ready()};
  await page.goto(info.url+'/rule-lab');await ready();await page.locator('#labBatchSelect').selectOption(String(source.id));await ready();
  await click('labTemplatesButton');await click('labStakingTemplatesTab');await click('labTemplateNew');
  await page.locator('#labTemplateName').fill('倍投倍数层数对比');await page.locator('[data-staking-metric="kill_group"]').check();
  assert.equal(await page.locator('#labTemplateMultipliers').inputValue(),'2,3,4');assert.equal(await page.locator('#labTemplateSteps').inputValue(),'2,3,4,5,6');
  await click('labTemplatePreviewButton');assert.match(await page.locator('#labTemplatePreview').innerText(),/15 个倍投候选/);
  await click('labTemplateSave');const template=(await api('/templates?kind=staking')).templates.find(t=>t.name==='倍投倍数层数对比');assert.ok(template);assert.deepEqual(template.definition.multipliers,[2,3,4]);assert.deepEqual(template.definition.max_steps,[2,3,4,5,6]);await click('labSelfClose');
  if(!await page.locator('#labBatchTools').evaluate(n=>n.open))await page.locator('#labBatchTools summary').click();await click('labCompareButton');
  await page.locator('[data-compare-condition="'+chosen.condition_key+'"]').check();await page.locator('[data-compare-odds="pc28_netdisk_regular"]').uncheck();await click('labCompareFunding');
  assert.match(await page.locator('#labStakingBody').innerText(),/小单连续不出 ≥ 5 期/);
  assert.equal(await page.locator('#labStakingCapital').inputValue(),'1000');
  await page.locator('#labStakingTemplate').selectOption(String(template.id));await click('labStakingApplyTemplate');
  assert.equal(await page.locator('#labStakingBody [data-funding-mode]').count(),15);
  await click('labStakingPreview');assert.match(await page.locator('#labStakingPreviewResult').innerText(),/将创建 16 个独立版本/);
  for(const width of [1440,390]){await page.setViewportSize({width,height:1000});assert.equal(await page.locator('#labStakingPanel').evaluate(n=>n.scrollWidth<=n.clientWidth),true)}
  await click('labStakingQueue');const studies=(await api('/studies')).studies;const study=studies.find(s=>s.kind==='staking');assert.ok(study);assert.equal(study.children.length,16);
  const full=(await api('/studies/'+study.id)).study;assert.equal(full.origin.experiment_id,chosen.id);assert.equal(full.origin.staking_template.id,template.id);
  for(const child of full.children){const saved=await api('/batches/'+child.batch_id);assert.equal(saved.experiments.length,1);assert.equal(saved.experiments[0].condition_key,chosen.condition_key);assert.equal(saved.experiments[0].settlement_rule_id,'pc28_high_regular');assert.deepEqual(saved.batch.risk_policy,source.risk_policy);assert.equal(saved.batch.stake_amount,1);assert.equal(saved.batch.staking_policy.initial_capital,1000)}
  assert.deepEqual(await api('/batches/'+source.id),before);assert.deepEqual(errors,[]);
  console.log('Staking template browser passed: authoring, fifteen integer candidates, one selected condition/odds, sixteen frozen versions, source unchanged, desktop/mobile.');
 }finally{if(browser)await browser.close();fixture.stdin.end();fixture.kill('SIGTERM')}
})().catch(e=>{console.error(e);process.exitCode=1});
