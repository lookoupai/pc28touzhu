/* Chromium + temporary WSGI/SQLite. Only the default-range response is varied to test completed-source UI. */
const assert=require('node:assert/strict'),path=require('node:path'),fs=require('node:fs'),{spawn}=require('node:child_process');
const {chromium}=require('/tmp/pc28-cycle-ui-tools/node_modules/playwright-core');
const root=path.resolve(__dirname,'..'),base='/api/platform/rule-lab';
(async()=>{
 const fixture=spawn(process.env.PYTHON||'python3',['-B','-u','-m','tests.rule_lab_self_service_ui_server'],{cwd:root,stdio:['pipe','pipe','pipe']});let browser,stderr='';fixture.stderr.on('data',x=>stderr+=x);
 try{
  const info=await new Promise((resolve,reject)=>{let out='';const timer=setTimeout(()=>reject(Error('fixture timeout '+stderr)),20000);fixture.once('exit',code=>reject(Error('fixture exit '+code+' '+stderr)));fixture.stdout.on('data',x=>{out+=x;if(out.includes('\n')){clearTimeout(timer);resolve(JSON.parse(out.split('\n')[0]))}})});
  browser=await chromium.launch({headless:true,executablePath:'/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',args:['--no-sandbox']});
  const context=await browser.newContext({viewport:{width:1440,height:1000},reducedMotion:'reduce'});await context.addCookies([{name:info.cookie_name,value:info.cookie,url:info.url}]);
  await context.route('**/*',r=>new URL(r.request().url()).origin===info.url?r.continue():r.abort());
  const page=await context.newPage(),errors=[],writes=[];page.on('pageerror',e=>errors.push(String(e)));page.on('request',r=>{if(r.method()==='POST')writes.push({path:new URL(r.url()).pathname,body:r.postDataJSON()})});
  const idle=()=>page.waitForFunction(()=>!document.getElementById('labRefreshButton').disabled&&document.getElementById('labSelfServicePanel').getAttribute('aria-busy')!=='true');
  const click=async id=>{await page.locator('#'+id).click();await idle()};
  const api=async(route,payload)=>{const r=await context.request[payload===undefined?'get':'post'](info.url+route,payload===undefined?{}:{data:payload});assert(r.ok(),await r.text());return r.json()};
  const evidence=process.env.PC28_HISTORY_UI_EVIDENCE||'/tmp/pc28-history-ui-evidence';fs.mkdirSync(evidence,{recursive:true});
  await page.route(info.url+base+'/batches/'+info.batch_id+'/comparison-preview',async route=>{
   const response=await route.fetch(),data=await response.json();data.range={start_date:'2026-10-01',end_date:'2026-11-30',basis:'completed',completed_through_date:'2026-11-30',partial:false,message:'已完成续算至2026-11-30'};
   await route.fulfill({response,json:data});
  });
  await page.goto(info.url+'/rule-lab');await idle();await page.locator('#labBatchTools summary').click();await click('labCompareButton');
  await page.locator('[data-compare-condition]').first().waitFor();
  assert.equal(await page.locator('#labCompareStart').count(),1,'比较应提供明确起止日期');
  assert.equal(await page.locator('#labCompareStart').inputValue(),'2026-10-01');assert.equal(await page.locator('#labCompareEnd').inputValue(),'2026-11-30','默认结束日应采用后端已完成区间');
  assert.match(await page.locator('#labCompareRangeBasis').innerText(),/已完成/);
  await page.locator('#labCompareStart').fill('2026-12-01');const beforeInvalid=writes.length;await click('labSelectivePreview');assert.match(await page.locator('#labCompareDateError').innerText(),/开始日期不能晚于/);assert.equal(writes.length,beforeInvalid);await page.locator('#labCompareStart').fill('2026-10-01');
  await page.locator('[data-compare-condition]').first().check();await page.locator('[data-compare-odds]').last().uncheck();await page.locator('[data-candidate-key="round_sl_half"]').check();
  await click('labSelectivePreview');await page.waitForFunction(()=>!document.getElementById('labSelectiveSave').disabled);
  assert.match(await page.locator('#labSelectiveSummary').innerText(),/2026-11-30/);assert.match(await page.locator('#labComparePreparation').innerText(),/准备.*核对/);
  await page.locator('#labCompareStart').fill('2026-08-01');assert(await page.locator('#labSelectiveSave').isDisabled(),'修改日期使预览失效');
  await click('labSelectivePreview');await page.waitForFunction(()=>!document.getElementById('labSelectiveSave').disabled);
  const previewWrite=writes.filter(x=>x.path===base+'/studies/preview').at(-1);assert.equal(previewWrite.body.start_date,'2026-08-01');assert.equal(previewWrite.body.end_date,'2026-11-30');
  await page.locator('#labSelectiveName').fill('历史日期对比 UI');await click('labSelectivePreview');await page.waitForFunction(()=>!document.getElementById('labSelectiveSave').disabled);
  await page.route(info.url+base+'/studies',async route=>{if(route.request().method()==='POST'){await route.fetch();await route.abort('failed');}else await route.continue()},{times:1});await click('labSelectiveSave');
  assert.equal(await page.locator('#labCompareStart').isDisabled(),true,'创建响应未知时必须保留并锁定原提交日期');
  const uncertainStudy=writes.filter(x=>x.path===base+'/studies').at(-1);await click('labSelectiveRetry');assert.deepEqual(writes.filter(x=>x.path===base+'/studies').at(-1),uncertainStudy);
  await page.waitForFunction(()=>document.getElementById('labSelfFeedback').textContent.includes('草稿'));
  const studies=(await api(base+'/studies')).studies,study=studies.find(x=>x.name==='历史日期对比 UI');assert(study);assert.equal(study.history.state,'pending');assert.equal(study.history.start_date,'2026-08-01');assert.equal((await api('/__fixture/state')).lab_series,0);
  await click('labSelfClose');await click('labTabStudies');await page.locator('#labStudySelect').selectOption(String(study.id));await idle();
  await page.waitForFunction(()=>document.getElementById('labStudyHistory').textContent.length>0,{},{timeout:3000}).catch(async error=>{console.error('Study diagnostics',await page.locator('#statusMessage').textContent(),errors,await api(base+'/studies/'+study.id));throw error;});if(!await page.locator('#labStudyTools').evaluate(n=>n.open))await page.locator('#labStudyTools summary').click();assert.match(await page.locator('#labStudyHistory').innerText(),/等待准备输入/);assert.match(await page.locator('#labStudyHistory').innerText(),/2026-08-01/);
  // Exercise displayed server stages without making the fixture worker mutate live data.
  let displayedHistory=null,displayedState='queued';const studyRoute=new RegExp('/api/platform/rule-lab/studies/'+study.id+'(?:\\?|$)');
  await page.route(studyRoute,async route=>{const response=await route.fetch(),data=await response.json();data.study.history=displayedHistory;data.study.status=displayedState;await route.fulfill({response,json:data});});
  for(const [stage,owner,label] of [['collecting','queued','已准备 200 / 400 期'],['verifying','queued','已核对 150 / 400 期'],['ready','queued','比较输入已核对'],['error','error','测试缺档：第1102期'],['resource_paused','resource_paused','空间不足'],['collecting','paused','已暂停 · 输入准备进度保留']]){
   displayedState=owner;displayedHistory={...study.history,state:stage,prepared_periods:200,verified_periods:150,total_periods:400,error:stage==='error'?'测试缺档：第1102期':''};await click('labRefreshButton');assert.match(await page.locator('#labStudyHistory').innerText(),new RegExp(label));
   if(owner==='paused')assert(!(await page.locator('#labStudyHistory').innerText()).includes('正在保存'));
   if(owner==='queued'&&stage!=='ready'){assert(!(await page.locator('#labStudyMeta').innerText()).includes('等待运行额度'));assert.match(await page.locator('#labStudyMeta').innerText(),/完整输入准备时冻结/);}
  }
  displayedHistory=null;await click('labRefreshButton');assert.match(await page.locator('#labStudyHistory').innerText(),/该组未经过完整输入准备校验/);await page.unroute(studyRoute);
  await click('labSystemToggle');await page.locator('#labStoragePanel summary').click();await page.waitForFunction(()=>document.getElementById('labStoragePolicySave')&&!document.getElementById('labStoragePolicySave').disabled);
  assert.equal(await page.locator('#labRetainHistory').isChecked(),false);assert.equal(await page.locator('#labStorageBudgetMiB').inputValue(),'1024');
  assert.match(await page.locator('#labStorageSummary').innerText(),/本机可用空间/);
  await page.locator('#labStorageBudgetMiB').fill('0');await click('labStoragePolicySave');assert.match(await page.locator('#labStoragePolicyFeedback').innerText(),/64/);assert.equal(await page.locator('#labStorageBudgetMiB').getAttribute('aria-invalid'),'true');
  await page.locator('#labStorageBudgetMiB').fill('1024');await page.locator('#labRetainHistory').check();await click('labStoragePolicySave');
  await page.waitForFunction(()=>document.getElementById('labStoragePolicyFeedback').textContent.includes('已保存'));assert.equal((await api(base+'/storage')).policy.retain_history,true);
  await page.route(info.url+base+'/storage',async route=>{const response=await route.fetch(),data=await response.json();data.history={scope:'只展示当前可见来源',source_count:11,sources:Array.from({length:11},(_,i)=>({predictor_id:i+1,name:i===0?'<img src=x onerror=window.bad=1>':'测试来源 '+i,first_date:'2026-10-01',last_date:'2026-11-30',stored_periods:400,coverage_state:i===0?'partial':'unverified',error:i===0?'历史输入有缺口，请核对来源。':''}))};await route.fulfill({response,json:data});},{times:1});
  await click('labStorageRefresh');await page.waitForFunction(()=>!document.getElementById('labHistoryCoverageToggle').hidden);assert.equal(await page.locator('#labHistoryCoverageSources article').count(),10);assert.equal(await page.locator('#labHistoryCoverageSources img').count(),0);assert.match(await page.locator('#labHistoryCoverageSources').innerText(),/日期仅表示现存记录范围/);await click('labHistoryCoverageToggle');assert.equal(await page.locator('#labHistoryCoverageSources article').count(),11);
  await page.locator('#labRetainHistory').uncheck();assert(await page.locator('#labStorageReleaseConfirm').isVisible());assert(await page.locator('#labStoragePolicySave').isDisabled());
  const beforeCancel=writes.length;await click('labStorageReleaseCancel');assert(await page.locator('#labRetainHistory').isChecked());assert.equal(writes.length,beforeCancel);
  await page.locator('#labRetainHistory').uncheck();await page.locator('#labStorageReleaseAcknowledged').check();await click('labStoragePolicySave');assert.equal((await api(base+'/storage')).policy.retain_history,false);
  const disableWrite=writes.filter(x=>x.path===base+'/storage/policy').at(-1);assert.equal(disableWrite.body.confirm_release,true);
  // A committed response is lost: the exact request must be used by explicit retry.
  await page.locator('#labRetainHistory').check();await page.route(info.url+base+'/storage/policy',async route=>{await route.fetch();await route.abort('failed')},{times:1});
  await click('labStoragePolicySave');assert.match(await page.locator('#labStoragePolicyFeedback').innerText(),/未确认|原请求/);const lost=writes.filter(x=>x.path===base+'/storage/policy').at(-1);
  await click('labStoragePolicyRetry');const retried=writes.filter(x=>x.path===base+'/storage/policy').at(-1);assert.deepEqual(lost,retried);assert.equal((await api(base+'/storage')).policy.retain_history,true);
  // A stale response preserves the local draft until refresh, with no optimistic state.
  await page.locator('#labStorageBudgetMiB').fill('2048');await page.route(info.url+base+'/storage/policy',route=>route.fulfill({status:409,contentType:'application/json',body:JSON.stringify({code:'stale_revision',error:'设置已被更新，请刷新后重新核对'})}),{times:1});
  await click('labStoragePolicySave');assert.equal(await page.locator('#labStorageBudgetMiB').inputValue(),'2048');assert.match(await page.locator('#labStoragePolicyFeedback').innerText(),/刷新/);assert.equal((await api(base+'/storage')).policy.budget_mib,1024);
  await page.evaluate(()=>window.RuleLabUI.refresh(false));assert.equal(await page.locator('#labStorageBudgetMiB').inputValue(),'2048','概览刷新不得覆盖正在编辑的预算');
  await click('labStorageRefresh');await page.waitForFunction(()=>document.getElementById('labStorageBudgetMiB').value==='1024');
  await page.locator('#labStorageBudgetMiB').fill('1048576');await page.route(info.url+base+'/storage/policy',route=>route.fulfill({status:503,contentType:'application/json',body:JSON.stringify({code:'storage_limit',error:'实际可用磁盘不足以设置该预算'})}),{times:1});
  await click('labStoragePolicySave');assert.equal(await page.locator('#labStorageBudgetMiB').isEnabled(),true,'明确空间校验失败应允许修改预算');assert.match(await page.locator('#labStoragePolicyFeedback').innerText(),/实际可用磁盘不足/);await page.locator('#labStorageBudgetMiB').fill('1024');
  await page.setViewportSize({width:390,height:844});assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);assert.equal(await page.locator('#labSystemPanel').evaluate(n=>n.scrollWidth<=n.clientWidth),true);
  await page.locator('#labStoragePolicyForm').screenshot({path:path.join(evidence,'storage-policy-mobile.png')});
  await page.locator('#labRetainHistory').focus();await page.keyboard.press('Space');assert.equal(await page.locator('#labRetainHistory').isChecked(),false);assert(await page.locator('#labStorageReleaseConfirm').isVisible());
  assert.equal((await api('/__fixture/state')).lab_series,0);assert(!writes.some(x=>/continuation|append/.test(x.path)),'保留及历史创建不能新建每日续算');assert.deepEqual(errors,[]);
  console.log('History UI passed: completed-range default, >90-day draft, preview invalidation, pending status, real retention policy save, cancel/confirm, identical request retry, stale conflict, mobile keyboard. '+evidence);
 }finally{if(browser)await browser.close();fixture.stdin.end();fixture.kill('SIGTERM')}
})().catch(e=>{console.error(e);process.exitCode=1});
