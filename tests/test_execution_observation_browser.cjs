const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),{spawn}=require('node:child_process');
const {chromium}=require('/tmp/pc28-cycle-ui-tools/node_modules/playwright-core');
const root=path.resolve(__dirname,'..');
(async()=>{
 const server=spawn('python3',['-u','-m','tests.execution_observation_ui_server'],{cwd:root,stdio:['pipe','pipe','pipe']});let browser,stderr='';server.stderr.on('data',x=>stderr+=x);
 try{
  const info=await new Promise((resolve,reject)=>{let out='';const timer=setTimeout(()=>reject(Error(stderr||'fixture timeout')),20000);server.once('exit',code=>reject(Error('fixture '+code+' '+stderr)));server.stdout.on('data',x=>{out+=x;if(out.includes('\n')){clearTimeout(timer);resolve(JSON.parse(out.split('\n')[0]));}});});
  browser=await chromium.launch({headless:true,executablePath:'/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',args:['--no-sandbox']});
  const context=await browser.newContext({viewport:{width:1440,height:1000},reducedMotion:'reduce'});await context.addCookies([{name:info.cookie_name,value:info.cookie,url:info.url}]);await context.route('**/*',route=>new URL(route.request().url()).origin===info.url?route.continue():route.abort());
  const page=await context.newPage(),errors=[],writes=[];page.on('pageerror',e=>errors.push(String(e)));page.on('request',r=>{if(r.method()==='POST')writes.push({path:new URL(r.url()).pathname,body:r.postDataJSON()});});page.setDefaultTimeout(15000);
  const state=async()=>{const r=await context.request.get(info.url+'/__fixture/state');assert.ok(r.ok());return r.json();};
  await page.goto(info.url+'/rule-lab?batch_id='+info.batch_id+'&experiment_id='+info.experiment_id);
  await page.locator('#labExecutionObservation').waitFor({state:'visible'});await page.waitForFunction(()=>!document.getElementById('labExecutionToggle').disabled);
  assert.equal(await page.locator('#labExecutionToggle').getAttribute('aria-checked'),'false');assert.equal(await page.locator('#labExecutionDays').inputValue(),'3');
  const before=await state();assert.equal(before.jobs,0);assert.equal(before.batch_status,'paused');assert.equal(before.rules.find(r=>r.id===info.rule_id).status,'inactive');
  await page.locator('#labExecutionRule').selectOption(String(info.rule_id));await page.locator('#labExecutionToggle').click();
  await page.waitForFunction(()=>document.getElementById('labExecutionToggle').getAttribute('aria-checked')==='true'&&document.getElementById('labExecutionObservation').getAttribute('aria-busy')==='false');
  const enabled=await state();assert.equal(enabled.sessions.length,1);assert.equal(enabled.jobs,0);assert.equal(enabled.batch_status,'paused');assert.equal(enabled.rules.find(r=>r.id===info.rule_id).status,'inactive');
  const run=await context.request.post(info.url+'/__fixture/run',{data:{}});assert.ok(run.ok(),await run.text());await page.locator('#labExecutionRefresh').click();await page.waitForFunction(()=>document.getElementById('labExecutionSummary').textContent.includes('已结算期业务字段一致'));
  assert.match(await page.locator('#labExecutionSummary').innerText(),/4 \/ 4/);assert.match(await page.locator('#labExecutionSummary').innerText(),/平台受理状态未知/);
  await page.locator('#labExecutionPeriods details').first().locator('summary').click();const facts=await page.locator('#labExecutionPeriods details').first().innerText();assert.match(facts,/来源发布时间/);assert.match(facts,/本侧观察时间/);assert.match(facts,/结算归属日期/);
  const href=await page.locator('#labExecutionExport').getAttribute('href');assert.match(href,/export\.jsonl$/);const download=await context.request.get(info.url+href);assert.ok(download.ok());const exported=await download.text(),lines=exported.trim().split('\n').map(x=>JSON.parse(x));assert.equal(lines[0].kind,'metadata');assert.equal(lines.at(-1).kind,'summary');assert.ok(lines.some(x=>x.kind==='event'&&x.side==='lab'));assert.ok(lines.some(x=>x.kind==='event'&&x.side==='rule'));assert.ok(!exported.includes('SECRET_SENTINEL'));
  const evidence='/tmp/pc28-execution-observation-ui-evidence';fs.mkdirSync(evidence,{recursive:true});await page.locator('#labExecutionTitle').scrollIntoViewIfNeeded();await page.screenshot({path:path.join(evidence,'desktop.png')});
  await page.setViewportSize({width:390,height:844});await page.locator('#labExecutionPeriods details').first().locator('summary').scrollIntoViewIfNeeded();assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
  const grid=page.locator('#labExecutionPeriods details').first().locator('.lab-execution-fields');await grid.locator('strong').first().scrollIntoViewIfNeeded();
  for(const cell of await grid.locator('strong').all()){const bounds=await cell.boundingBox();assert.ok(bounds&&bounds.x>=0&&bounds.x+bounds.width<=390,JSON.stringify(bounds));}
  await page.screenshot({path:path.join(evidence,'mobile-facts.png')});
  const dateLabel=grid.getByText('准入日期',{exact:true});await dateLabel.scrollIntoViewIfNeeded();const row=await dateLabel.evaluate(n=>[n,n.nextElementSibling,n.nextElementSibling.nextElementSibling].map(x=>{const b=x.getBoundingClientRect();return {text:x.textContent,x:b.x,y:b.y,right:b.right,bottom:b.bottom};}));assert.equal(row.length,3);assert.ok(row.every(x=>x.x>=0&&x.right<=390&&x.y>=0&&x.bottom<=844),JSON.stringify(row));assert.match(row[1].text,/2026-/);assert.match(row[2].text,/2026-/);
  await page.screenshot({path:path.join(evidence,'mobile-dates.png')});
  await grid.locator('span').last().scrollIntoViewIfNeeded();assert.ok(await grid.locator('span').last().isVisible());const scroll=await page.locator('#labExperimentDetail').evaluate(n=>({top:n.scrollTop,height:n.scrollHeight,client:n.clientHeight}));assert.ok(scroll.top>0&&scroll.height>scroll.client,JSON.stringify(scroll));await page.screenshot({path:path.join(evidence,'mobile-bottom.png')});
  await page.locator('#labExecutionToggle').click();await page.waitForFunction(()=>document.getElementById('labExecutionFeedback').textContent.includes('已停止采集')&&document.getElementById('labExecutionObservation').getAttribute('aria-busy')==='false');
  assert.equal(await page.locator('#labExecutionToggle').getAttribute('aria-checked'),'false');const stopped=await state();assert.equal(stopped.batch_status,'running');assert.equal(stopped.rules.find(r=>r.id===info.rule_id).status,'active');assert.equal(stopped.jobs,4);assert.equal(stopped.sessions[0].state,'stopped');
  assert.equal(writes.filter(x=>x.path==='/api/platform/rule-lab/execution-observations').length,1);assert.equal(writes.some(x=>/auto-trigger-rules.*status|batches.*state/.test(x.path)),false);assert.deepEqual(errors,[]);
  console.log('Execution observation Chromium passed: default off, real pair enable, four cross-midnight periods, timestamps, JSONL, mobile, stop without changing running business. '+evidence);
 }finally{if(browser)await browser.close();server.stdin.end();server.kill('SIGTERM');}
})().catch(error=>{console.error(error);process.exitCode=1;});
