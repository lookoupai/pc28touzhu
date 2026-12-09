/* Source-wide chase authoring and paired comparison UI on disposable ledgers. */
const assert=require('node:assert/strict'),{spawn}=require('node:child_process'),path=require('node:path');
const {chromium}=require('/tmp/pc28-cycle-ui-tools/node_modules/playwright-core');
(async()=>{
 const root=path.resolve(__dirname,'..'),fixture=spawn('python3',['-u','-m','tests.rule_lab_staking_ui_server'],{cwd:root,stdio:['pipe','pipe','pipe']});let browser,stderr='';fixture.stderr.on('data',v=>stderr+=v);
 try{
  const info=await new Promise((resolve,reject)=>{let s='';const timer=setTimeout(()=>reject(Error(stderr||'fixture timeout')),20000);fixture.once('exit',c=>reject(Error('fixture '+c+' '+stderr)));fixture.stdout.on('data',v=>{s+=v;if(s.includes('\n')){clearTimeout(timer);resolve(JSON.parse(s.split('\n')[0]))}})});
  browser=await chromium.launch({headless:true,executablePath:'/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',args:['--no-sandbox']});
  const context=await browser.newContext({viewport:{width:1440,height:1000}});await context.addCookies([{name:info.cookie_name,value:info.cookie,url:info.url}]);await context.route('**/*',r=>new URL(r.request().url()).origin===info.url?r.continue():r.abort());
  const page=await context.newPage(),errors=[];page.on('pageerror',e=>errors.push(String(e)));page.setDefaultTimeout(15000);
  const ready=()=>page.waitForFunction(()=>!document.getElementById('labRefreshButton').disabled),click=async id=>{await page.locator('#'+id).click();await ready()};
  const api=async url=>{const r=await context.request.get(info.url+'/api/platform/rule-lab'+url);assert.ok(r.ok(),await r.text());return r.json()};
  await page.goto(info.url+'/rule-lab');await ready();
  assert.equal(await page.locator('#labChaseStudyButton').count(),1,'source chase authoring entry must exist');
  await click('labChaseStudyButton');await page.locator('#labChaseSource').selectOption('1');
  await page.locator('#labChaseName').fill('四玩法追损段对照');await page.locator('#labChaseStart').fill('2026-11-26');await page.locator('#labChaseEnd').fill('2026-11-26');
  assert.equal(await page.locator('[data-chase-metric]:checked').count(),4);
  assert.equal(await page.locator('#labChaseTotal').inputValue(),'3');assert.equal(await page.locator('#labChaseCapital').inputValue(),'1000');
  await click('labChasePreview');assert.match(await page.locator('#labChaseSummary').innerText(),/24 个方案/);assert.match(await page.locator('#labChaseSummary').innerText(),/配对/);
  await page.locator('#labChaseTotal').fill('6');assert.equal(await page.locator('#labChaseQueue').isDisabled(),true);
  await page.locator('#labChaseTotal').fill('3');await click('labChasePreview');
  for(const width of [1440,390]){await page.setViewportSize({width,height:1000});assert.ok(await page.locator('#labSelfServicePanel').evaluate(n=>n.scrollWidth<=n.clientWidth));}
  await click('labChaseSave');const study=(await api('/studies')).studies.find(s=>s.origin?.kind==='source_chase');assert.ok(study);assert.equal(study.children.length,24);assert.equal(study.status,'paused');
  await click('labSelfClose');await click('labTabStudies');await page.locator('#labStudySelect').selectOption(String(study.id));await ready();
  assert.equal(await page.locator('#labStudyResults').isVisible(),true,await page.locator('#statusMessage').innerText());
  await page.locator('#labStudyTools summary').first().click();
  await page.locator('#labStudyMetric').selectOption('kill_group');await ready();
  assert.equal(await page.locator('#labStudyVariant option').count(),7);
  assert.ok((await page.locator('#labStudyVariant option').allTextContents()).slice(1).every(t=>t.startsWith('杀组')));
  await page.locator('#labStudyVariant').selectOption('kill_group:m2s4');await ready();
  assert.match(await page.locator('#labStudyRows').innerText(),/配对基准：杀组 · 均注 · 4层段/);
  assert.match(await page.locator('#labStakingComparisonBasis').innerText(),/相同层数/);
  const policy=(await api('/batches/'+study.children.find(c=>c.variant_key==='big_small:fixed4').batch_id)).batch.staking_policy;
  const editor=await page.evaluate(policy=>{const host=document.createElement('div');document.body.append(host);const e=window.RuleLabStaking.createEditor(host,{prefix:'chaseFixture',version:2,metrics:()=>['big_small'],base:()=>3,policy});const saved=e.value();host.remove();return saved},policy);
  assert.deepEqual(editor,policy,'editing must preserve the segment exit policy');
  assert.deepEqual(errors,[]);console.log('Chase browser passed: all four metrics, 24 plans, preview invalidation, matching baselines, editor preservation, desktop/mobile.');
 }finally{if(browser)await browser.close();fixture.stdin.end();fixture.kill('SIGTERM')}
})().catch(e=>{console.error(e);process.exitCode=1});
