/* Favorite markers and live/saved scores through real temporary WSGI/SQLite. */
const assert=require('node:assert/strict'),path=require('node:path'),fs=require('node:fs'),{spawn}=require('node:child_process');
const {chromium}=require('/tmp/pc28-cycle-ui-tools/node_modules/playwright-core');
const root=path.resolve(__dirname,'..'),base='/api/platform/rule-lab';
(async()=>{
 const server=spawn('python3',['-u','-m','tests.rule_lab_research_ui_server'],{cwd:root,stdio:['pipe','pipe','pipe']});let browser,stderr='';server.stderr.on('data',s=>stderr+=s);
 try{
  const info=await new Promise((resolve,reject)=>{let text='';const timer=setTimeout(()=>reject(Error(stderr||'fixture timeout')),20000);server.once('exit',c=>reject(Error('fixture exit '+c)));server.stdout.on('data',s=>{text+=s;if(text.includes('\n')){clearTimeout(timer);resolve(JSON.parse(text.split('\n')[0]));}});});
  browser=await chromium.launch({headless:true,executablePath:'/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',args:['--no-sandbox']});
  const context=await browser.newContext({viewport:{width:1440,height:1000}});await context.addCookies([{name:info.cookie_name,value:info.cookie,url:info.url}]);await context.route('**/*',r=>new URL(r.request().url()).origin===info.url?r.continue():r.abort());
  const page=await context.newPage(),errors=[];let favoriteWrites=0;page.on('pageerror',e=>errors.push(String(e)));page.on('request',r=>{if(r.method()==='POST'&&new URL(r.url()).pathname===base+'/favorites')favoriteWrites++;});
  const api=async(route,body)=>{const response=await context.request[body===undefined?'get':'post'](info.url+route,body===undefined?{}:{data:body});assert.ok(response.ok(),await response.text());return response.json();};
  const initial=await api(base+'/batches/'+info.batch_ids[0]),eid=initial.experiments[0].id,other=initial.experiments[1].id;
  const ready=()=>page.waitForFunction(()=>!document.getElementById('labRefreshButton').disabled&&document.getElementById('labResearchPanel').getAttribute('aria-busy')!=='true');
  async function openExperiment(){await page.goto(info.url+'/rule-lab?batch_id='+info.batch_ids[0]+'&experiment_id='+eid);await page.waitForFunction(()=>!document.getElementById('labFavoriteDetailButton').disabled);}
  await openExperiment();assert.equal(await page.locator('#labFavoriteDetailButton').innerText(),'收藏候选');await page.locator('#labFavoriteDetailButton').click();await page.locator('[data-favorite-id]').waitFor();await ready();
  const saved=(await api(base+'/favorites')).items[0],fid=saved.id,card=page.locator('[data-favorite-id="'+fid+'"].lab-self-card');
  assert.match(await card.locator('[data-favorite-current]').innerText(),/净利 1.00/);await card.getByText('查看收藏时成绩与配置',{exact:true}).click();assert.match(await card.locator('[data-favorite-saved]').innerText(),/净利 1.00/);
  await api('/__fixture/advance-favorite',{});await page.getByRole('button',{name:'刷新最新成绩',exact:true}).click();await ready();assert.match(await card.locator('[data-favorite-current]').innerText(),/净利 11.00/);await card.getByText('查看收藏时成绩与配置',{exact:true}).click();assert.match(await card.locator('[data-favorite-saved]').innerText(),/净利 1.00/);
  const evidence='/tmp/pc28-favorite-status-ui';fs.mkdirSync(evidence,{recursive:true});await page.locator('#labResearchPanel').screenshot({path:path.join(evidence,'favorite-live-saved.png')});
  await page.locator('#labResearchClose').click();const row=page.locator('#labResultsBody tr[data-experiment-id="'+eid+'"]');assert.equal(await row.locator('.lab-favorite-badge').innerText(),'已收藏');assert.equal(await page.locator('#labResultsBody tr[data-experiment-id="'+other+'"] .lab-favorite-badge').count(),0);
  await page.screenshot({path:path.join(evidence,'experiment-markers.png')});
  // More than one page of favorites must not hide the marker or lose the linked card.
  const many=await api(base+'/batches',{name:'many candidates',mode:'backtest',predictor_id:1,metric:'combo',start_date:'2026-11-01',end_date:'2026-11-26'});
  const experiments=(await api(base+'/batches/'+many.batch.id)).experiments;
  for(const [index,exp] of experiments.slice(0,51).entries())await api(base+'/favorites',{request_id:'browser-many-'+index,batch_id:many.batch.id,experiment_id:exp.id,name:'candidate '+index,notes:''});
  await openExperiment();assert.equal(await page.locator('#labFavoriteDetailButton').innerText(),'已收藏 · 查看收藏');assert.equal(await row.locator('.lab-favorite-badge').count(),1);const before=favoriteWrites;
  await page.locator('#labFavoriteDetailButton').click();await page.locator('[data-favorite-focus="true"]').waitFor();await ready();assert.equal(favoriteWrites,before);assert.equal(await page.locator('[data-favorite-focus="true"]').getAttribute('data-favorite-id'),String(fid));
  await page.setViewportSize({width:390,height:844});assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);assert.equal(await page.locator('#labResearchPanel').evaluate(n=>n.scrollWidth<=n.clientWidth),true);await card.screenshot({path:path.join(evidence,'favorite-mobile.png')});
  page.once('dialog',d=>d.accept());await card.getByRole('button',{name:'移除收藏',exact:true}).click();await ready();await page.locator('#labResearchClose').click();assert.equal(await row.locator('.lab-favorite-badge').count(),0);
  await openExperiment();assert.equal(await page.locator('#labFavoriteDetailButton').innerText(),'收藏候选');assert.deepEqual(errors,[]);
  console.log('Favorite status Chromium passed: live/saved scores, exact experiment badge, immediate add/remove, reload, >50 favorites, view without write, mobile and no JS errors. '+evidence);
 }finally{if(browser)await browser.close();server.stdin.end();server.kill('SIGTERM');}
})().catch(e=>{console.error(e);process.exitCode=1;});
