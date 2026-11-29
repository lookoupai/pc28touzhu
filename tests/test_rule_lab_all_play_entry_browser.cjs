/* Actual WSGI + SQLite authoring and worker results for all three single plays. */
const fs=require('node:fs'),assert=require('node:assert/strict'),{spawn}=require('node:child_process'),path=require('node:path');
const {chromium}=require('/tmp/pc28-cycle-ui-tools/node_modules/playwright-core');
(async()=>{
    const root=path.resolve(__dirname,'..'),fixture=spawn('python3',['-u','-m','tests.rule_lab_staking_ui_server'],{cwd:root,stdio:['pipe','pipe','pipe']});
    let browser,stderr='';fixture.stderr.on('data',v=>stderr+=v);
    try{
        const info=await new Promise((resolve,reject)=>{
            let s='';const timer=setTimeout(()=>reject(Error(stderr||'fixture timeout')),20000);
            fixture.once('exit',c=>reject(Error('fixture '+c+' '+stderr)));
            fixture.stdout.on('data',v=>{s+=v;if(s.includes('\n')){clearTimeout(timer);resolve(JSON.parse(s.split('\n')[0]))}});
        });
        browser=await chromium.launch({headless:true,executablePath:'/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome',args:['--no-sandbox']});
        const context=await browser.newContext({viewport:{width:1440,height:1000},reducedMotion:'reduce'});
        await context.addCookies([{name:info.cookie_name,value:info.cookie,url:info.url}]);
        await context.route('**/*',r=>new URL(r.request().url()).origin===info.url?r.continue():r.abort());
        const page=await context.newPage(),errors=[];page.on('pageerror',e=>errors.push(String(e)));page.setDefaultTimeout(12000);
        const ready=()=>page.waitForFunction(()=>!document.getElementById('labRefreshButton').disabled);
        const click=async id=>{await page.locator('#'+id).click();await ready()};
        const api=async(url,data)=>{
            const r=await context.request[data===undefined?'get':'post'](info.url+'/api/platform/rule-lab'+url,data===undefined?{}:{data});
            assert.ok(r.ok(),await r.text());return r.json();
        };
        await page.goto(info.url+'/rule-lab');await ready();await click('labNewExperiment');
        for(const metric of ['big_small','odd_even','combo'])await page.locator('[data-metric-check="'+metric+'"]').check();
        await page.locator('#labBulkFundingEnabled').check();
        assert.equal(await page.locator('#labBulkFundingEntryEnabled').isVisible(),true);
        assert.equal(await page.locator('#labBulkFundingEntryEnabled').isChecked(),false);
        assert.equal(await page.locator('#labBulkFundingGroupSelection').isVisible(),false);
        await page.locator('#labBulkFundingMode').selectOption('win_streak_roll');
        await page.locator('#labBulkFundingCapital').fill('1000');await page.locator('#labBulkStake').fill('9');
        await page.locator('#labBulkStart').fill('2026-11-26');await page.locator('#labBulkEnd').fill('2026-11-26');
        await page.locator('[data-source-id="1"]').check();
        for(const box of await page.locator('[data-condition-key]:not(:disabled):visible').all())await box.uncheck();
        for(const metric of ['big_small','odd_even','combo']){
            const mode=page.locator('#labBulkRisk'+metric+'Mode');
            await mode.locator('xpath=ancestor::details').locator('summary').first().click();await mode.selectOption('round');
            await page.locator('#labBulkRisk'+metric+'RoundEnabled').uncheck();await page.locator('#labBulkRisk'+metric+'DayEnabled').uncheck();
        }
        await click('labBulkPreviewButton');
        assert.match(await page.locator('#labBulkPreviewSummary').innerText(),/3 批次 \/ 6 个版本/);
        assert.match(await page.locator('#labBulkPreviewRows').innerText(),/全天按条件开轮/);
        await page.locator('#labBulkFundingEntryEnabled').check();
        assert.equal(await page.locator('#labBulkSaveDraft').isDisabled(),true);
        await page.locator('#labBulkFundingWindow1Start').fill('00:00');await page.locator('#labBulkFundingWindow1End').fill('00:02');
        await page.locator('#labBulkFundingPreWindow').check();await page.locator('#labBulkFundingDayStarts').fill('1');
        await click('labBulkPreviewButton');assert.equal(await page.locator('#labBulkSaveDraft').isDisabled(),false);
        const evidence='/tmp/pc28-all-play-entry-release/ui';fs.mkdirSync(evidence,{recursive:true});
        for(const width of [1440,768,390]){
            await page.setViewportSize({width,height:1000});
            assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
            assert.equal(await page.locator('#labSelfServicePanel').evaluate(n=>n.scrollWidth<=n.clientWidth),true);
            await page.locator('#labBulkFundingEntryEnabled').scrollIntoViewIfNeeded();
            await page.locator('#labSelfServicePanel').screenshot({path:evidence+'/opening-'+width+'.png'});
        }
        await page.setViewportSize({width:1440,height:1000});await click('labBulkSaveDraft');
        const batches=(await api('')).batches.filter(b=>b.staking_policy?.entry);
        assert.equal(batches.length,3);
        for(const b of batches){assert.equal(b.staking_policy.entry.max_starts_per_day,1);assert.equal(b.staking_policy.entry.windows[0].end,'00:02');assert.equal('selection' in b.staking_policy,false)}
        const combo=batches.find(b=>b.metric==='combo');await click('labSelfClose');
        await page.locator('#labBatchSelect').selectOption(String(combo.id));await ready();
        if(!await page.locator('#labBatchTools').evaluate(n=>n.open))await page.locator('#labBatchTools summary').click();
        await click('labManageBatchButton');await click('labManagementEdit');
        assert.equal(await page.locator('#labDefinitionFundingEntryEnabled').isChecked(),true);
        assert.equal(await page.locator('#labDefinitionFundingWindow1End').inputValue(),'00:02');
        await page.locator('#labDefinitionFundingCapital').fill('1100');await click('labDefinitionFundingPreviewButton');await click('labDefinitionSave');await click('labManagementClose');
        assert.equal((await api('/batches/'+combo.id)).batch.staking_policy.initial_capital,1100);
        for(const b of batches)await api('/batches/'+b.id+'/state',{state:'running'});
        await context.request.post(info.url+'/__fixture/tick',{data:{}});await click('labRefreshButton');
        await page.locator('#labResultsBody button[data-experiment-id]').first().click();
        await page.waitForFunction(()=>!document.getElementById('labDetailFeedback').textContent);
        const text=await page.locator('#labFundingResult').innerText();
        assert.match(text,/开轮时段：00:00–00:02/);assert.match(text,/开轮未准入原因/);assert.match(text,/抓取可用时间/);
        assert.equal(await page.locator('#labFundingResult [data-group-leg]').count(),0);
        await click('labStakingDetailButton');await page.locator('#labStakingCapital').fill('1000');await click('labStakingPreview');await click('labStakingSave');
        const studies=(await api('/studies')).studies.filter(s=>s.kind==='staking');assert.equal(studies.length,1);
        for(const child of studies[0].children){const saved=(await api('/batches/'+child.batch_id)).batch;assert.equal(saved.staking_policy.entry.max_starts_per_day,1)}
        assert.deepEqual(errors,[]);
        console.log('All-play opening browser passed: 3 plays x 2 odds, default all-day, scheduled draft/edit, dirty preview, actual worker, results, comparison inheritance, 390/768/1440');
    }finally{if(browser)await browser.close();fixture.stdin.end();fixture.kill('SIGTERM')}
})().catch(e=>{console.error(e);process.exitCode=1});
