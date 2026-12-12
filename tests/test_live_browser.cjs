const assert = require('node:assert/strict');
const path = require('node:path');
const {spawn} = require('node:child_process');
const {once} = require('node:events');
const {createInterface} = require('node:readline');
const {chromium} = require(path.join(process.env.PC28_UI_NODE_MODULES || '/tmp/pc28-cycle-ui-tools/node_modules', 'playwright-core'));

(async () => {
    const server = spawn(process.env.PC28_PYTHON_BIN || 'python3', ['-B','-m','tests.live_ui_server'], {
        cwd:path.resolve(__dirname,'..'), stdio:['pipe','pipe','inherit'], env:{...process.env, PYTHONPATH:'src'}
    });
    let browser;
    try {
        const lines = createInterface({input:server.stdout});
        const [line] = await Promise.race([once(lines,'line'), once(server,'exit').then(()=>{throw Error('Fixture stopped');})]);
        const info = JSON.parse(line);
        browser = await chromium.launch({headless:true,args:['--no-sandbox'],executablePath:process.env.PC28_UI_CHROMIUM || '/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome'});
        const context = await browser.newContext({viewport:{width:1366,height:864}});
        await context.addCookies([{url:info.url, name:info.name, value:info.cookie}]);
        await context.route('**/*',route=>new URL(route.request().url()).origin===info.url ? route.continue() : route.abort());
        const page = await context.newPage();
        const errors = [];
        page.on('pageerror',error=>errors.push(String(error)));
        page.on('response',r=>{if(r.status()>=400) errors.push(`${r.status()} ${r.url()}`);});
        page.on('dialog',dialog=>dialog.accept());
        page.setDefaultTimeout(6000);
        const click = name => page.getByRole('button',{name, exact:true}).click();
        const capture = async name => {
            assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
            const overflow = await page.locator('.live button, .live input, .live select, .live strong').evaluateAll(nodes=>nodes.filter(el=>{
                const r=el.getBoundingClientRect();
                return r.width && (r.left < -1 || r.right > innerWidth+1 || el.scrollWidth > el.clientWidth+2);
            }).map(el=>el.id || el.textContent));
            assert.deepEqual(overflow,[]);
            if(process.env.PC28_UI_EVIDENCE_DIR) await page.screenshot({path:path.join(process.env.PC28_UI_EVIDENCE_DIR, name+'.png'),fullPage:true});
        };
        try {
            await page.goto(`${info.url}/live?manual=${info.plan}`);
            await page.locator('#editor').waitFor();
            await page.getByLabel('公开名称').fill('双组观察 <公开>');
            await page.locator('#mode').selectOption('shared');
            await page.locator('#bookName').fill('连播测试');
            await page.locator('[name=stream]').check();
            await capture('live-editor');
            await click('开始直播');
            await click('暂停');
            await click('恢复');
            await page.locator('[data-action=pause]').waitFor();
            assert((await context.request.post(info.url+'/__draw')).ok());
            await click('刷新');
            await page.locator('#chart').waitFor();
            await page.locator('summary').first().click();
            await page.getByText(/常规赔率/).first().waitFor();
            for(const width of [1366,390,320]) {
                await page.setViewportSize({width,height:864});
                await capture('live-'+width);
                assert(await page.locator('#chart').evaluate(c=>c.getContext('2d').getImageData(0,0,c.width,c.height).data.some((v,i)=>i%4===3 && v>0)));
            }
            await click('结束');
            await page.getByText('等待结算',{exact:true}).waitFor();
            assert((await context.request.post(info.url+'/__tick')).ok());
            await click('历史战绩');
            await page.getByText('已结束',{exact:true}).waitFor();
            await click('分享目标');
            await click('生成群组绑定命令');
            await page.locator('#command').waitFor();
            await click('发布队列');
            await page.getByText(/最终战报/).first().waitFor();
            assert.deepEqual(errors,[]);
            console.log('Chromium live workflow passed at 1366, 390 and 320px');
        } catch(error) {
            console.error(errors, await page.locator('#statusMessage,#formError').allTextContents());
            throw error;
        }
    } finally {
        if(browser) await browser.close();
        server.stdin.end();
    }
})().catch(error=>{console.error(error);process.exitCode=1;});
