/* New forms expose opening gates; unchanged legacy edits retain old timing. */
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const {JSDOM}=require('/tmp/pc28-draw-trigger-ui-check/node_modules/jsdom');
const dom=new JSDOM('<main id="target"></main><section id="summary"></section>',{runScripts:'outside-only',url:'http://localhost'}),w=dom.window;
w.structuredClone=structuredClone;w.eval(fs.readFileSync(path.join(__dirname,'../src/pc28touzhu/ui/rule_lab_staking.js'),'utf8'));
const api=w.RuleLabStaking,by=id=>w.document.getElementById(id),change=id=>by(id).dispatchEvent(new w.Event('change',{bubbles:true}));
const plain=value=>JSON.parse(JSON.stringify(value));
for(const metric of ['big_small','odd_even','combo']){
    const prefix=metric,editor=api.createEditor(by('target'),{prefix,version:2,metrics:()=>[metric],base:()=>9});
    by(prefix+'Enabled').checked=true;change(prefix+'Enabled');by(prefix+'Capital').value=1000;
    assert.equal(by(prefix+'EntryEnabled').closest('[hidden]'),null);
    assert.ok(by(prefix+'GroupSelection').closest('[hidden]'));
    assert.deepEqual(plain(editor.value().entry),{enabled:false});
    assert.equal('selection' in editor.value(),false);
    by(prefix+'EntryEnabled').checked=true;change(prefix+'EntryEnabled');
    by(prefix+'Window1Start').value='09:00';by(prefix+'Window1End').value='10:00';
    const policy=plain(editor.value());assert.deepEqual(policy.entry.windows,[{start:'09:00',end:'10:00'}]);
    assert.match(api.describe(policy),/09:00/);
    editor.set(policy);assert.deepEqual(plain(editor.value()),policy);
    delete policy.entry;editor.set(policy);assert.equal('entry' in editor.value(),false);
    by(prefix+'EntryEnabled').checked=true;change(prefix+'EntryEnabled');assert.equal(editor.value().entry.enabled,true);
    by(prefix+'EntryEnabled').checked=false;change(prefix+'EntryEnabled');assert.deepEqual(plain(editor.value().entry),{enabled:false});
    editor.set({...policy,version:1});assert.equal(editor.value().version,1);assert.equal('entry' in editor.value(),false);
    by(prefix+'EntryEnabled').checked=true;change(prefix+'EntryEnabled');assert.equal(editor.value().version,2);assert.equal(editor.value().entry.enabled,true);
}
dom.window.close();console.log('All-play opening editor, defaults and legacy-edit compatibility passed');
