import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {createSeeds} from './seeds.mjs';

const {ports}=await createSeeds(await readFile(new URL('./trunk.wasm',import.meta.url)));
const bytes=new TextEncoder().encode('{"id":"0193a2b0-0000-7000-8000-000000000001","duration":25,"status":200}\n');
const sample=ports.sample(bytes,bytes.length);
assert.equal(sample.records,1);
assert.equal(sample.time[0].kind,'uuidv7');
assert.ok(sample.annotations.some(a=>a.value==='#summ(numeric)'));
const mapping={name:'http',time_field:'id',time_format:'uuidv7',fields:[
 {name:'id',kind:'tstr',size:36},
 {source:'duration',name:'elapsed',kind:'uint',size:4,annotations:['@unit(ms)','#summ(numeric)','#percentile(95)','@range(0,100)']},
 {name:'status',kind:'uint',size:2,values:['200','404'],annotations:['#summ(categorical)']},
]};
const review=ports.review(mapping);
assert.ok(review.fields.some(f=>f.name==='elapsed'&&f.annotations.includes('@unit(ms)')));
mapping.fields[1].annotations=['@range(100,0)'];
assert.throws(()=>ports.review(mapping),/Minimum exceeds maximum/);
assert.throws(()=>ports.sample(bytes,0),/sample size/);

const row='{"region":"east","padding":"'+'x'.repeat(4096)+'"}\n';
const large=new TextEncoder().encode(row.repeat(1100)+'{"late":65536}\n');
let nextOffset=0;
const whole=ports.sampleFile(large.length,(target,offset)=>{
  assert.equal(offset,nextOffset);
  assert.ok(target.length<=65536);
  const chunk=large.subarray(offset,offset+target.length);
  target.set(chunk);
  nextOffset+=chunk.length;
  return chunk.length;
});
assert.equal(nextOffset,large.length);
assert.equal(whole.complete,true);
assert.equal(whole.records,1101);
assert.equal(whole.fields.find(f=>f.name==='late').size,3);
assert.equal(whole.statistics.fields.late.absent,1100);
assert.equal(whole.statistics.fields.late.valued,1);
assert.deepEqual(whole.statistics.state_trie.path,['region']);
assert.throws(()=>ports.sampleFile(large.length,()=>0),/read/);

// Check the reviewed profile across the streamed file boundary used by the web client.
const nativeSettings = {serial: '007', enabled: true};
function inspectSettings(settings, profile) {
  const source = new TextEncoder().encode(
    [JSON.stringify({settings}), '{"settings":null}', '{}'].join('\n') + '\n'
  );
  return ports.sampleFile(source.length, (target, offset) => {
    const chunk = source.subarray(offset, offset + target.length);
    target.set(chunk);
    return chunk.length;
  }, profile);
}
const embeddedSettings = "serial = '007'\nenabled = true";
const proposed = inspectSettings(embeddedSettings, null);
assert.equal(proposed.fields[0].embedded_format, 'toml');
const accepted = inspectSettings(embeddedSettings, {embedded: {settings: 'toml'}});
assert.deepEqual(accepted.fields, inspectSettings(nativeSettings, null).fields);
console.log('Ports WASM tests passed');
