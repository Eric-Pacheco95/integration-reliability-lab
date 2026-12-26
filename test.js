import test from 'node:test';
import assert from 'node:assert/strict';
import {once} from 'node:events';
import {createServer} from 'node:http';
import {randomBytes} from 'node:crypto';
import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {Queue, receiver, deliverOne, signedHeaders, destination} from './relay.js';
import {decide} from './policy.js';

const body = '{"event":"created"}';
const secret = randomBytes(32);
const start = 1770000000000;
async function listen(t, server) {
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  t.after(() => new Promise(done => server.close(done)));
  return 'http://127.0.0.1:' + server.address().port;
}
function memory(t) {
  const q = new Queue(':memory:');
  t.after(()=>q.close());
  return q;
}

test('accept once and detect conflicting payloads under concurrent POSTs', async t => {
  const q = memory(t);
  const base = await listen(t,receiver(q,secret));
  const post = data => fetch(base+'/webhooks',{method:'POST',body:data,headers:signedHeaders(secret,'A',data)});
  const results = await Promise.all(Array.from({length:8},()=>post(body)));
  assert.equal(results.filter(x=>x.status===202).length,1);
  assert.equal(results.filter(x=>x.status===200).length,7);
  assert.equal((await post('{}')).status,409);
  assert.equal((await post('[]')).status,400);
  assert.equal((await post('x'.repeat(300000))).status,413);
  const status = await (await fetch(base+'/status')).json();
  assert.deepEqual(status,[{state:'pending',count:1}]);
});
test('the signature binds time, key and exact bytes',async t=>{
  const q=memory(t), base=await listen(t,receiver(q,secret,()=>start));
  const original=signedHeaders(secret,'good',body,start/1000);
  for (const [headers,data] of [[original,body+' '],[{...original,'idempotency-key':'other'},body],
    [signedHeaders(secret,'good',body,start/1000-301),body],[signedHeaders(secret,'good',body,start/1000+301),body]]) {
    const r=await fetch(base+'/webhooks',{method:'POST',headers,body:data});
    assert.equal(r.status,401);
  }
  assert.deepEqual(q.summary(),[]);
});
test('a crashed worker loses the lease and cannot overwrite the new result',t=>{
  const q=memory(t);
  q.put('A',body,start);
  const old=q.claim(start);
  assert.equal(q.claim(start+1),undefined);
  const current=q.claim(start+30001);
  assert.equal(current.attempt,2);
  assert.equal(q.settle(current,201),'delivered');
  assert.equal(q.settle(old,503),'superseded');
  assert.equal(q.inspect('A').state,'delivered');
  assert.equal(q.replay('A'),false);
});
test('pending work survives restart and only one database connection wins',()=>{
  const dir=mkdtempSync(join(tmpdir(),'relay-test-')), file=join(dir,'events.sqlite');
  let a,b;
  try {
    a=new Queue(file);
    a.put('A',body,start);
    a.close();
    a=new Queue(file);
    b=new Queue(file);
    assert.equal(a.claim(start).id,'A');
    assert.equal(b.claim(start),undefined);
    assert.equal(b.put('A',body),'duplicate');
  } finally {a?.close();b?.close();rmSync(dir,{recursive:true,force:true});}
});
test('both retry-after formats, temporary failures and retry caps',()=>{
  assert.equal(decide(429,1,'9').delayMs,9000);
  assert.equal(decide(503,2,new Date(start+6000).toUTCString(),start).delayMs,6000);
  assert.equal(decide(429,1,'90000').state,'dead');
  for (const s of [408,429,500,503,0]) {
    assert.equal(decide(s,3).delayMs,4000);
    assert.equal(decide(s,4).state,'dead');
  }
  for (const s of [301,400,401,404]) assert.equal(decide(s,1).state,'dead');
  assert.throws(()=>decide(-1,1));
});
test('dead events require explicit replay, keeping identity and payload',t=>{
  const q=memory(t);
  q.put('A',body,start);
  q.settle(q.claim(start),400);
  assert.equal(q.claim(start+999999),undefined);
  assert.equal(q.replay('A',start),true);
  assert.equal(q.replay('A',start),false);
  const next=q.claim(start);
  assert.equal(next.attempt,1);
  assert.equal(Buffer.from(next.body).toString(),body);
});
test('receiver to destination preserves bytes and key through backoff', async t=>{
  let time=start;
  const q=memory(t), clock=()=>time, seen=[];
  const base=await listen(t,receiver(q,secret,clock));
  const target=await listen(t,createServer(async(req,res)=>{
    const raw=[];
    for await (const part of req) raw.push(part);
    seen.push([req.headers['idempotency-key'],Buffer.concat(raw).toString()]);
    res.writeHead(seen.length===1?429:204,{'Retry-After':'3'}).end();
  }));
  const response=await fetch(base+'/webhooks',{method:'POST',body,headers:signedHeaders(secret,'event1',body,start/1000)});
  assert.equal(response.status,202);
  assert.equal((await deliverOne(q,target,clock)).state,'pending');
  time+=2999;
  assert.equal(await deliverOne(q,target,clock),null);
  time++;
  assert.equal((await deliverOne(q,target,clock)).state,'delivered');
  assert.deepEqual(seen,[['event1',body],['event1',body]]);
});
test('redirects are not followed and remote plaintext destinations are refused',async t=>{
  assert.throws(()=>destination('http://example.org'));
  assert.throws(()=>destination('file:///tmp/example'));
  const q=memory(t);
  let count=0;
  const target=await listen(t,createServer((req,res)=>{count++;res.writeHead(302,{Location:'/other'}).end();}));
  q.put('redirect',body);
  assert.equal((await deliverOne(q,target)).state,'dead');
  assert.equal(count,1);
});
test('an existing queue refuses destination changes before claiming',async t=>{
  const q=memory(t);
  q.bindDestination('https://a.example/hook');
  q.put('a',body,start);
  await assert.rejects(deliverOne(q,'https://b.example/hook'),/different destination/);
  assert.equal(q.inspect('a').attempt,0);
});
