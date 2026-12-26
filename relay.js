import {DatabaseSync} from 'node:sqlite';
import {createHash, createHmac, randomUUID, timingSafeEqual} from 'node:crypto';
import {createServer} from 'node:http';
import {decide, maxAttempts} from './policy.js';

const keyPattern = /^[A-Za-z0-9._:-]{1,120}$/;
const maxBytes = 256 * 1024;
const leaseMs = 30_000;
const reject = status => { throw Object.assign(new Error('Rejected event'), {status}); };

export function signedHeaders(secret, id, raw, timestamp = Math.floor(Date.now()/1000)) {
  if (!keyPattern.test(id) || !secret) throw new Error('Invalid key or missing signing secret.');
  const signature = createHmac('sha256',secret).update(timestamp + '.' + id + '.').update(raw).digest('hex');
  return {'content-type':'application/json', 'idempotency-key':id,
    'x-webhook-timestamp':String(timestamp), 'x-signature':signature};
}

function authenticate(headers, raw, secret, now) {
  const key = headers['idempotency-key'] || '';
  const timestamp = headers['x-webhook-timestamp'] || '';
  const signature = headers['x-signature'] || '';
  if (!keyPattern.test(key) || !/^\d{10}$/.test(timestamp)
      || Math.abs(Number(timestamp) - Math.floor(now/1000)) > 300
      || !/^[a-f0-9]{64}$/.test(signature)) reject(401);
  const expected = signedHeaders(secret,key,raw,timestamp)['x-signature'];
  if (!timingSafeEqual(Buffer.from(signature),Buffer.from(expected))) reject(401);
  return key;
}

export class Queue {
  constructor(file) {
    this.db = new DatabaseSync(file);
    this.db.exec("PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL;");
    this.db.exec("CREATE TABLE IF NOT EXISTS routing (singleton INTEGER PRIMARY KEY, fingerprint TEXT NOT NULL)");
    this.db.exec("CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, body BLOB NOT NULL, "
      + "state TEXT NOT NULL, attempt INTEGER DEFAULT 0, due INTEGER NOT NULL, lease TEXT, last_status INTEGER)");
  }

  bindDestination(target) {
    const fingerprint = createHash('sha256').update(destination(target).href).digest('hex');
    this.db.prepare('INSERT OR IGNORE INTO routing VALUES(1,?)').run(fingerprint);
    if (!this.db.prepare('SELECT 1 FROM routing WHERE singleton=1 AND fingerprint=?').get(fingerprint))
      throw new Error('This queue belongs to a different destination. Choose a separate database.');
  }

  put(id, raw, now = Date.now()) {
    if (typeof id !== 'string' || !keyPattern.test(id)) reject(400);
    const body = Buffer.from(raw);
    if (body.length > maxBytes) reject(413);
    let obj;
    try { obj = JSON.parse(new TextDecoder('utf-8', {fatal:true}).decode(body)); }
    catch { reject(400); }
    if (!obj || typeof obj !== 'object' || Array.isArray(obj)) reject(400);
    const row = this.db.prepare("INSERT INTO events (id,body,state,due) VALUES (?,?,'pending',?) "
      + "ON CONFLICT(id) DO NOTHING").run(id,body,now);
    if (row.changes) return 'accepted';
    if (!this.db.prepare('SELECT 1 FROM events WHERE id=? AND body=?').get(id,body)) reject(409);
    return 'duplicate';
  }

  claim(now = Date.now()) {
    this.db.prepare("UPDATE events SET state='dead',lease=NULL WHERE state='sending' AND due<=? AND attempt>=?")
      .run(now,maxAttempts);
    // One atomic writer wins, even when two workers see the same ready event.
    return this.db.prepare("UPDATE events SET state='sending', attempt=attempt+1, lease=?, due=? "
      + "WHERE id=(SELECT id FROM events WHERE state IN ('pending','sending') AND due<=? AND attempt<? "
      + "ORDER BY due,id LIMIT 1) RETURNING id,body,attempt,lease").get(randomUUID(),now+leaseMs,now,maxAttempts);
  }

  settle(job, status, retryAfter = '', now = Date.now()) {
    const next = decide(status,job.attempt,retryAfter,now);
    const row = this.db.prepare('UPDATE events SET state=?, due=?, last_status=?, lease=NULL '
      + "WHERE id=? AND state='sending' AND lease=?").run(next.state,now+next.delayMs,status,job.id,job.lease);
    return row.changes ? next.state : 'superseded';
  }

  replay(id, now = Date.now()) {
    return this.db.prepare("UPDATE events SET state='pending',attempt=0,due=?,last_status=NULL "
      + "WHERE id=? AND state='dead'").run(now,id).changes === 1;
  }

  summary() {
    return this.db.prepare('SELECT state,COUNT(*) AS count FROM events GROUP BY state ORDER BY state').all();
  }

  inspect(id) {
    return this.db.prepare('SELECT id,state,attempt,due,last_status FROM events WHERE id=?').get(id);
  }

  close() { this.db.close(); }
}

export function receiver(queue, secret, clock = Date.now) {
  if (!secret || Buffer.byteLength(secret) < 32) throw new Error('Set WEBHOOK_SECRET to at least 32 bytes.');
  return createServer({requestTimeout:15000,headersTimeout:10000}, async (req,res) => {
    const send = (code, obj) => res.writeHead(code,{'Content-Type':'application/json','Cache-Control':'no-store'})
      .end(JSON.stringify(obj));
    try {
      if (req.method === 'GET' && req.url === '/status') return send(200,queue.summary());
      if (req.method !== 'POST' || req.url !== '/webhooks') return send(404,{error:'Unknown route'});
      if (req.headers['content-type']?.split(';')[0].trim().toLowerCase() !== 'application/json') reject(415);
      const chunks = [];
      let size = 0;
      for await (const part of req) {
        size += part.length;
        if (size > maxBytes) reject(413);
        chunks.push(part);
      }
      const body = Buffer.concat(chunks);
      const id = authenticate(req.headers, body, secret, clock());
      const status = queue.put(id, body, clock());
      send(status === 'accepted' ? 202 : 200,{id,status});
    } catch (err) { send(err.status || 500,{error:'Event rejected'}); }
  });
}

export function destination(url) {
  const target = new URL(url);
  const local = ['127.0.0.1','localhost','[::1]'].includes(target.hostname);
  if (target.username || target.password || target.hash
      || !(target.protocol === 'https:' || (local && target.protocol === 'http:')))
    throw new Error('Use HTTPS or loopback HTTP, without embedded credentials.');
  return target;
}

export async function deliverOne(queue, url, clock = Date.now) {
  const target = destination(url);
  queue.bindDestination(target);
  const job = queue.claim(clock());
  if (!job) return null;
  let status = 0, hint = '';
  try {
    const response = await fetch(target, {method:'POST', redirect:'manual', body:job.body,
      headers:{'Content-Type':'application/json','Idempotency-Key':job.id}, signal:AbortSignal.timeout(8000)});
    status = response.status;
    hint = response.headers.get('retry-after');
    await response.body?.cancel();
  } catch { /* Unknown transport outcome. Retry with the same idempotency key. */ }
  return {id:job.id, attempt:job.attempt, status, state:queue.settle(job,status,hint,clock())};
}
