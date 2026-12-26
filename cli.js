#!/usr/bin/env node
import {randomBytes} from 'node:crypto';
import {createServer} from 'node:http';
import {once} from 'node:events';
import {parseArgs} from 'node:util';
import {readFile} from 'node:fs/promises';
import {setTimeout as pause} from 'node:timers/promises';
import {Queue, receiver, destination, deliverOne, signedHeaders} from './relay.js';

const {values:opts, positionals:[command='demo']} = parseArgs({allowPositionals:true, options:{
  db:{type:'string',default:'relay.sqlite'}, to:{type:'string'}, file:{type:'string'},
  id:{type:'string'}, port:{type:'string',default:'8787'}
}});
const port = Number(opts.port);

async function bind(server, port) {
  server.listen(port,'127.0.0.1');
  await once(server,'listening');
  return 'http://127.0.0.1:' + server.address().port;
}

async function send(base, secret, id, body) {
  const r = await fetch(base + '/webhooks',{method:'POST',redirect:'error',
    headers:signedHeaders(secret,id,body),body,signal:AbortSignal.timeout(8000)});
  const result = await r.json();
  if (!r.ok) throw new Error('Receiver returned HTTP ' + r.status);
  console.log(result);
}

async function demo() {
  const queue = new Queue(':memory:');
  const secret = randomBytes(32);
  let hits = 0;
  const target = createServer((req,res) => {
    req.resume();
    res.writeHead(++hits === 1 ? 429 : 201,{'Retry-After':'1'}).end();
  });
  const server = receiver(queue,secret);
  try {
    const to = await bind(target,0), base = await bind(server,0);
    for (let i=0; i<2; i++) await send(base,secret,'demo-81','{"invoice":"I-81"}');
    console.log(await deliverOne(queue,to));
    await pause(1050);
    const outcome = await deliverOne(queue,to);
    console.log(outcome);
    if (outcome?.state !== 'delivered' || hits !== 2) throw new Error('Demo did not finish.');
  } finally { server.close(); target.close(); queue.close(); }
}

async function start() {
  if (command === 'demo') return demo();
  if (command === 'send') {
    if (!opts.id || !opts.file) throw new Error('Supply --id and --file.');
    return send('http://127.0.0.1:' + port,process.env.WEBHOOK_SECRET,opts.id,await readFile(opts.file));
  }
  if (!['serve','status','replay'].includes(command)) throw new Error('Use demo, serve, send, status or replay.');
  const queue = new Queue(opts.db);
  try {
    if (command === 'status') {
      const data = opts.id ? queue.inspect(opts.id) : queue.summary();
      if (!data) throw new Error('Unknown event.');
      return console.log(JSON.stringify(data));
    }
    if (command === 'replay') {
      if (!opts.id || !queue.replay(opts.id)) throw new Error('Supply the ID of a dead event.');
      return console.log('Requeued',opts.id);
    }
    const to = destination(opts.to);
    const server = receiver(queue,process.env.WEBHOOK_SECRET);
    queue.bindDestination(to);
    let running = true;
    try {
      const base = await bind(server,port);
      console.log('Listening at ' + base + '/webhooks');
      const stop = () => { running=false; };
      process.once('SIGINT',stop);
      process.once('SIGTERM',stop);
      while (running) {
        const result = await deliverOne(queue,to);
        if (result) console.log(JSON.stringify(result));
        else await pause(250);
      }
    } finally {
      if (server.listening) await new Promise(resolve=>server.close(resolve));
    }
  } finally { queue.close(); }
}
start().catch(err=>{console.error(err.message);process.exitCode=1;});
