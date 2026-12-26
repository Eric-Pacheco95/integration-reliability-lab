// Local test destination. Only event counts live in memory. No payloads are logged.
import {createServer} from 'node:http';
const counts = new Map();
const sink = createServer((req, res) => {
  req.resume();
  const id = req.headers['idempotency-key'];
  if (req.method !== 'POST' || req.url !== '/events' || !id) return res.writeHead(400).end();
  const count = 1 + (counts.get(id) || 0);
  counts.set(id, count);
  const status = count === 1 ? 429 : (count === 2 ? 201 : 200);
  console.log(JSON.stringify({id, count, status}));
  res.writeHead(status, status === 429 ? {'Retry-After':'2'} : {}).end();
});
sink.listen(Number(process.argv[2] || 9797),'127.0.0.1',()=>{
  console.log('Listening at http://127.0.0.1:' + sink.address().port + '/events');
});
