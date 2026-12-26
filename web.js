import {createServer} from 'node:http';
import {readFile} from 'node:fs/promises';

// Serve only the browser demo. Never expose the current working directory.
const assets = new Map([
  ['/', ['index.html','text/html']], ['/styles.css',['styles.css','text/css']],
  ['/app.js',['app.js','text/javascript']], ['/policy.js',['policy.js','text/javascript']]
]);
const server=createServer(async(req,res)=>{
  const asset = assets.get(req.url);
  if (req.method!=='GET' || !asset || req.headers.host!=='127.0.0.1:'+server.address().port)
    return res.writeHead(404).end();
  try {
    const bytes=await readFile(new URL('./'+asset[0],import.meta.url));
    res.writeHead(200,{'Content-Type':asset[1]+'; charset=utf-8',
      'Content-Security-Policy':"default-src 'self'; frame-ancestors 'none'; base-uri 'none'",
      'X-Content-Type-Options':'nosniff','Cache-Control':'no-store'}).end(bytes);
  } catch { res.writeHead(500).end(); }
});
server.listen(Number(process.argv[2] || '8871'),'127.0.0.1',()=>{
  console.log('Open http://127.0.0.1:'+server.address().port+'/');
});
