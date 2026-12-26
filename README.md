# Integration Reliability Lab

[Try the simulator](https://eric-pacheco95.github.io/integration-reliability-lab/) · [Relay](relay.js) · [Retry policy](policy.js) · [Integration tests](test.js)

A client timed out and sent the same webhook again. Did the receiver process it twice? Run this relay between a test producer and your destination to inspect duplicate handling, rate limits and interrupted deliveries.

[![Browser simulator after a rate limit with a retry scheduled in five seconds.](preview.png)](https://eric-pacheco95.github.io/integration-reliability-lab/)

## Quick start

Use Node.js 22.13 or later. Node 24 is recommended. The relay uses built-in SQLite, which may print an experimental warning on some Node versions. There are no packages to install.

```sh
git clone https://github.com/Eric-Pacheco95/integration-reliability-lab.git
cd integration-reliability-lab
node cli.js demo
node --test test.js
```

The demo starts two temporary HTTP servers on loopback. Expect one accepted event, a duplicate, a 429 and a successful 201. The queue is in memory for this demonstration only. Run `node web.js` to open the simulator on [port 8871](http://127.0.0.1:8871). The browser uses a virtual clock and the same [policy function](policy.js) as the relay.

## Connect a producer and destination

**1. Start a test destination.** In a separate terminal, run `node example-sink.js`. It responds with 429 on the first request per key, then 201. It logs the key, attempt and status.

**2. Configure the receiver.** Supply `WEBHOOK_SECRET` through the environment of the receiver and sender. For a disposable test, generate one random value in a shell and start the receiver there. Use the same shell environment for the sender.

```sh
# macOS or Linux
export WEBHOOK_SECRET="$(node -p "require('node:crypto').randomBytes(32).toString('hex')")"
```

```powershell
# PowerShell
$env:WEBHOOK_SECRET = node -p "require('node:crypto').randomBytes(32).toString('hex')"
```

To try the complete flow in that single shell, queue the sample directly and then start the worker. The HTTP signing example below is for an independent producer.

```sh
node --input-type=module -e "import {Queue} from './relay.js'; const q=new Queue('relay.sqlite'); console.log(q.put('evt-104','{}')); q.close()"
node cli.js serve --to http://127.0.0.1:9797/events --db relay.sqlite
```

**3. Send signed requests.** A producer with the same secret can use the included CLI. Run this in another terminal with the secret supplied by your environment manager.

```sh
node cli.js send --id evt-105 --file sample.json
node cli.js send --id evt-105 --file sample.json
node cli.js status --db relay.sqlite --id evt-105
```

The first request returns `accepted` and the second returns `duplicate`. Change the bytes while retaining the key to get a conflict. To connect a custom consumer, replace `--to` with your own test endpoint and choose a new database per destination. The relay forwards the original bytes and `Idempotency-Key`. Your consumer must deduplicate the key and implement its own authorization as needed.

## HTTP interface

The receiver listens on `127.0.0.1:8787`. Use `--port` to change the receiver or sender port. A custom producer can use the exported signer.

```js
import {signedHeaders} from './relay.js'
const body = JSON.stringify({kind:'report.ready', id:'R-72'})
const headers = signedHeaders(process.env.WEBHOOK_SECRET, 'evt-72', body)
const response = await fetch('http://127.0.0.1:8787/webhooks', {method:'POST', headers, body})
console.log(response.status, await response.json())
```

- `POST /webhooks` accepts a UTF-8 JSON object up to 256 KiB with `Content-Type: application/json`.
- `Idempotency-Key` uses 1–120 ASCII letters, digits, periods, colons, underscores or hyphens. `X-Webhook-Timestamp` is Unix time in seconds within five minutes of the receiver.
- `X-Signature` is lowercase hex HMAC-SHA256 of the UTF-8 timestamp, a period, the key, a period, and the exact request bytes. Configure a random secret of at least 32 bytes.
- 202 means persisted, 200 means an identical duplicate, 409 means the same key with different bytes. Invalid signatures return 401. Invalid JSON, excessive size and unsupported types return 400, 413 and 415 respectively.
- `GET /status` returns counts by state. The CLI can inspect one ID locally without printing its payload.

## Architecture

```mermaid
flowchart LR
  A[Signed POST] --> B[Validate signature and key]
  B --> C[(SQLite)]
  C --> D[Lease one event]
  D --> E[Fixed HTTP destination]
  E --> F[Delivered]
  E --> G[Backoff]
  G --> C
  E --> H[Dead event]
  H -->|Manual replay| C
```

One worker handles one request at a time. A 30-second lease allows recovery after interruption. An older worker cannot overwrite the result from a newer lease. A timeout may follow a successful remote write. The key remains stable so a destination can recognize that retry.

| Outcome | Action |
| --- | --- |
| 2xx | Mark delivered |
| Network error, 408, 429, 5xx | Retry after 1, 2, then 4 seconds, honoring longer Retry-After values |
| Other status, a wait over 24 hours or exhausted attempts | Mark dead for review |

After verifying the destination and fixing the issue, run `node cli.js replay --db relay.sqlite --id evt-105`. Only dead events qualify. The original payload and key are retained. The worker must be running to deliver them.

## Operational limits

Use this as a local integration tool. SQLite stores payloads in plaintext and keeps completed records for deduplication. Protect the database, apply your own retention policy and use synthetic data when learning. Delivery can repeat across a timeout or a crash. There is no distributed exactly-once guarantee. The relay does not follow redirects or forward incoming credentials. Use a dedicated authenticated adapter for a production destination.

## License

[MIT](LICENSE) © 2026 Eric Pacheco.
