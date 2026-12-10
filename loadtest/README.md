# Load test

`rush.py` plays the rush: it sends N unique buyers (plus a share of double-clicks, i.e. the same userId twice) at `POST /checkout` with a fixed number of requests in flight. It behaves like a payment gateway: on a 503 or timeout it retries the same user up to 3 times, which is safe because checkout is idempotent per user. While that happens it polls `/dashboard` every 0.5s. Afterwards it waits for the barcode queue to drain and checks every rule end to end, including asking the vendor what it actually issued (`/admin/issued`). It exits non-zero if any check fails.

`run_local.sh` starts Redis, the vendor, the app and the worker as plain processes from a clean slate, runs `rush.py`, and tears it all down. It also has chaos knobs (vendor failure rates, `kill -9` of the worker mid-run).

```bash
pip install -r app/requirements.txt aiohttp
loadtest/run_local.sh rush-50k-c150 --users 50000 --concurrency 150

# against docker compose instead
python loadtest/rush.py --users 50000 --concurrency 150 --out loadtest/results/compose
```

## Checks (all must pass)

1. Exactly 500 tickets sold
2. No ticket shared between users
3. No user holds two tickets (double-clicks got the same ticket)
4. Dashboard shows 0 available after the rush
5. Dashboard's failures-per-minute equals the number of non-200 replies the client saw
6. No hidden sales: users told "failed" really have no ticket
7. Sold-out users have no ticket (sample of 500)
8. Every checkout reply under 200ms
9. Barcode queue drained
10. Every buyer has a barcode
11. Vendor issued exactly one barcode per ticket, and the app's barcodes match the vendor's records

## Results

Machine: 2 vCPUs. Redis, vendor, 2 app processes, worker *and the load generator* all share them, so these are pessimistic. Each folder has `summary.json`, `dashboard_timeline.json`, `stdout.txt` and the service logs.

| | `rush-50k-c150` | `rush-50k-c1000-overload` | `chaos-vendor-worker-killed` |
|---|---|---|---|
| Buyers / requests | 50,000 / 51,000 | 50,000 / 51,000 | 10,000 / 10,200 |
| In flight at once | 150 | 1,000 | 150 |
| Vendor | default (25% drop, 10% lost reply, 10% slow 1.5s) | default | 50% drop, 30% lost reply, 30% slow **6s** (longer than our 5s timeout), worker `kill -9` at 4s |
| Throughput | 3,335 req/s | 2,571 req/s | 2,739 req/s |
| Checkout latency p50 / p99 / max | 43 / 92 / **190 ms** | 297 / 472 / 533 ms | 53 / 98 / 118 ms |
| Replies ≥ 200ms | **0** | 50,652 | 0 |
| Sold | 500 | 500 | 500 |
| 503 "try again" replies | 0 | 8,947 (all but 8 users got an answer on retry; those 8 really have no ticket) | 0 |
| Vendor calls (lost replies) | 777 (77) | 777 (77) | 3,707 (1,107) |
| Barcodes issued by vendor | 500, max 1 per ticket | 500, max 1 per ticket | 500, max 1 per ticket |
| Time for all barcodes | done before the rush ended | done before the rush ended | 496s |
| All checks | ✅ | ❌ latency only | ✅ |

Tickets sold out ~0.6s into the rush in every run; everything after that is people being told "sold out".

### What the runs tell me

- **Correctness never wavered.** No oversell, no shared tickets, no duplicate barcodes, in any run, including 1,107 lost vendor replies and a worker killed mid-flight (it re-queued its 50 in-flight tickets on restart and the idempotency key made re-sending them harmless).
- **The 200ms rule is a capacity question.** Latency here is queueing: requests in flight ÷ throughput. This box does ~3,000 req/s, so ~150 in flight fits under 200ms and 1,000 doesn't. Headroom at 150 is thin (max 190ms). The app is stateless, so production gets there by adding app instances; the shared ceiling is Redis, which should run this small script far faster than a Python process can parse HTTP (not measured here).
- **A truly hostile vendor makes barcodes slow, not wrong.** At an 86% failure rate it took 8 minutes for the last buyer to get a barcode. Buyers have a ticket ID immediately; the barcode shows up later.

### Things the load test caught along the way

These were all real, in this order:

1. My harness left the app running between runs. The stale app pointed at a fresh empty Redis and said "sold out" to everyone. Silver lining: missing stock fails closed, never oversells.
2. Under overload, a few buyers were sold a ticket but told "try again" (most likely the 150ms internal deadline firing after the sale had already committed). The first test version didn't retry, so it saw 499 sales. Added gateway-style retries plus the "no hidden sales" check.
3. A `--limit-concurrency` cap (an AI suggestion) refused almost everyone, because uvicorn counts idle keep-alive connections against it. Only 226 tickets sold. Removed.
4. A burst of 150 slow replies right at the start. First fix: warm Redis connections and pre-load the Lua script at startup (kept: it's right regardless). That didn't remove it. Holding back the barcode worker didn't either. Every slow request was one that was in flight at the same instant, which pointed at the client. The load generator created all 51,000 tasks up front, most likely making its own garbage collector freeze it mid-rush. Rewrote it as a fixed pool of workers and the stall vanished.
