# VIP ticket rush

A bare-bones backend that sells exactly 500 VIP tickets to 50,000 people arriving at once, shows a live dashboard, and gets every buyer exactly one barcode from a flaky vendor.

## Run it

```bash
docker compose up --build
```

The app listens on `http://localhost:8080`, the fake barcode vendor on `http://localhost:9090`.

```bash
curl -s -XPOST localhost:8080/checkout -H 'content-type: application/json' -d '{"userId":"alice"}'
# {"ticketId":"T-3f9c..."}
curl -s localhost:8080/tickets/alice      # {"ticketId":"T-3f9c...","barcode":"BC-..."}  (barcode is null for a moment)
curl -s localhost:8080/dashboard          # {"availableTickets":499,"failedCheckoutsPerMinute":0}
curl -s localhost:8080/dashboard/detail   # same, plus barcode queue depth (not part of the required API)
```

To reset between runs: `docker compose down -v` (the `-v` wipes the Redis volume, which is where the stock and sales live).

## What's in here

| Path | What it is |
|---|---|
| `app/main.py` | The API: `POST /checkout`, `GET /dashboard`, `GET /tickets/{userId}` |
| `app/store.py` | Redis keys and the Lua script that does a sale atomically |
| `app/worker.py` | Barcode worker: drains the queue, retries with an idempotency key |
| `barcode-service/` | The provided fake vendor, unchanged |
| `docker-compose.yml` | Redis, vendor, app (4 processes), worker |
| `loadtest/` | Load test, the harness used to run it, and results |
| `DECISIONS.md` | What I chose, what it costs, what I'd change |
| `AI_TRANSCRIPT.md` | How AI was used to build this |

## How it works, briefly

```
client ──POST /checkout──▶ app (4 procs) ──one Lua script──▶ Redis
                                         (stock-1, user→ticket, queue job)
                                                              │
                         worker ◀──── barcode:pending ────────┘
                           │  POST /barcodes, Idempotency-Key = ticketId
                           ▼  retry with backoff until it sticks
                     barcode vendor
```

- **Checkout** is one atomic Redis script: check the user doesn't already have a ticket, check stock, decrement, record the owner, and queue the barcode job. Overselling is impossible because nothing else ever touches the stock. The same user checking out twice gets the same ticket back.
- **Barcodes** are never fetched inside the checkout request. The worker picks them up afterwards and uses the ticket ID as the vendor's idempotency key, so a retry after a lost reply returns the same barcode rather than a second one.
- **Dashboard** reads the stock straight from Redis and sums failed checkouts over the last 60 seconds from per-second counters.

## Load test

See `loadtest/README.md`. Short version, on a 2-vCPU sandbox with the load generator on the same box:

| Scenario | Result |
|---|---|
| 50,000 buyers + 1,000 double-clicks, 150 in flight | 500 sold, 0 replies over 200ms (max 190ms), 500 barcodes, 0 duplicates |
| Same, 1,000 in flight (past this box's capacity) | Still exactly 500 sold and 0 duplicates, but p50 was ~300ms: the 200ms rule breaks |
| Vendor failing 86% of calls + worker `kill -9`'d mid-run | 500 barcodes, 0 duplicates, but took ~8 minutes to catch up |

> Note: the sandbox this was built in couldn't pull Docker images, so the load tests ran the exact same code as plain processes (`loadtest/run_local.sh`). `docker compose config` validates, but `docker compose up` itself hasn't been run end to end here.
