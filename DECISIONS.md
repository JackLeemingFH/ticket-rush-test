# Decisions

**Where the time went:** mostly rule 3 (barcodes) and proving all three rules under load. Rule 2 is deliberately simple.

**Stack:** Python/FastAPI (same as the vendor), Redis as the single source of truth, a separate barcode worker.

## Rule 1: checkout (never oversell, reply within 200ms)

**Chose:** one Lua script in Redis does the whole sale atomically: "does this user already have a ticket? any left? decrement, record owner, queue barcode job". App processes are stateless and share Redis, so they can't disagree about stock. Checkout is idempotent per user (double-click or gateway retry returns the same ticket). An internal 150ms deadline means we answer `503 try_again` rather than blow the gateway's 200ms. Redis connections and the script are warmed at startup, because the on-sale time is known.

**Costs:**
- Redis is a single point of failure. AOF with fsync every second means a crash can lose up to ~1s of sales; on restart those buyers would have been charged with no ticket record. Missing stock fails closed (everyone gets "sold out"), never open.
- One ticket per user is a product decision I made, not one in the brief.
- A 503 after the deadline can land after the sale committed. The buyer's retry gets their ticket, but if nobody retries, that ticket sits unpaid.
- 200ms is a capacity question, not a code question. On a 2-vCPU box, 150 in flight passes (max 190ms) and 1,000 in flight doesn't (p50 ~300ms). Correctness held either way.

**With more time:** a reservation with a TTL tied to payment confirmation (so unpaid tickets go back on sale); a virtual waiting room in front so the app only sees what it can serve in 200ms; Redis with a replica and `appendfsync always` for the stock key; a load test from separate machines.

## Rule 2: live dashboard

**Chose:** `availableTickets` is read straight from Redis. Failures (409 sold out, 503) are counted in memory per second in each process and flushed to Redis once a second; the dashboard sums the last 60 one-second buckets. This keeps ~50,000 sold-out replies from each costing an extra Redis write.

**Costs:** up to ~1s of lag, and a crashed process loses its last unflushed second. "Failed" includes sold-out, which is what leadership will see spike to ~50k/min. That's honest but worth explaining to them. Polling, not push.

**With more time:** break failures down by reason (`/dashboard/detail` has a start on this), plus server-sent events instead of polling.

## Rule 3: barcodes (flaky vendor, exactly one per buyer)

**Chose:** never call the vendor in the checkout path. The sale script queues the job in the same atomic step, so a sale without a queued barcode job can't exist. One worker moves each job `pending → processing`, calls the vendor with `Idempotency-Key = ticketId`, retries forever with capped exponential backoff and jitter, and removes it from `processing` only after the barcode is saved (`HSETNX`, so a barcode is never overwritten). On startup it puts anything left in `processing` back in the queue. Client timeout (5s) sits well above the vendor's slow path, so we rarely abandon a request that's still working.

**Costs:** buyers get a ticket ID instantly but a barcode seconds later (or ~8 minutes in my nastiest test, where the vendor failed 86% of calls). Correctness leans on the vendor honouring idempotency keys forever; its fake keeps them in memory. A single worker is simple but caps throughput, and a 4xx goes to a dead-letter list for a human.

**With more time:** alerting on queue age and dead letters, a circuit breaker so we back off as a group when the vendor is down, and a reconciliation job comparing our records with the vendor's.

## Where AI got it wrong

1. **The concurrency cap.** To protect the 200ms budget, Claude suggested uvicorn's `--limit-concurrency`, so overflow gets an instant 503 instead of queueing. The 50k load test sold only 226 of 500 tickets: uvicorn counts idle keep-alive connections against the limit, so with 1,000 client connections nearly every request was refused. Removed it.
2. **Blaming the server for the client's stall.** One burst of 150 replies over 200ms. Claude first blamed cold Redis connections (fixed, didn't help), then the barcode worker competing for CPU (tested by delaying it, didn't help). The real cause was the load generator creating 51,000 tasks up front and stalling itself. Caught by logging when each slow request *started*: they were all in flight at the same instant.
