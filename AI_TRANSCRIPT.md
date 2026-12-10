# AI transcript (summary)

The chat tool used here can't export a transcript, so this is a written summary, as the brief allows.

## Up front: how this repo was made

This whole repo was produced by **Claude (Opus 5.5)** in a single session, from one prompt asking it to "do the whole thing": code, compose file, README, DECISIONS.md, load test with results, and this file. No human wrote or edited the code. The human's only input was the brief and the two barcode-service files. Everything below is what Claude asked, checked and threw away along the way.

**Prompt (verbatim, brief abridged):**
> I've been given this take-home task for a Senior Software Engineer job. Please do the whole thing for me: the code, docker-compose.yml, README, DECISIONS.md, the load test in a loadtest/ folder with results, and AI_TRANSCRIPT.md. The barcode service files are attached and should go in a barcode-service/ folder. Give me everything as a single downloadable zip so I can upload it to GitHub.
> *[full "VIP ticket rush" brief pasted]*

## Session log

1. **Read the vendor code first.** Noted that a lost reply (502) still issues a barcode, and that `Idempotency-Key` makes repeats safe. Checked the vendor's key handling: the check and the store happen without an `await` between them, so within one vendor process the same key can't produce two barcodes, even when a slow request and its retry overlap. That made "Idempotency-Key = ticketId, retry forever" a safe core for rule 3.
2. **Checked the environment.** Docker was installed but couldn't pull images (the network blocked Docker Hub), and Go modules couldn't download. Decided on Python + Redis run as plain processes for testing, with a compose file that validates (`docker compose config`) but was never actually started. Flagged that in the README rather than hiding it.
3. **First design**: Redis + one Lua script for the sale + outbox queue + single worker. Wrote app, worker, compose, load test and a local harness.
4. **Smoke test (5k users):** correctness perfect (500 sold, 77 lost replies retried, one barcode each). Latency not: some replies over 200ms.
5. **Concurrency sweep** gave impossible results (zero sales). Investigated rather than trusting it: the harness's cleanup only killed the wrapper shells, so the previous run's app was still serving against a fresh, empty Redis. **Thrown away:** those sweep results. Fixed the harness with `exec` and a refuse-to-start check.
6. **Re-sweep** showed the box saturates at ~3,000 req/s, so latency is just queueing: fine at ≤150 in flight, broken beyond.
7. **Suggested `--limit-concurrency`** to shed load fast. The 50k run showed it refused nearly everyone (keep-alive connections count against it). **Thrown away.** Same run showed buyers sold a ticket but told "try again"; added gateway-style retries and a "no hidden sales" check to the test.
8. **Chased a 150-request stall** at the start of each run. Hypotheses in order: cold Redis connections + script loading (added warm-up: kept, as it's right anyway), barcode worker stealing CPU (tested by delaying the worker: wrong), then the load generator itself. Logged *when* each slow request started: all within 30ms of each other, i.e. everything in flight at once. Rewrote the generator as a fixed worker pool instead of 51,000 tasks up front; the stall vanished.
9. **Final runs:** 50k at 150 in flight (all checks pass, max 190ms); 50k at 1,000 in flight (correct but slow: shown on purpose); vendor at 86% failure + worker `kill -9` (all checks pass, ~8 minutes to finish barcodes). The first chaos run hit the 5-minute drain timeout; raised worker concurrency to 50 and the timeout to 15 minutes rather than weaken any check.
10. **Wrote the docs**, then edited them to soften two claims that were inferred rather than proven (the GC explanation, and why the 503-after-sale happened) and one that wasn't measured (Redis being the ceiling).

## What a reviewer might want to probe

- Everything passed *after* fixes that the load test forced. Worth asking which of those a candidate would have found without a load test.
- The 200ms result depends on how many requests are in flight; on this box the headroom is thin.
- `docker compose up` was never run end to end.
