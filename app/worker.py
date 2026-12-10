"""Barcode worker: drains the queue that checkout fills, never gives up.

- One worker process. Each ticket is chased by at most one request at a time.
- Idempotency-Key = ticketId, always. A retry after a lost reply (502) or a
  timeout gets the SAME barcode back instead of a second one.
- Client timeout (5s) is well above the vendor's slow path (1.5s), so we
  rarely abandon a request that is still being processed.
- A ticket moves pending -> processing before we call the vendor, and only
  leaves processing once its barcode is saved. If this process dies, startup
  moves anything left in processing back to pending.
"""

import asyncio
import logging
import os
import random

import httpx

import store

BARCODE_URL = os.getenv("BARCODE_URL", "http://localhost:9090")
CONCURRENCY = int(os.getenv("BARCODE_CONCURRENCY", "20"))
TIMEOUT_S = float(os.getenv("BARCODE_TIMEOUT_S", "5"))
MAX_BACKOFF_S = float(os.getenv("BARCODE_MAX_BACKOFF_S", "10"))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s worker %(message)s")
log = logging.getLogger("worker")


async def fetch_barcode(http: httpx.AsyncClient, r, ticket_id: str) -> None:
    user_id = await r.hget(store.k_ticket(ticket_id), "userId")
    if await r.hexists(store.k_ticket(ticket_id), "barcode"):
        await r.lrem(store.K_PROCESSING, 0, ticket_id)  # already done (e.g. re-queued after a crash)
        return
    attempt = 0
    while True:
        attempt += 1
        try:
            resp = await http.post(
                f"{BARCODE_URL}/barcodes",
                json={"ticketId": ticket_id, "userId": user_id},
                headers={"Idempotency-Key": ticket_id},
            )
            if resp.status_code == 200:
                barcode = resp.json()["barcode"]
                # HSETNX: first barcode wins; we never overwrite a buyer's barcode.
                await r.hsetnx(store.k_ticket(ticket_id), "barcode", barcode)
                await r.lrem(store.K_PROCESSING, 0, ticket_id)
                if attempt > 1:
                    log.info("%s got barcode after %d attempts", ticket_id, attempt)
                return
            if 400 <= resp.status_code < 500 and resp.status_code != 429:
                # The vendor rejected the request itself; retrying won't help.
                log.error("%s permanent failure %s: %s", ticket_id, resp.status_code, resp.text)
                await r.lpush(store.K_DEAD, ticket_id)
                await r.lrem(store.K_PROCESSING, 0, ticket_id)
                return
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            log.debug("%s attempt %d transport error %r", ticket_id, attempt, exc)
        # 5xx, 429, timeout, dropped connection: back off with jitter and retry.
        delay = min(MAX_BACKOFF_S, 0.1 * 2 ** min(attempt, 8))
        await asyncio.sleep(random.uniform(0, delay))


async def main() -> None:
    r = store.client()
    # Crash recovery: anything we were chasing when we died goes back in line.
    moved = 0
    while await r.lmove(store.K_PROCESSING, store.K_PENDING, "RIGHT", "LEFT"):
        moved += 1
    if moved:
        log.info("re-queued %d in-flight tickets from a previous run", moved)

    sem = asyncio.Semaphore(CONCURRENCY)
    limits = httpx.Limits(max_connections=CONCURRENCY, max_keepalive_connections=CONCURRENCY)
    async with httpx.AsyncClient(timeout=TIMEOUT_S, limits=limits) as http:

        async def run(tid: str) -> None:
            try:
                await fetch_barcode(http, r, tid)
            except Exception:
                log.exception("%s unexpected error; leaving it in processing for the next restart", tid)
            finally:
                sem.release()

        log.info("worker started, concurrency=%d, vendor=%s", CONCURRENCY, BARCODE_URL)
        while True:
            await sem.acquire()
            try:
                tid = await r.blmove(store.K_PENDING, store.K_PROCESSING, 1, "RIGHT", "LEFT")
            except Exception:
                sem.release()
                log.exception("redis error while polling; retrying")
                await asyncio.sleep(1)
                continue
            if tid is None:
                sem.release()
                continue
            asyncio.create_task(run(tid))


if __name__ == "__main__":
    asyncio.run(main())
