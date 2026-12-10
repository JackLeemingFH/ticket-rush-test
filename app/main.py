"""VIP ticket rush API: checkout, dashboard, ticket lookup.

Design in one breath: Redis holds the truth, one Lua script sells a ticket,
records the owner and queues the barcode job atomically. Barcodes are fetched
later by worker.py, never inside the checkout request.
"""

import asyncio
import logging
import os
import time
import uuid
from collections import defaultdict

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

import store

CHECKOUT_DEADLINE_S = int(os.getenv("CHECKOUT_DEADLINE_MS", "150")) / 1000
WARM_REDIS_CONNECTIONS = int(os.getenv("WARM_REDIS_CONNECTIONS", "100"))
log = logging.getLogger("app")

app = FastAPI(title="VIP ticket rush")
r = store.client()
checkout_script = r.register_script(store.CHECKOUT_LUA)

# Failed checkouts are counted in memory per second and flushed to Redis once a
# second, so 49,500 sold-out replies don't each cost an extra Redis write.
_local_fails: dict[int, int] = defaultdict(int)


class CheckoutRequest(BaseModel):
    userId: str


def _record_failure() -> None:
    _local_fails[int(time.time())] += 1


async def _flush_failures_forever() -> None:
    while True:
        await asyncio.sleep(1)
        await _flush_failures()


async def _flush_failures() -> None:
    if not _local_fails:
        return
    batch = dict(_local_fails)
    _local_fails.clear()
    try:
        async with r.pipeline(transaction=False) as p:
            for sec, n in batch.items():
                p.incrby(store.k_fail(sec), n)
                p.expire(store.k_fail(sec), 180)
            await p.execute()
    except Exception:  # Redis blip: put the counts back and try next second
        for sec, n in batch.items():
            _local_fails[sec] += n
        log.exception("failed to flush failure counters")


@app.on_event("startup")
async def startup() -> None:
    # SETNX: only the first process to start sets the stock; restarts don't refill it.
    await r.setnx(store.K_REMAINING, store.TOTAL_TICKETS)
    # Warm up before the doors open. Without this the first ~150 requests at
    # 10:00:00 all queue behind opening Redis connections and loading the Lua
    # script, and blow the 200ms budget (seen in the load test, see DECISIONS.md).
    await r.script_load(store.CHECKOUT_LUA)
    await asyncio.gather(*(r.ping() for _ in range(WARM_REDIS_CONNECTIONS)))
    app.state.flusher = asyncio.create_task(_flush_failures_forever())


@app.on_event("shutdown")
async def shutdown() -> None:
    app.state.flusher.cancel()
    await _flush_failures()


@app.post("/checkout")
async def checkout(req: CheckoutRequest):
    ticket_id = "T-" + uuid.uuid4().hex[:16]
    try:
        ok, tid = await asyncio.wait_for(
            checkout_script(
                keys=[store.k_user(req.userId), store.K_REMAINING, store.K_PENDING, store.k_ticket(ticket_id)],
                args=[ticket_id, req.userId],
            ),
            timeout=CHECKOUT_DEADLINE_S,
        )
    except Exception as exc:
        # Timeout or Redis error. We answer inside the 200ms budget rather than
        # hang. If the sale did go through, the user's retry returns the same
        # ticket (checkout is idempotent per user), so nothing is lost or doubled.
        _record_failure()
        log.warning("checkout error for %s: %r", req.userId, exc)
        return JSONResponse(status_code=503, content={"error": "try_again"})
    if ok == 1:
        return {"ticketId": tid}
    _record_failure()
    return JSONResponse(status_code=409, content={"error": "sold_out"})


async def _failed_last_minute() -> int:
    now = int(time.time())
    vals = await r.mget([store.k_fail(s) for s in range(now - 59, now + 1)])
    return sum(int(v) for v in vals if v)


@app.get("/dashboard")
async def dashboard():
    remaining, failed = await asyncio.gather(r.get(store.K_REMAINING), _failed_last_minute())
    return {"availableTickets": max(int(remaining or 0), 0), "failedCheckoutsPerMinute": failed}


@app.get("/dashboard/detail")
async def dashboard_detail():
    """Extra numbers for us, not part of the required interface."""
    remaining, failed, pending, processing, dead = await asyncio.gather(
        r.get(store.K_REMAINING),
        _failed_last_minute(),
        r.llen(store.K_PENDING),
        r.llen(store.K_PROCESSING),
        r.llen(store.K_DEAD),
    )
    return {
        "availableTickets": max(int(remaining or 0), 0),
        "failedCheckoutsPerMinute": failed,
        "barcodesPending": pending,
        "barcodesInFlight": processing,
        "barcodesDead": dead,
    }


@app.get("/tickets/{user_id}")
async def get_ticket(user_id: str):
    tid = await r.get(store.k_user(user_id))
    if not tid:
        return JSONResponse(status_code=404, content={"error": "not_found"})
    barcode = await r.hget(store.k_ticket(tid), "barcode")
    return {"ticketId": tid, "barcode": barcode}


@app.get("/health")
async def health():
    await r.ping()
    return {"ok": True}
