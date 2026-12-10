"""Fake barcode service for the VIP ticket rush take-home.

Behaves like an unreliable third-party vendor:
- some requests fail outright (503)
- some are slow
- some are processed (a barcode IS issued) but the response is lost (502),
  which is the case that causes duplicates if the caller retries blindly
- an optional Idempotency-Key header makes repeats safe: the same key always
  gets the same barcode

Settings (environment variables):
  DROP_RATE          share of requests that fail with 503 and issue nothing (default 0.25)
  LOST_REPLY_RATE    share of requests that issue a barcode but then fail with 502 (default 0.10)
  SLOW_RATE          share of requests that are slow (default 0.10)
  SLOW_MS            how slow, in milliseconds (default 1500)
  SEED               optional random seed, for repeatable runs
"""

import asyncio
import os
import random
import threading
import time
import uuid

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

DROP_RATE = float(os.getenv("DROP_RATE", "0.25"))
LOST_REPLY_RATE = float(os.getenv("LOST_REPLY_RATE", "0.10"))
SLOW_RATE = float(os.getenv("SLOW_RATE", "0.10"))
SLOW_MS = int(os.getenv("SLOW_MS", "1500"))
rng = random.Random(os.getenv("SEED"))

app = FastAPI(title="Fake barcode service")
_issued: list[dict] = []
_calls = {"total": 0, "dropped": 0, "lost_reply": 0, "slow": 0, "ok": 0}
_lock = threading.Lock()


class BarcodeRequest(BaseModel):
    ticketId: str
    userId: str


def _issue(req: BarcodeRequest) -> str:
    barcode = "BC-" + uuid.uuid4().hex[:12].upper()
    with _lock:
        _issued.append(
            {"ticketId": req.ticketId, "userId": req.userId, "barcode": barcode, "at": time.time()}
        )
    return barcode


_by_key: dict[str, str] = {}


def _issue_once(req: BarcodeRequest, key: str | None) -> str:
    """With an Idempotency-Key, a repeat request returns the same barcode instead of a new one."""
    if key:
        with _lock:
            if key in _by_key:
                return _by_key[key]
        barcode = _issue(req)
        with _lock:
            _by_key.setdefault(key, barcode)
            return _by_key[key]
    return _issue(req)


@app.post("/barcodes")
async def create_barcode(req: BarcodeRequest, idempotency_key: str | None = Header(default=None)):
    with _lock:
        _calls["total"] += 1
    roll = rng.random()
    if rng.random() < SLOW_RATE:
        with _lock:
            _calls["slow"] += 1
        await asyncio.sleep(SLOW_MS / 1000)
    if roll < DROP_RATE:
        with _lock:
            _calls["dropped"] += 1
        raise HTTPException(status_code=503, detail="barcode service unavailable")
    if roll < DROP_RATE + LOST_REPLY_RATE:
        _issue_once(req, idempotency_key)
        with _lock:
            _calls["lost_reply"] += 1
        raise HTTPException(status_code=502, detail="upstream connection reset")
    barcode = _issue_once(req, idempotency_key)
    with _lock:
        _calls["ok"] += 1
    return {"barcode": barcode}


# Used by our load test to check results. Not part of the vendor's "real" API.
@app.get("/admin/issued")
async def issued():
    with _lock:
        return {"calls": dict(_calls), "issued": list(_issued)}


@app.get("/health")
async def health():
    return {"ok": True}
