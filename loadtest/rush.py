"""Load test for the VIP ticket rush.

Fires N unique buyers (plus some double-clicks from the same user) at
POST /checkout as fast as the client can, watches the dashboard while it
happens, then checks every rule end to end, including counting what the
barcode vendor actually issued.

Exit code is 0 only if every check passes.

    python loadtest/rush.py --users 50000 --concurrency 1000 --out loadtest/results/default
"""

import argparse
import asyncio
import json
import random
import statistics
import time
from collections import Counter, defaultdict, deque
from pathlib import Path

import aiohttp


def pct(sorted_vals, p):
    if not sorted_vals:
        return None
    k = min(len(sorted_vals) - 1, int(round(p / 100 * (len(sorted_vals) - 1))))
    return round(sorted_vals[k], 2)


async def wait_healthy(session, url, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    return
        except aiohttp.ClientError:
            pass
        await asyncio.sleep(0.5)
    raise SystemExit(f"{url} never became healthy")


async def poll_dashboard(session, base, samples, stop, t0):
    while not stop.is_set():
        try:
            async with session.get(f"{base}/dashboard") as resp:
                body = await resp.json()
                samples.append({"t": round(time.perf_counter() - t0, 2), **body})
        except Exception as exc:  # the dashboard should never fail, so record it if it does
            samples.append({"t": round(time.perf_counter() - t0, 2), "error": repr(exc)})
        await asyncio.sleep(0.5)


async def main(a):
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(a.seed)

    users = [f"user-{i}" for i in range(a.users)]
    dupes = rng.sample(users, int(a.users * a.dupe_rate))
    requests = users + dupes  # a double-click is the same userId sent twice
    rng.shuffle(requests)

    conn = aiohttp.TCPConnector(limit=a.concurrency + 10)
    timeout = aiohttp.ClientTimeout(total=a.client_timeout)
    async with aiohttp.ClientSession(connector=conn, timeout=timeout) as s:
        await wait_healthy(s, f"{a.base}/health")
        await wait_healthy(s, f"{a.barcode}/health")
        start_dash = await (await s.get(f"{a.base}/dashboard")).json()

        # Open the client's connections before the clock starts, like a payment
        # gateway's warm connection pool. Doors open at a known time.
        async def warm():
            async with s.get(f"{a.base}/health") as resp:
                await resp.read()
        await asyncio.gather(*(warm() for _ in range(a.concurrency)))

        results = []   # final outcome per request: (userId, status, latency_ms, ticketId)
        attempts = []  # every HTTP attempt, retries included: (status, latency_ms)

        async def attempt(uid):
            t = time.perf_counter()
            try:
                async with s.post(f"{a.base}/checkout", json={"userId": uid}) as resp:
                    status = resp.status
                    try:
                        body = await resp.json(content_type=None)
                    except Exception:
                        body = {}  # e.g. a plain-text 503 from the server
            except asyncio.TimeoutError:
                status, body = "client_timeout", {}
            except aiohttp.ClientError as exc:
                status, body = f"client_error:{type(exc).__name__}", {}
            return status, (time.perf_counter() - t) * 1000, (body or {}).get("ticketId")

        async def one(uid):
            # Behaves like a payment gateway: on a 503/timeout it retries the same
            # user, which is safe because checkout is idempotent per userId.
            for n in range(a.retries + 1):
                status, ms, tid = await attempt(uid)
                attempts.append((status, ms, round(time.perf_counter() - t0 - ms / 1000, 3)))
                if status in (200, 409):
                    break
                await asyncio.sleep(0.05 * (n + 1))
            results.append((uid, status, ms, tid))

        # A fixed pool of `concurrency` client workers, not 50k tasks at once:
        # the first version created every task up front and the client's own
        # garbage collector froze it mid-rush, which looked like server latency.
        queue = deque(requests)

        async def client_worker():
            while queue:
                await one(queue.popleft())

        samples, stop = [], asyncio.Event()
        t0 = time.perf_counter()
        poller = asyncio.create_task(poll_dashboard(s, a.base, samples, stop, t0))
        await asyncio.gather(*(client_worker() for _ in range(a.concurrency)))
        rush_s = time.perf_counter() - t0

        # --- checkout checks ---------------------------------------------------
        lat = sorted(x[1] for x in attempts)
        status_counts = Counter(str(x[0]) for x in attempts)
        final_counts = Counter(str(r[1]) for r in results)
        ticket_owner = defaultdict(set)
        user_tickets = defaultdict(set)
        for uid, st, _, tid in results:
            if st == 200:
                ticket_owner[tid].add(uid)
                user_tickets[uid].add(tid)
        buyers = sorted(user_tickets)

        await asyncio.sleep(1.5)  # let the failure counter flush (once a second)
        after_rush_dash = await (await s.get(f"{a.base}/dashboard")).json()

        # Spot check: people who got sold_out really have no ticket.
        losers = [r[0] for r in results if r[1] == 409 and r[0] not in user_tickets]
        sample_losers = rng.sample(losers, min(500, len(losers)))
        loser_404 = 0
        for uid in sample_losers:
            async with s.get(f"{a.base}/tickets/{uid}") as resp:
                loser_404 += resp.status == 404

        # Anyone whose final answer wasn't 200 must really have no ticket
        # (catches "we said try again but actually sold it to you").
        hidden = 0
        for uid in {r[0] for r in results if r[1] != 200 and r[1] != 409 and r[0] not in user_tickets}:
            async with s.get(f"{a.base}/tickets/{uid}") as resp:
                hidden += resp.status == 200

        # --- barcode drain -------------------------------------------------------
        drain_t0 = time.perf_counter()
        drained = False
        while time.perf_counter() - drain_t0 < a.drain_timeout:
            d = await (await s.get(f"{a.base}/dashboard/detail")).json()
            samples.append({"t": round(time.perf_counter() - t0, 2), **d})
            if d["barcodesPending"] == 0 and d["barcodesInFlight"] == 0:
                drained = True
                break
            await asyncio.sleep(0.5)
        drain_s = time.perf_counter() - drain_t0
        stop.set()
        await poller

        app_barcodes = {}
        missing_barcode = []
        for uid in buyers:
            async with s.get(f"{a.base}/tickets/{uid}") as resp:
                body = await resp.json()
            app_barcodes[body["ticketId"]] = body["barcode"]
            if not body["barcode"]:
                missing_barcode.append(uid)

        vendor = await (await s.get(f"{a.barcode}/admin/issued")).json()
        issued_per_ticket = Counter(i["ticketId"] for i in vendor["issued"])
        vendor_barcode = {i["ticketId"]: i["barcode"] for i in vendor["issued"]}
        mismatched = [t for t, b in app_barcodes.items() if b and vendor_barcode.get(t) != b]

    checks = {
        "exactly 500 tickets sold": len(ticket_owner) == a.tickets,
        "no ticket shared between users": all(len(v) == 1 for v in ticket_owner.values()),
        "no user holds two tickets (double-clicks got the same ticket)": all(len(v) == 1 for v in user_tickets.values()),
        "dashboard shows 0 available after rush": after_rush_dash["availableTickets"] == 0,
        "dashboard failures/min matches non-200 replies": after_rush_dash["failedCheckoutsPerMinute"]
        == sum(1 for x in attempts if x[0] != 200 and isinstance(x[0], int)),
        "no hidden sales (users told 'failed' really have no ticket)": hidden == 0,
        "sold-out users have no ticket (sampled)": loser_404 == len(sample_losers),
        "every checkout reply < 200ms": lat[-1] < 200,
        "barcode queue drained": drained,
        "every buyer has a barcode": not missing_barcode,
        "vendor issued exactly one barcode per ticket": all(issued_per_ticket[t] == 1 for t in ticket_owner)
        and len(vendor["issued"]) == a.tickets,
        "app barcodes match vendor records": not mismatched,
    }

    summary = {
        "config": vars(a),
        "requests_sent": len(requests),
        "unique_users": a.users,
        "double_clicks": len(dupes),
        "rush_seconds": round(rush_s, 2),
        "throughput_rps": round(len(requests) / rush_s),
        "http_attempts": len(attempts),
        "status_counts_all_attempts": dict(status_counts),
        "final_outcome_per_request": dict(final_counts),
        "latency_ms_per_attempt": {
            "p50": pct(lat, 50), "p95": pct(lat, 95), "p99": pct(lat, 99), "p99.9": pct(lat, 99.9),
            "max": round(lat[-1], 2), "mean": round(statistics.mean(lat), 2),
            "over_200ms": sum(1 for x in lat if x >= 200),
        },
        "dashboard_before": start_dash,
        "dashboard_after_rush": after_rush_dash,
        "barcode_drain_seconds": round(drain_s, 2),
        "vendor_calls": vendor["calls"],
        "vendor_issued_total": len(vendor["issued"]),
        "vendor_max_issued_for_one_ticket": max(issued_per_ticket.values()) if issued_per_ticket else 0,
        "checks": checks,
        "all_passed": all(checks.values()),
    }
    slow = sorted(x[2] for x in attempts if x[1] >= 200)
    summary["slow_attempts_started_at_s"] = {"first": slow[0], "last": slow[-1]} if slow else None
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    (out / "dashboard_timeline.json").write_text(json.dumps(samples, indent=1))

    print(json.dumps({k: v for k, v in summary.items() if k != "config"}, indent=2))
    return 0 if summary["all_passed"] else 1


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="http://localhost:8080")
    p.add_argument("--barcode", default="http://localhost:9090")
    p.add_argument("--users", type=int, default=50000)
    p.add_argument("--tickets", type=int, default=500)
    p.add_argument("--dupe-rate", type=float, default=0.02, help="share of users who double-click")
    p.add_argument("--concurrency", type=int, default=1000, help="requests in flight at once")
    p.add_argument("--client-timeout", type=float, default=5.0)
    p.add_argument("--drain-timeout", type=float, default=300.0)
    p.add_argument("--retries", type=int, default=3, help="gateway-style retries on 503/timeout")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default="loadtest/results/latest")
    raise SystemExit(asyncio.run(main(p.parse_args())))
