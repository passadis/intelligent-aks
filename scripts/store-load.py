#!/usr/bin/env python3
"""Synthetic shoppers for the AKS Store Demo: browse products and place orders over the public REST API.

Use it to watch the agents react to load: the Scaling Agent (CPU above its threshold for 5 min, or an
ingress request-rate spike), the store-front HPA, and later the scale-down once the load stops.

Requests take the same path as a real customer: ingress-nginx -> store-front (nginx) -> order-service /
product-service. That matters: the Scaling Agent's spike rule reads the ingress request rate, which
the in-cluster virtual-customer (straight to order-service) never shows.

    GET  {url}/api/products        product catalogue (product-service)
    POST {url}/api/orders/         {"customerId": ..., "items": [{"productId", "quantity", "price"}]}

Every order carries customerId "loadtest-<run id>", so test orders can be told apart in orderdb.orders.
Standard library only (Python 3.12+), no installs.

Examples:
    python scripts/store-load.py --url https://store.<zone> --rps 5 --duration 60      # smoke test
    python scripts/store-load.py --url https://store.<zone> --rps 60 --duration 900 --ramp 120
    STORE_URL=https://store.<zone> python scripts/store-load.py --rps 40 --browse 3

Stop early with Ctrl+C; a summary is printed either way.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import random
import ssl
import statistics
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from urllib.parse import urlsplit


@dataclass
class Stats:
    lock: threading.Lock = field(default_factory=threading.Lock)
    sent: int = 0
    orders_ok: int = 0
    browse_ok: int = 0
    errors: dict[str, int] = field(default_factory=dict)
    latencies_ms: list[float] = field(default_factory=list)  # since the last report

    def record(self, kind: str, status: int | None, ms: float, error: str | None = None) -> None:
        with self.lock:
            self.sent += 1
            self.latencies_ms.append(ms)
            if error is None and status is not None and 200 <= status < 300:
                if kind == "order":
                    self.orders_ok += 1
                else:
                    self.browse_ok += 1
            else:
                key = error or f"HTTP {status}"
                self.errors[key] = self.errors.get(key, 0) + 1

    def take_latencies(self) -> list[float]:
        with self.lock:
            out, self.latencies_ms = self.latencies_ms, []
            return out


class Client:
    """One keep-alive HTTP(S) connection per worker thread; reconnects after any error."""

    def __init__(self, base: str, timeout: float, insecure: bool) -> None:
        parts = urlsplit(base)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise SystemExit(f"--url must look like https://store.example.com (got {base!r})")
        self.https = parts.scheme == "https"
        self.host = parts.hostname
        self.port = parts.port
        self.prefix = parts.path.rstrip("/")
        self.timeout = timeout
        self.ctx = ssl._create_unverified_context() if insecure else ssl.create_default_context()
        self.conn: http.client.HTTPConnection | None = None

    def _connect(self) -> http.client.HTTPConnection:
        if self.conn is None:
            if self.https:
                self.conn = http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout, context=self.ctx)
            else:
                self.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        return self.conn

    def request(self, method: str, path: str, body: dict | None = None) -> tuple[int, bytes]:
        headers = {"User-Agent": "store-load/1.0", "Accept": "application/json"}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        try:
            conn = self._connect()
            conn.request(method, self.prefix + path, body=data, headers=headers)
            resp = conn.getresponse()
            payload = resp.read()
            if resp.getheader("Connection", "").lower() == "close":
                self.close()
            return resp.status, payload
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            finally:
                self.conn = None


def load_products(client: Client) -> list[dict]:
    status, payload = client.request("GET", "/api/products")
    if status != 200:
        raise SystemExit(f"GET /api/products returned HTTP {status}; is --url the store's address?")
    products = [p for p in json.loads(payload) if "id" in p and "price" in p]
    if not products:
        raise SystemExit("the product catalogue is empty; nothing to order")
    return products


def make_order(products: list[dict], customer: str) -> dict:
    picks = random.sample(products, k=min(len(products), random.randint(1, 3)))
    return {
        "customerId": customer,
        "items": [{"productId": p["id"], "quantity": random.randint(1, 3), "price": p["price"]} for p in picks],
    }


class Pacer:
    """Hands out send slots at the target rate (optionally ramping up), shared by all workers."""

    def __init__(self, rps: float, ramp: float, start: float) -> None:
        self.rps, self.ramp, self.start = rps, ramp, start
        self.next_at = start
        self.lock = threading.Lock()

    def rate(self, now: float) -> float:
        if self.ramp > 0 and now - self.start < self.ramp:
            return max(0.5, self.rps * (now - self.start) / self.ramp)
        return self.rps

    def wait(self, stop: threading.Event) -> bool:
        with self.lock:
            now = time.monotonic()
            # don't bank a burst of slots when workers fall behind (slow responses)
            slot = max(self.next_at, now - 1.0)
            self.next_at = slot + 1.0 / self.rate(max(slot, now))
        delay = slot - time.monotonic()
        return not stop.wait(delay) if delay > 0 else not stop.is_set()


def worker(
    args: argparse.Namespace, products: list[dict], customer: str, pacer: Pacer, stats: Stats, stop: threading.Event
) -> None:
    client = Client(args.url, args.timeout, args.insecure)
    # browse:order ratio, e.g. --browse 2 -> two catalogue views per order on average
    p_order = 1.0 / (1.0 + args.browse)
    try:
        while pacer.wait(stop):
            kind = "order" if random.random() < p_order else "browse"
            t0 = time.perf_counter()
            try:
                if kind == "order":
                    status, _ = client.request("POST", "/api/orders/", make_order(products, customer))
                else:
                    status, _ = client.request("GET", "/api/products")
                stats.record(kind, status, (time.perf_counter() - t0) * 1000)
            except (OSError, http.client.HTTPException) as exc:  # timeouts, resets: count, keep going
                stats.record(kind, None, (time.perf_counter() - t0) * 1000, type(exc).__name__)
    finally:
        client.close()


def pct(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    if len(values) == 1:
        return values[0]
    return statistics.quantiles(values, n=100, method="inclusive")[int(q) - 1]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--url", default=os.environ.get("STORE_URL"), help="store base URL (or set STORE_URL)")
    p.add_argument("--rps", type=float, default=20, help="target requests per second, all workers together")
    p.add_argument("--duration", type=float, default=600, help="seconds to run (0 = until Ctrl+C)")
    p.add_argument("--ramp", type=float, default=0, help="seconds to ramp linearly from 0 to --rps")
    p.add_argument("--workers", type=int, default=0, help="concurrent connections (default: rps/2, 4..64)")
    p.add_argument("--browse", type=float, default=1, help="catalogue views per order (0 = orders only)")
    p.add_argument("--timeout", type=float, default=10, help="per-request timeout in seconds")
    p.add_argument("--report", type=float, default=10, help="seconds between progress lines")
    p.add_argument("--insecure", action="store_true", help="skip TLS verification (staging certificates)")
    args = p.parse_args()
    if not args.url:
        p.error("--url is required (or set STORE_URL), e.g. https://store.<zone>")
    if args.rps <= 0:
        p.error("--rps must be positive")
    workers = args.workers or int(min(64, max(4, args.rps / 2)))

    run_id = uuid.uuid4().hex[:8]
    customer = f"loadtest-{run_id}"
    products = load_products(Client(args.url, args.timeout, args.insecure))
    print(
        f"run {run_id}: {args.rps:g} req/s for {args.duration:g}s (ramp {args.ramp:g}s), {workers} workers, "
        f"{args.browse:g} views per order, {len(products)} products, customerId={customer}",
        flush=True,
    )

    stats, stop = Stats(), threading.Event()
    start = time.monotonic()
    pacer = Pacer(args.rps, args.ramp, start)
    threads = [
        threading.Thread(target=worker, args=(args, products, customer, pacer, stats, stop), daemon=True)
        for _ in range(workers)
    ]
    for t in threads:
        t.start()

    all_latencies: list[float] = []
    last_sent, last_t = 0, start
    try:
        while not stop.is_set():
            end = start + args.duration if args.duration > 0 else float("inf")
            stop.wait(max(0.0, min(args.report, end - time.monotonic())))
            now = time.monotonic()
            lat = stats.take_latencies()
            all_latencies.extend(lat)
            with stats.lock:
                sent, ok_o, ok_b, errs = stats.sent, stats.orders_ok, stats.browse_ok, sum(stats.errors.values())
            print(
                f"{time.strftime('%H:%M:%S')}  {(sent - last_sent) / max(now - last_t, 1e-6):6.1f} req/s "
                f"(target {pacer.rate(now):5.1f})  orders {ok_o:6d}  views {ok_b:6d}  errors {errs:5d}  "
                f"p50 {pct(lat, 50):6.0f} ms  p95 {pct(lat, 95):6.0f} ms",
                flush=True,
            )
            last_sent, last_t = sent, now
            if now >= end:
                break
    except KeyboardInterrupt:
        print("\nstopping...", flush=True)
    stop.set()
    for t in threads:
        t.join(timeout=args.timeout + 1)

    elapsed = time.monotonic() - start
    all_latencies.extend(stats.take_latencies())
    print(
        f"\nrun {run_id} done in {elapsed:.0f}s: {stats.sent} requests ({stats.sent / max(elapsed, 1e-6):.1f} req/s), "
        f"{stats.orders_ok} orders placed, {stats.browse_ok} catalogue views, "
        f"p50 {pct(all_latencies, 50):.0f} ms, p95 {pct(all_latencies, 95):.0f} ms, p99 {pct(all_latencies, 99):.0f} ms"
    )
    if stats.errors:
        print("errors: " + ", ".join(f"{k} x{v}" for k, v in sorted(stats.errors.items(), key=lambda kv: -kv[1])))
    print(f"test orders carry customerId {customer}")
    return 1 if stats.sent and sum(stats.errors.values()) > stats.sent * 0.5 else 0


if __name__ == "__main__":
    sys.exit(main())
