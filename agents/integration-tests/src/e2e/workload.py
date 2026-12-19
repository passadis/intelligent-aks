"""Test workload for the integration tests (Step 19). Standard library only; the same image runs the tests.

    python -m e2e.workload serve [--port 8080] [--burn-ms 20]  HTTP server; every request on / burns CPU
    python -m e2e.workload crash [--after 1] [--code 3]         prints the same error and exits (CrashLoopBackOff)
    python -m e2e.workload oom [--mib 256]                      allocates until the memory limit kills it
    python -m e2e.workload load --url URL [--workers 16] [--seconds 900]
                                                               keeps the server busy (overload)

/healthz is cheap and answered on its own thread, so probes keep passing while / is saturated.
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def burn(ms: float) -> int:
    end, n = time.perf_counter() + ms / 1000, 0
    while time.perf_counter() < end:
        n += 1
    return n


def serve(port: int, burn_ms: float) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            body = b"ok" if self.path.startswith("/healthz") else f"burned {burn(burn_ms)}\n".encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_: object) -> None:  # quiet: thousands of requests per minute
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.daemon_threads = True
    print(f"serving on :{port}, {burn_ms}ms CPU per request", flush=True)
    server.serve_forever()


def crash(after: float, code: int) -> None:
    time.sleep(after)
    print("FATAL: e2e simulated failure (database connection refused)", file=sys.stderr, flush=True)
    sys.exit(code)


def oom(mib: int) -> None:
    hog = []
    for i in range(mib):
        hog.append(bytearray(1024 * 1024))  # touched pages: counted against the cgroup limit
        if i % 16 == 0:
            print(f"allocated {i} MiB", flush=True)
    print(f"allocated {mib} MiB without being killed", flush=True)
    time.sleep(3600)


def load(url: str, workers: int, seconds: float) -> None:
    stop = time.monotonic() + seconds
    counts = {"ok": 0, "error": 0}
    lock = threading.Lock()

    def worker() -> None:
        while time.monotonic() < stop:
            try:
                with urllib.request.urlopen(url, timeout=10) as r:
                    r.read()
                key = "ok"
            except (urllib.error.URLError, OSError):
                key = "error"
                time.sleep(0.2)
            with lock:
                counts[key] += 1

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
    for t in threads:
        t.start()
    while (left := stop - time.monotonic()) > 0:
        time.sleep(min(30.0, left))
        with lock:
            print(f"requests ok={counts['ok']} error={counts['error']}", flush=True)
    for t in threads:
        t.join(timeout=15)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="e2e.workload")
    sub = p.add_subparsers(dest="mode", required=True)
    s = sub.add_parser("serve")
    s.add_argument("--port", type=int, default=8080)
    s.add_argument("--burn-ms", type=float, default=20)
    c = sub.add_parser("crash")
    c.add_argument("--after", type=float, default=1)
    c.add_argument("--code", type=int, default=3)
    o = sub.add_parser("oom")
    o.add_argument("--mib", type=int, default=256)
    ld = sub.add_parser("load")
    ld.add_argument("--url", required=True)
    ld.add_argument("--workers", type=int, default=16)
    ld.add_argument("--seconds", type=float, default=900)
    a = p.parse_args(argv)
    match a.mode:
        case "serve":
            serve(a.port, a.burn_ms)
        case "crash":
            crash(a.after, a.code)
        case "oom":
            oom(a.mib)
        case "load":
            load(a.url, a.workers, a.seconds)


if __name__ == "__main__":
    main()
