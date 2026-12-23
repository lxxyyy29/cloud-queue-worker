#!/usr/bin/env python3
"""cloud-queue-worker: ops-pilot cloud test type 6 (message queue consumer).

Morphology differs from the earlier HTTP APIs: an HTTP front door only
enqueues/observes; the real work is asynchronous. A producer thread
enqueues a synthetic order job every 15s, a consumer thread claims jobs
from a durable SQLite-backed queue (visibility via status+available_at),
processes them with ack / retry-with-backoff / dead-letter semantics,
and exposes queue lag + DLQ metrics for OpsPilot to diagnose.

Fault mode: the job handler's downstream dependency "fails" for every
job, so jobs retry (max 3 attempts), land in the DLQ, queue lag grows,
worker tracebacks land in the logs, and /health reports 503 with the
consumer component DOWN -- while the HTTP API itself stays up. That
split (API healthy, consumer stalled) is the diagnostic point.

Endpoints:
  GET  /health /metrics /api/orders /api/queue   (open)
  POST /api/jobs                                  (X-Test-Token)
  POST /api/dlq/replay                            (X-Test-Token)
  GET  /fault/on /fault/off /logs                 (X-Test-Token)
"""
import hmac
import json
import os
import sqlite3
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SERVICE = "cloud-queue-worker"
PORT = int(os.environ.get("PORT", "8080"))
TOKEN = os.environ.get("TEST_TOKEN", "")
DB_PATH = os.environ.get("QUEUE_DB", "/opt/cloud-queue-worker/queue.db")
MAX_ATTEMPTS = 3
PRODUCE_INTERVAL = 15

started = time.time()
fault = threading.Event()
counters = {"req": 0, "err": 0, "processed": 0, "retried": 0, "dlq": 0, "enqueued": 0}
counter_lock = threading.Lock()
log_lock = threading.Lock()
log_lines = []


def inc(key, n=1):
    with counter_lock:
        counters[key] += n


def log(level, msg):
    line = json.dumps({"level": level, "msg": msg, "service": SERVICE,
                       "ts": int(time.time())}, ensure_ascii=False)
    with log_lock:
        log_lines.append(line)
        del log_lines[:-500]
    print(line, flush=True)


def log_raw(text):
    with log_lock:
        log_lines.append(text)
        del log_lines[:-500]
    print(text, flush=True)


def db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    with db() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS jobs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            kind TEXT NOT NULL, payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            available_at REAL NOT NULL,
            created_at REAL NOT NULL, updated_at REAL NOT NULL,
            last_error TEXT)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS processed_orders(
            job_id INTEGER PRIMARY KEY, item TEXT, amount REAL, processed_at REAL)""")
        # A restart requeues anything claimed but never acked (at-least-once).
        conn.execute("UPDATE jobs SET status='pending', available_at=? WHERE status='processing'",
                     (time.time(),))


def enqueue(kind, payload):
    now = time.time()
    with db() as conn:
        cur = conn.execute(
            "INSERT INTO jobs(kind,payload,available_at,created_at,updated_at) VALUES(?,?,?,?,?)",
            (kind, json.dumps(payload), now, now, now))
        job_id = cur.lastrowid
    inc("enqueued")
    log("info", f"enqueued job_id={job_id} kind={kind}")
    return job_id


def queue_stats():
    now = time.time()
    with db() as conn:
        rows = conn.execute("SELECT status, COUNT(*) c, MIN(created_at) oldest "
                            "FROM jobs GROUP BY status").fetchall()
    stats = {"pending": 0, "processing": 0, "done": 0, "dlq": 0, "lag_seconds": 0}
    for r in rows:
        stats[r["status"]] = r["c"]
        if r["status"] in ("pending", "processing") and r["oldest"]:
            stats["lag_seconds"] = max(stats["lag_seconds"], int(now - r["oldest"]))
    return stats


class DownstreamError(RuntimeError):
    pass


def handle_job(job):
    """The consumer's business handler. Fault mode breaks its downstream."""
    payload = json.loads(job["payload"])
    if fault.is_set():
        raise DownstreamError(
            "orders downstream connection pool exhausted (simulated) "
            f"job_id={job['id']} attempt={job['attempts'] + 1}")
    if payload.get("poison"):
        raise ValueError(f"poison message: unprocessable payload job_id={job['id']}")
    with db() as conn:
        conn.execute("INSERT OR REPLACE INTO processed_orders VALUES(?,?,?,?)",
                     (job["id"], payload.get("item", "demo-order"),
                      float(payload.get("amount", 19.99)), time.time()))


def consumer_loop():
    while True:
        try:
            now = time.time()
            with db() as conn:
                job = conn.execute(
                    "SELECT * FROM jobs WHERE status='pending' AND available_at<=? "
                    "ORDER BY id LIMIT 1", (now,)).fetchone()
                if job:
                    conn.execute("UPDATE jobs SET status='processing', updated_at=? WHERE id=?",
                                 (now, job["id"]))
            if not job:
                time.sleep(0.5)
                continue
            try:
                handle_job(job)
            except Exception as exc:  # retry with backoff, then DLQ
                attempts = job["attempts"] + 1
                log("error", f"consumer failed job_id={job['id']} attempt={attempts}/{MAX_ATTEMPTS}: {exc}")
                log_raw("consumer traceback:\n" + traceback.format_exc())
                if attempts >= MAX_ATTEMPTS:
                    with db() as conn:
                        conn.execute("UPDATE jobs SET status='dlq', attempts=?, last_error=?, updated_at=? WHERE id=?",
                                     (attempts, str(exc), time.time(), job["id"]))
                    inc("dlq")
                    log("error", f"job_id={job['id']} moved to DLQ after {attempts} attempts")
                else:
                    backoff = 2 ** attempts
                    with db() as conn:
                        conn.execute("UPDATE jobs SET status='pending', attempts=?, available_at=?, last_error=?, updated_at=? WHERE id=?",
                                     (attempts, time.time() + backoff, str(exc), time.time(), job["id"]))
                    inc("retried")
                    log("warn", f"job_id={job['id']} retry scheduled in {backoff}s")
                continue
            with db() as conn:
                conn.execute("UPDATE jobs SET status='done', updated_at=? WHERE id=?",
                             (time.time(), job["id"]))
            inc("processed")
            log("info", f"processed job_id={job['id']} kind={job['kind']}")
        except Exception:
            log_raw("consumer loop error:\n" + traceback.format_exc())
            time.sleep(1)


def producer_loop():
    seq = 0
    while True:
        seq += 1
        try:
            enqueue("order.created", {"item": f"demo-order-{seq}", "amount": 19.99})
        except Exception:
            log_raw("producer error:\n" + traceback.format_exc())
        time.sleep(PRODUCE_INTERVAL)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_json(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def send_text(self, code, body):
        data = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def authed(self):
        given = self.headers.get("X-Test-Token", "")
        return bool(TOKEN) and hmac.compare_digest(given, TOKEN)

    def require_token(self):
        if self.authed():
            return True
        inc("err")
        log("warn", f"unauthorized {self.path}")
        self.send_json(401, {"error": "unauthorized"})
        return False

    def do_GET(self):
        inc("req")
        path = self.path.split("?")[0]
        if path == "/health":
            stats = queue_stats()
            if fault.is_set():
                inc("err")
                log("error", f"health DOWN: consumer failing, queue_depth={stats['pending']} "
                             f"lag_seconds={stats['lag_seconds']} dlq={stats['dlq']}")
                self.send_json(503, {
                    "status": "DOWN", "service": SERVICE, "fault": True,
                    "uptime_seconds": int(time.time() - started),
                    "components": {
                        "api": {"status": "UP"},
                        "consumer": {"status": "DOWN",
                                     "detail": "downstream connection pool exhausted (simulated)"},
                        "queue": {"status": "DOWN", "depth": stats["pending"],
                                  "lag_seconds": stats["lag_seconds"], "dlq": stats["dlq"]},
                    }})
            else:
                self.send_json(200, {
                    "status": "ok", "service": SERVICE, "fault": False,
                    "uptime_seconds": int(time.time() - started),
                    "queue_depth": stats["pending"], "dlq": stats["dlq"]})
        elif path == "/metrics":
            stats = queue_stats()
            fault_val = 1 if fault.is_set() else 0
            self.send_text(200, f"""# HELP http_requests_total Total HTTP requests
# TYPE http_requests_total counter
http_requests_total {counters['req']}
# HELP http_errors_total Total HTTP errors
# TYPE http_errors_total counter
http_errors_total {counters['err']}
# HELP fault_enabled Simulated fault flag
# TYPE fault_enabled gauge
fault_enabled {fault_val}
# HELP queue_depth Jobs waiting to be consumed
# TYPE queue_depth gauge
queue_depth {stats['pending']}
# HELP consumer_lag_seconds Age of oldest unconsumed job
# TYPE consumer_lag_seconds gauge
consumer_lag_seconds {stats['lag_seconds']}
# HELP jobs_processed_total Jobs acked by consumer
# TYPE jobs_processed_total counter
jobs_processed_total {counters['processed']}
# HELP jobs_retried_total Job retry attempts
# TYPE jobs_retried_total counter
jobs_retried_total {counters['retried']}
# HELP dlq_depth Jobs in dead letter queue
# TYPE dlq_depth gauge
dlq_depth {stats['dlq']}
uptime_seconds {int(time.time() - started)}
up{{service="{SERVICE}",job="{SERVICE}"}} {0 if fault_val else 1}
""")
        elif path == "/api/orders":
            with db() as conn:
                rows = conn.execute("SELECT job_id,item,amount FROM processed_orders "
                                    "ORDER BY job_id DESC LIMIT 20").fetchall()
            self.send_json(200, {"orders": [dict(r) for r in rows], "service": SERVICE})
        elif path == "/api/queue":
            self.send_json(200, {"queue": queue_stats(), "service": SERVICE,
                                 "fault": fault.is_set()})
        elif path in ("/fault/on", "/fault/off"):
            if not self.require_token():
                return
            on = path == "/fault/on"
            fault.set() if on else fault.clear()
            if on:
                log("error", "fault injected: consumer downstream connection pool exhausted (simulated)")
                enqueue("order.created", {"item": "fault-probe-order", "amount": 9.99})
            else:
                log("info", "fault recovered: consumer downstream healthy")
            self.send_json(200, {"fault": on, "service": SERVICE})
        elif path == "/logs":
            if not self.require_token():
                return
            with log_lock:
                body = "\n".join(log_lines[-200:])
            self.send_text(200, body + ("\n" if body else ""))
        else:
            inc("err")
            self.send_json(404, {"error": "not found"})

    def do_POST(self):
        inc("req")
        path = self.path.split("?")[0]
        if path == "/api/jobs":
            if not self.require_token():
                return
            length = int(self.headers.get("Content-Length") or 0)
            try:
                body = json.loads(self.rfile.read(length) or b"{}")
            except (ValueError, OSError):
                body = {}
            job_id = enqueue(body.get("kind", "order.created"),
                             body.get("payload", {"item": "manual-order", "amount": 29.99}))
            self.send_json(202, {"job_id": job_id, "status": "queued", "service": SERVICE})
        elif path == "/api/dlq/replay":
            if not self.require_token():
                return
            with db() as conn:
                cur = conn.execute("UPDATE jobs SET status='pending', attempts=0, "
                                   "available_at=?, updated_at=? WHERE status='dlq'",
                                   (time.time(), time.time()))
                replayed = cur.rowcount
            log("info", f"DLQ replay: {replayed} job(s) requeued")
            self.send_json(200, {"replayed": replayed, "service": SERVICE})
        else:
            inc("err")
            self.send_json(404, {"error": "not found"})


if __name__ == "__main__":
    init_db()
    threading.Thread(target=consumer_loop, daemon=True, name="consumer").start()
    threading.Thread(target=producer_loop, daemon=True, name="producer").start()
    log("info", f"{SERVICE} listening on :{PORT} (consumer+producer threads running)")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
