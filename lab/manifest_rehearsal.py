"""Offline test peer and explicit disposable enrolment for the manifest adapter."""

from contextlib import closing, contextmanager
import hashlib
import json
import socketserver
import sqlite3
import threading
import time
from pathlib import Path

from crypto_pipeline import access_breaker
from crypto_pipeline.cycle_migration import migrate
from crypto_pipeline.parallel import journal as j
from crypto_pipeline.parallel.manifest import METADATA, Roster, packed
from crypto_pipeline.parallel.model import STEP, utc_ms
from crypto_pipeline.storage.metadata import load_metadata
from crypto_pipeline.storage.migrations import apply_migrations

# Fixed simulated slot within the accepted November 22 UTC fixture day.
T = 1795305600000 + 12 * 3600000 + 60000


def encoded(v):
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode()


def seed(root, plan, metadata, *, warm, baseline=None):
    """Explicit lab-only registry setup. The actual dispatcher cannot enroll contracts."""
    import os
    outer = Path(os.environ["ENGINE_LAB_ROOT"]).resolve()
    if not root.resolve().is_relative_to(outer) or not (outer/".engine-lab").is_file():
        raise ValueError("Disposable lab root required")
    root.mkdir(parents=True, exist_ok=True)
    (root/".manifest-rehearsal").touch()
    raw = root/"data/raw"
    raw.mkdir(parents=True)
    db = root/"data/db/market_data.sqlite3"
    db.parent.mkdir(parents=True)
    with closing(sqlite3.connect(db)) as c:
        if baseline:
            with closing(sqlite3.connect(baseline.resolve().as_uri()+"?mode=ro", uri=True)) as source:
                source.backup(c)
        else:
            apply_migrations(c)
            migrate(c)
        c.execute("PRAGMA foreign_keys=ON")
        f = raw/"fixture-enrolment.json"
        f.write_bytes(metadata)
        now = utc_ms()
        with c:
            load_metadata(c, raw, root, paths=[f], symbols=tuple(m.symbol for m in plan.roster.entries),
                          retrieved_ms=now-1000 if warm else now-86400001)
            for m in plan.roster.entries:
                for ds in ("oi", "klines"):
                    c.execute("INSERT OR IGNORE INTO monitoring_windows VALUES('binance_usdm',?,?,'5m',?,NULL,NULL)",
                              (m.symbol, ds, plan.ends(ds)[0]))
    state = root/"data/state"
    state.mkdir(parents=True, exist_ok=True)
    if (state/"binance-access.json").exists():
        raise ValueError("Refusing to replace an existing access incident")
    access_breaker.save({"version":1, "suspended":False, "fixture":"literal-loopback-only"}, state/"binance-access.json")


class Replay:
    def __init__(self, plan):
        from phase2_fixture import values
        self.responses = {}
        self.origins = {}
        self.seen = []
        self.fault = None
        self.delay = 0
        native = [json.loads(m.specification_json) for m in Roster.reviewed(20).entries]
        metadata = packed({"symbols": native}).encode()
        self.metadata = metadata
        self.responses[plan.route(METADATA)] = (metadata, "exchange", "metadata")
        for task in plan.tasks[1:]:
            key = (task.symbol, task.dataset)
            records = [values(task.symbol, task.dataset, end) for end in task.targets]
            origin = {"source_class": "synthetic_test"}
            assert len(records) == 25
            data = encoded(records)
            self.responses[plan.route(task)] = (data, *key)
            self.origins[(*key, hashlib.sha256(data).hexdigest())] = origin


@contextmanager
def server(replay):
    """Serve only exact paths on an ephemeral literal-loopback port, without DNS."""
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            first = self.rfile.readline(4096)
            if not first:
                return
            verb, path, _ = first.decode().split()
            while self.rfile.readline(8192) not in (b"\r\n", b""):
                pass
            replay.seen.append(path)
            if verb != "GET" or path not in replay.responses:
                self.wfile.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                return
            data, symbol, ds = replay.responses[path]
            status, headers, payload = 200, {}, data
            if replay.fault:
                status, headers, payload = replay.fault(symbol, ds, data)
            if replay.delay:
                time.sleep(replay.delay)
            hdr = {"Content-Length":str(len(payload)), "Connection":"close", **headers}
            try:
                self.wfile.write((f"HTTP/1.1 {status} Response\r\n"+"".join(
                    f"{k}: {v}\r\n" for k, v in hdr.items())+"\r\n").encode()+payload)
            except (BrokenPipeError, ConnectionResetError):
                pass
    class Peer(socketserver.ThreadingTCPServer):
        daemon_threads = True
    with Peer(("127.0.0.1", 0), Handler) as peer:
        th = threading.Thread(target=lambda:peer.serve_forever(poll_interval=.01), daemon=True)
        th.start()
        try:
            yield peer.server_address[1]
        finally:
            peer.shutdown()
            th.join(2)
