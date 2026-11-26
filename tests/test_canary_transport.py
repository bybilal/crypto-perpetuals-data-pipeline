"""Real loopback HTTP faults through the single-attempt adapter and durable dispatch path."""

from contextlib import closing, contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import plistlib
import socket
import socketserver
import sqlite3
import struct
import threading
import time
from urllib.parse import urlsplit, parse_qs

import pytest
from crypto_pipeline import access_breaker
from crypto_pipeline.locking import pipeline_lock
from crypto_pipeline.parallel import journal as j, one_slot as slot
from crypto_pipeline.parallel.http_adapter import Transport, MARKET_CAP, SYMBOLS
from crypto_pipeline.parallel.engine import run, repair
from crypto_pipeline.parallel.model import Instrument
from phase2_fixture import setup, values, FOCUS, STEP

NATIVE = socket.socket.connect
PIN = "a" * 40
T = FOCUS + 60000
KEY = "fixture-canary-01"
REGISTRY = tuple(Instrument(s, s.removesuffix("USDT"), "USDT", 0) for s in SYMBOLS)


@pytest.fixture
def local_only(monkeypatch):
    def connect(sock, address):
        if sock.family != socket.AF_INET or address[0] != "127.0.0.1":
            raise AssertionError("only literal IPv4 loopback is permitted")
        return NATIVE(sock, address)

    monkeypatch.setenv("ENGINE_LAB_LOOPBACK", "1")
    monkeypatch.setattr(socket.socket, "connect", connect)


def metadata():
    return {
        "symbols": [
            dict(
                symbol=s,
                baseAsset=s.removesuffix("USDT"),
                quoteAsset="USDT",
                marginAsset="USDT",
                status="TRADING",
                contractType="PERPETUAL",
                filters=[
                    {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                    {"filterType": "LOT_SIZE", "stepSize": "1", "minQty": "1"},
                ],
            )
            for s in SYMBOLS
        ]
    }


@contextmanager
def server(case, *, selected=None):
    seen = []

    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            line = self.rfile.readline(4096)
            if not line:
                return
            path = line.split()[1].decode()
            while self.rfile.readline(4096) not in (b"\r\n", b""):
                pass
            seen.append(path)
            u = urlsplit(path)
            q = parse_qs(u.query)
            sym = q.get("symbol", ["exchange"])[0]
            ds = (
                "metadata"
                if "exchangeInfo" in u.path
                else "klines"
                if "klines" in u.path
                else "oi"
            )
            mode = case if selected is None or selected == (sym, ds) else "fixed"
            target = next(
                t for t in slot.targets(T) if (t.symbol, t.dataset) == (sym, ds)
            )
            obj = (
                metadata()
                if ds == "metadata"
                else [values(sym, ds, k) for k in target.targets]
            )
            if q.get("limit") == ["1"]:
                obj = [obj[-1]]
            if mode == "omitted":
                obj = obj[:-1]
            if mode == "bad_status200":
                obj = {"code": -42}
            if mode == "wrong_symbol":
                obj[0]["symbol"] = "WRONG"
            if mode == "wrong_period":
                obj[0]["timestamp"] -= STEP
            b = b"notJSON" if mode == "bad_json" else json.dumps(obj).encode()
            length = len(b) + int(mode == "short")
            h = f"Content-Length: {length}\r\n"
            status = 200
            if mode in ("chunked", "incomplete_chunk", "missing_trailer"):
                h = "Transfer-Encoding: chunked\r\n"
                b = (
                    f"{len(b):x}\r\n".encode()
                    + b
                    + b"\r\n"
                    + (
                        b"0\r\n\r\n"
                        if mode == "chunked"
                        else b"0\r\n"
                        if mode == "missing_trailer"
                        else b""
                    )
                )
            if mode == "close":
                h = "Connection: close\r\n"
            if mode == "encoding":
                h += "Content-Encoding: gzip\r\n"
            if mode == "ambiguous":
                h += "Transfer-Encoding: chunked\r\n"
            if mode == "duplicate_length":
                h += h
            if mode == "too_large":
                h = f"Content-Length: {MARKET_CAP + 1}\r\n"
            if mode == "stream_limit":
                h = "Connection: close\r\n"
                b = b" " * (MARKET_CAP + 512)
            if mode in ("451", "429", "redirect"):
                status = 302 if mode == "redirect" else int(mode)
                h = "Location: /second\r\nContent-Encoding: bogus\r\n"
            try:
                self.wfile.write(f"HTTP/1.1 {status} Reply\r\n{h}\r\n".encode())
                if mode == "reset":
                    self.request.setsockopt(
                        socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                    )
                elif mode == "trickle":
                    for v in b:
                        self.wfile.write(bytes((v,)))
                        time.sleep(0.015)
                else:
                    self.wfile.write(b)
            except OSError:
                pass

    class Local(socketserver.ThreadingTCPServer):
        daemon_threads = True
        allow_reuse_address = True

    with Local(("127.0.0.1", 0), Handler) as s:
        th = threading.Thread(
            target=s.serve_forever, kwargs={"poll_interval": 0.015}, daemon=True
        )
        th.start()
        try:
            yield s.server_address[1], seen
        finally:
            s.shutdown()
            th.join(1)


@pytest.mark.parametrize(
    "case",
    [
        "fixed",
        "chunked",
        "close",
        "short",
        "reset",
        "incomplete_chunk",
        "missing_trailer",
        "encoding",
        "ambiguous",
        "duplicate_length",
        "too_large",
        "stream_limit",
        "bad_json",
        "bad_status200",
        "wrong_symbol",
        "wrong_period",
        "trickle",
        "451",
        "429",
        "redirect",
    ],
)
def test_actual_http_through_writer(tmp_path, local_only, case):
    from dataclasses import replace

    records = []
    task = slot.targets(T)[0]
    with server(case) as (port, seen):
        client = Transport(lambda aid, kind, **d: records.append((kind, d)), port)
        ctx = setup(
            tmp_path,
            feed=client,
            limits=replace(slot.LIMITS, io_seconds=0.16 if case == "trickle" else 3),
            instruments=REGISTRY,
        )
        start = time.monotonic()
        result = run(ctx, "http-fault", [task])
        assert len(seen) == 1 and sum(e[0] == "http_start" for e in records) == 1
        if case == "trickle":
            assert time.monotonic() - start < 1.3
    with j.connection(ctx.db) as c:
        n = c.execute("SELECT count(*) FROM oi_observations").fetchone()[0]
        assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    valid = case in ("fixed", "chunked", "close")
    assert n == (25 if valid else 0)
    dirs = [p for p in (ctx.raw / "v2").iterdir() if not p.name.startswith(".")]
    assert len(dirs) == int(valid)
    if valid:
        receipt = json.loads((dirs[0] / "receipt.json").read_text())
        assert (
            receipt["sha256"]
            == hashlib.sha256((dirs[0] / "body.json").read_bytes()).hexdigest()
        )
        assert (
            receipt["transport"]["verified"] == "complete"
            and result["status"] == "complete"
        )
    assert access_breaker.read(ctx.breaker)["suspended"] == (case in ("451", "429"))
    detail = next(d for k, d in records if k == "http_account")
    assert (
        detail["entity_bytes"] <= MARKET_CAP
        and detail["decoded_bytes"] == detail["entity_bytes"]
    )
    if case == "stream_limit":
        assert detail["entity_bytes"] == MARKET_CAP
    if case in ("451", "429", "redirect", "too_large"):
        assert detail["entity_bytes"] == 0


def prepare(root):
    ctx = setup(root, limits=slot.LIMITS, instruments=REGISTRY)
    slot.marker(root).touch()
    prior = dict(
        version=1,
        suspended=True,
        first_detected_at="2026-11-01T00:00:00Z",
        first_run_id="historical",
        http_status=451,
    )
    access_breaker.save(prior, ctx.breaker)
    backup = root / "backup.sqlite3"
    with (
        closing(sqlite3.connect(ctx.db)) as src,
        closing(sqlite3.connect(backup)) as dst,
    ):
        src.backup(dst)
    kwargs = dict(environment="lab", now=lambda: T - 60000)
    assert slot.arm(root, KEY, T, PIN, backup, **kwargs) == "armed"
    assert slot.arm(root, KEY, T, PIN, backup, **kwargs) == "armed"
    with pytest.raises(ValueError, match="conflicting"):
        slot.arm(root, KEY, T + STEP, PIN, backup, **kwargs)
    with server("fixed") as (port, seen):
        assert (
            slot.precheck(
                root, KEY, PIN, environment="lab", loopback=port, now=lambda: T - 30000
            )["status"]
            == "passed"
        )
        with pytest.raises(ValueError, match="already claimed"):
            slot.precheck(
                root, KEY, PIN, environment="lab", loopback=port, now=lambda: T - 30000
            )
        assert len(seen) == 1 and "limit=1" in seen[0]
    return ctx, backup, prior


@pytest.mark.parametrize(
    "case",
    [
        "fixed",
        "omitted",
        "451",
        "warm",
        "expired",
        "restart",
        "restoration_failure",
        "lock",
        "withheld",
        "disk",
        "future",
    ],
)
def test_durable_one_shot(tmp_path, local_only, case, monkeypatch):
    ctx, backup, prior = prepare(tmp_path)
    if case != "withheld":
        access_breaker.save(
            {**prior, "suspended": False, "cleared_run_id": "test-only"}, ctx.breaker
        )
    with server(case, selected=(SYMBOLS[0], "oi")) as (port, seen):

        def launch(**kw):
            return slot.dispatch(
                tmp_path,
                KEY,
                PIN,
                environment="lab",
                loopback=port,
                now=lambda: T,
                **kw,
            )

        if case == "restart":

            def interrupt(*a):
                raise SystemExit(21)

            with pytest.raises(SystemExit):
                launch(hook=interrupt)
            assert launch()["previous"] == "claimed"
        elif case == "expired":
            r = slot.dispatch(
                tmp_path,
                KEY,
                PIN,
                environment="lab",
                loopback=port,
                now=lambda: T + 20000,
            )
            assert r["status"] == "expired" and launch()["status"] == "no_dispatch"
        elif case == "future":
            assert (
                slot.dispatch(
                    tmp_path,
                    KEY,
                    PIN,
                    environment="lab",
                    loopback=port,
                    now=lambda: T - 1,
                )["status"]
                == "early_no_dispatch"
            )
        elif case == "withheld":
            assert launch()["status"] == "withheld"
        elif case == "lock":
            with pipeline_lock(ctx.db):
                assert launch()["reason"] == "collector lock busy"
            assert launch()["status"] == "no_dispatch"
        elif case == "restoration_failure":
            slot.marker(tmp_path).unlink()
            with pytest.raises(RuntimeError, match="marker"):
                slot.restore(tmp_path, KEY)
            slot.marker(tmp_path).touch()
            assert launch()["status"] == "no_dispatch"
        elif case == "disk":
            monkeypatch.setattr(slot, "available", lambda root: slot.RESERVE)
            assert launch() == {"status": "withheld", "reason": "disk floor"}
        else:
            if case == "warm":
                from dataclasses import replace
                from crypto_pipeline.parallel.model import Reply
                from io import BytesIO

                seed = replace(
                    ctx,
                    transport=lambda t, d, a: Reply(
                        t.symbol, t.dataset, BytesIO(json.dumps(metadata()).encode())
                    ),
                )
                assert (
                    run(seed, "prior-metadata", [slot.targets(T)[-1]])["status"]
                    == "complete"
                )
            r = launch()
            if case in ("fixed", "warm"):
                assert (
                    r["outcome"] == "success"
                    and r["target_members"] == 100
                    and len(seen) == (4 if case == "warm" else 5)
                )
            if case == "omitted":
                assert r["outcome"] == "safe_partial" and r["target_members"] == 99
            if case == "451":
                assert access_breaker.read(ctx.breaker)["first_run_id"] == KEY
            assert launch()["status"] == "no_dispatch"
        count = len(seen)
        final = slot.restore(tmp_path, KEY)
        assert final["suspended"] and slot.marker(tmp_path).is_file()
        assert final["first_run_id"] == (KEY if case == "451" else "historical")
        assert launch()["status"] == "no_dispatch" and len(seen) == count
        if case not in ("fixed", "warm", "omitted", "451"):
            assert count == 0
    plist = plistlib.loads(slot.launch_plist(tmp_path, KEY, T, PIN))
    assert (
        not plist["RunAtLoad"]
        and not plist["KeepAlive"]
        and plist["ProgramArguments"][-1] == PIN
    )
    with j.connection(ctx.db) as c:
        assert c.execute("PRAGMA foreign_key_check").fetchone() is None


def test_deployed_style_read_rejects_valid_json_prefix(local_only):
    # Standalone whole-body read uses the same stdlib HTTPResponse.read() as deployed urllib.
    with server("short") as (port, _):
        conn = http.client.HTTPConnection("127.0.0.1")
        conn.sock = socket.socket()
        conn.sock.connect(("127.0.0.1", port))
        try:
            from crypto_pipeline.parallel.http_adapter import url_path

            conn.request("GET", url_path(slot.targets(T)[0]))
            with pytest.raises(http.client.IncompleteRead):
                conn.getresponse().read()
        finally:
            conn.close()


@pytest.mark.parametrize("failure", ["partial_write", "body_fsync", "rename"])
def test_capture_disk_failure_cannot_publish(
    tmp_path, local_only, monkeypatch, failure
):
    import stat

    task = slot.targets(T)[0]
    with server("fixed") as (port, _):
        ctx = setup(
            tmp_path,
            feed=Transport(lambda *a, **k: None, port),
            limits=slot.LIMITS,
            instruments=REGISTRY,
        )
        if failure == "partial_write":
            original = Path.open

            class Partial:
                def __init__(self, f):
                    self.f = f

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    self.f.close()

                def write(self, b):
                    return self.f.write(b[:7])

            def opened(path, *a, **k):
                f = original(path, *a, **k)
                return Partial(f) if path.name == "body.json" and a == ("xb",) else f

            monkeypatch.setattr(Path, "open", opened)
        elif failure == "rename":
            original = Path.rename

            def renamed(p, d):
                if p.parent == ctx.raw / "v2":
                    raise OSError("simulated rename failure")
                return original(p, d)

            monkeypatch.setattr(Path, "rename", renamed)
        else:
            original = os.fsync
            fired = []

            def synced(fd):
                if (
                    not fired
                    and stat.S_ISREG(os.fstat(fd).st_mode)
                    and os.fstat(fd).st_size > 1000
                ):
                    fired.append(1)
                    raise OSError("simulated body fsync failure")
                return original(fd)

            monkeypatch.setattr(os, "fsync", synced)
        result = run(ctx, "disk-fault", [task])
        assert result["status"] == "pending_review"
        assert not [p for p in (ctx.raw / "v2").iterdir() if not p.name.startswith(".")]
        with j.connection(ctx.db) as c:
            assert c.execute("SELECT count(*) FROM oi_observations").fetchone()[0] == 0


def test_real_client_peer_and_repair_without_new_request(tmp_path, local_only):
    failed = []

    def hook(stage, task, aid):
        if stage == "before_ack" and not failed:
            failed.append(aid)
            raise OSError("missing acknowledgement")

    with server("fixed") as (port, seen):
        ctx = setup(
            tmp_path,
            feed=Transport(lambda *a, **k: None, port),
            limits=slot.LIMITS,
            instruments=REGISTRY,
            hook=hook,
        )
        run(ctx, "interrupted-peer", slot.targets(T)[:2])
        assert len(seen) == 2
        r = repair(ctx, "local-review", attempt=failed[0], limit=1, readback=True)
        assert (
            r["refetches"] == 0
            and len(seen) == 2
            and r["outcomes"][failed[0]] == "stored"
        )
        with j.connection(ctx.db) as c:
            assert c.execute("SELECT count(*) FROM raw_files").fetchone()[0] == 2


def test_os_exit_after_durable_claim(tmp_path, local_only):
    import subprocess
    import sys

    ctx, backup, prior = prepare(tmp_path)
    access_breaker.save(
        {**prior, "suspended": False, "cleared_run_id": "test"}, ctx.breaker
    )
    script = "from pathlib import Path; import os,sys; from crypto_pipeline.parallel.one_slot import dispatch; dispatch(Path(sys.argv[1]),sys.argv[2],sys.argv[3],environment='lab',loopback=1,now=lambda:int(sys.argv[4]),hook=lambda *args:os._exit(79))"
    r = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), KEY, PIN, str(T)], timeout=5
    )
    assert r.returncode == 79
    assert (
        slot.dispatch(tmp_path, KEY, PIN, environment="lab", loopback=1, now=lambda: T)[
            "previous"
        ]
        == "claimed"
    )
    slot.restore(tmp_path, KEY)
    with j.connection(slot.ledger(tmp_path)) as c:
        assert c.execute("SELECT state FROM slot").fetchone()[0] == "unresolved"
        assert c.execute("SELECT count(*) FROM wires").fetchone()[0] == 0


@pytest.mark.parametrize(
    "fault", ["451", "redirect", "bad_json", "bad_status200", "omitted"]
)
def test_failed_precheck_seals_attempt_and_preserves_stop(tmp_path, local_only, fault):
    ctx = setup(tmp_path, limits=slot.LIMITS, instruments=REGISTRY)
    slot.marker(tmp_path).touch()
    prior = dict(
        version=1,
        suspended=True,
        first_detected_at="fixture",
        first_run_id="prior",
        http_status=451,
    )
    access_breaker.save(prior, ctx.breaker)
    backup = tmp_path / "separate.sqlite3"
    with (
        closing(sqlite3.connect(ctx.db)) as src,
        closing(sqlite3.connect(backup)) as dst,
    ):
        src.backup(dst)
    slot.arm(tmp_path, KEY, T, PIN, backup, environment="lab", now=lambda: T - 60000)
    with server(fault) as (port, seen):
        r = slot.precheck(
            tmp_path, KEY, PIN, environment="lab", loopback=port, now=lambda: T - 30000
        )
        assert r["status"] == "failed" and len(seen) == 1 and r["physical_starts"] == 1
        with pytest.raises(ValueError, match="already claimed"):
            slot.precheck(
                tmp_path,
                KEY,
                PIN,
                environment="lab",
                loopback=port,
                now=lambda: T - 20000,
            )
        assert access_breaker.read(ctx.breaker) == prior
        assert (
            slot.dispatch(
                tmp_path, KEY, PIN, environment="lab", loopback=port, now=lambda: T
            )["status"]
            == "withheld"
        )
        assert len(seen) == 1


def test_overdue_is_review_only(tmp_path, local_only):
    ctx, backup, prior = prepare(tmp_path)
    with j.connection(slot.ledger(tmp_path), write=True) as c:
        c.execute("UPDATE slot SET state='claimed'")
    slot.overdue(tmp_path, KEY, T + 29999)
    with j.connection(slot.ledger(tmp_path)) as c:
        assert c.execute("SELECT state FROM slot").fetchone()[0] == "claimed"
    slot.overdue(tmp_path, KEY, T + 30000)
    with j.connection(slot.ledger(tmp_path)) as c:
        assert c.execute("SELECT state FROM slot").fetchone()[0] == "unresolved"


def test_readback_checks_actual_canonical_fields(tmp_path, local_only):
    task = slot.targets(T)[0]

    def tamper(stage, t, aid):
        if stage == "before_ack":
            with j.connection(ctx.db, write=True) as c:
                c.execute("UPDATE oi_observations SET oi_quantity='0'")

    with server("fixed") as (port, seen):
        ctx = setup(
            tmp_path,
            feed=Transport(lambda *a, **k: None, port),
            limits=slot.LIMITS,
            instruments=REGISTRY,
            hook=tamper,
        )
        run(ctx, "readback-control", [task])
        with j.connection(ctx.ops) as c:
            assert (
                c.execute("SELECT state FROM attempts").fetchone()[0]
                == "integrity_failed"
            )
        assert len(seen) == 1


def test_existing_engine_claim_without_worker_returns_for_review(tmp_path, local_only):
    from crypto_pipeline.parallel.engine import claim_handle

    ctx, backup, prior = prepare(tmp_path)
    access_breaker.save(
        {**prior, "suspended": False, "cleared_run_id": "fixture"}, ctx.breaker
    )
    with server("fixed") as (port, seen), claim_handle(ctx, KEY):
        result = slot.dispatch(
            tmp_path, KEY, PIN, environment="lab", loopback=port, now=lambda: T
        )
        assert result == {
            "outcome": "unresolved",
            "status": "active_claim",
            "dispatches": 0,
        }
        assert not seen
    assert slot.restore(tmp_path, KEY) == prior
