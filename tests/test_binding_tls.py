"""The production transport negotiates real TLS with an ephemeral local test peer."""

from contextlib import contextmanager
from dataclasses import replace
import json
import os
from pathlib import Path
import socket
import socketserver
import ssl
import sys
import threading
import time

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from binding_fixture import FIRST, LEGACY, TEST_PINS
from crypto_pipeline.parallel import http_adapter as http
from crypto_pipeline.parallel.binding_gates import BoundTransport
from crypto_pipeline.parallel.bound_window import Window
from test_canary_transport import local_only

pytestmark = pytest.mark.skipif(os.environ.get("ENGINE_LAB_GUARDED") != "1", reason="Requires scratch TLS credentials")


@contextmanager
def tls_peer(directory):
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(directory / "server.crt", directory / "server.key")
    names, requests = [], []
    server_context.set_servername_callback(lambda sock, name, ctx: names.append(name))
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            requests.append(self.rfile.readline().decode().strip())
            while self.rfile.readline(4096) not in (b"\r\n", b""):
                pass
            self.wfile.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]")
    class Peer(socketserver.TCPServer):
        def get_request(self):
            sock, address = super().get_request()
            try:
                return server_context.wrap_socket(sock, server_side=True), address
            except BaseException:
                sock.close()
                raise
    with Peer(("127.0.0.1", 0), Handler) as srv:
        thread = threading.Thread(target=lambda: srv.serve_forever(poll_interval=.01), daemon=True)
        thread.start()
        try:
            yield srv.server_address[1], names, requests
        finally:
            srv.shutdown()
            thread.join(2)


@pytest.mark.parametrize("decision", ["allow", "untrusted_certificate", "stop_before_resolve", "stop_before_get"])
def test_verified_tls_destination_and_physical_boundary(tmp_path, monkeypatch, local_only, decision):
    plan = Window("tls-test", FIRST, 1, *TEST_PINS, "production", LEGACY, "0" * 64, "test-approved", "test-policy")
    slot = plan.slot(FIRST)
    task = slot.tasks[1]
    directory = Path(os.environ["ENGINE_LAB_ROOT"]) / "tls"
    events = []
    def record(aid, kind, **detail):
        events.append((kind, detail))
        if (decision, kind) in (("stop_before_resolve", "before_connect"), ("stop_before_get", "http_start")):
            raise ValueError("injected admission stop")
    adapter = BoundTransport(record, None, slot)
    original_context = ssl.create_default_context
    if decision != "untrusted_certificate":
        monkeypatch.setattr(ssl, "create_default_context", lambda: original_context(cafile=str(directory / "server.crt")))
    with tls_peer(directory) as (port, names, requests):
        def resolve(deadline):
            events.append(("test_literal_resolution", {}))
            return socket.AF_INET, ("127.0.0.1", port)
        monkeypatch.setattr(http, "resolve_once", resolve)
        if decision == "allow":
            reply = adapter(task, time.monotonic() + 3, "test-attempt")
            data = reply.body.read(8)
            assert data == b"[]" and reply.body.read(1) == b""
            raw = tmp_path / "body"
            raw.write_bytes(data)
            receipt = dict(complete=True, symbol=task.symbol, dataset=task.dataset)
            reply.body.qualify(None, task, receipt, raw)
            reply.body.close()
            assert receipt["manifest"]["environment"] == "production"  # ephemeral transport test only
            assert names == [http.HOST] and requests == ["GET " + slot.route(task) + " HTTP/1.1"]
            assert dict(events)["http_start"]["host"] == http.HOST
        else:
            with pytest.raises((ValueError, ConnectionError)):
                adapter(task, time.monotonic() + 3, "test-attempt")
            assert requests == []
            if decision == "stop_before_resolve":
                assert names == [] and [k for k, v in events] == ["before_connect"]
            if decision == "untrusted_certificate":
                assert "http_start" not in dict(events)
    with pytest.raises(ValueError):
        adapter.check(time.monotonic()+3, "forbidden-precheck")
    with pytest.raises(ValueError):
        http.Transport(record, 12345, slot)
