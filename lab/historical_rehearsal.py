"""Literal-loopback historical peer. It serves only exact paths in its sealed synthetic plan."""
from contextlib import contextmanager
import hashlib
import json
import os
import socketserver
import threading
import time

from phase2_fixture import values


@contextmanager
def peer(grant, fault=None):
    if os.environ.get("ENGINE_LAB_GUARDED") != "1" or os.environ.get("ENGINE_LAB_LOOPBACK") != "1":
        raise ValueError("Guarded literal-loopback rehearsal required")
    tasks = {page.path: page for page in grant.pages}
    seen = []
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            line = self.rfile.readline(2048)
            if not line:
                return
            verb, path, _ = line.decode("ascii").split()
            while self.rfile.readline(4096) not in (b"\r\n", b""):
                pass
            page = tasks.get(path)
            if verb != "GET" or page is None:
                self.wfile.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                return
            rows = [values(page.symbol, page.dataset, end) for end in page.task.targets]
            status, framing, headers = 200, "fixed", {}
            if fault:
                status, framing, rows, headers = fault(page, rows)
            body = rows if isinstance(rows, bytes) else json.dumps(rows, separators=(",", ":")).encode()
            seen.append(dict(path=path, status=status, count=len(rows) if isinstance(rows, list) else None,
                             entity_bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
            if framing == "timeout":
                time.sleep(.1)
                return
            headers.update({"Connection": "close"})
            if framing.startswith("chunked"):
                headers["Transfer-Encoding"] = "chunked"
                wire = b"".join(hex(len(body[i:i + 2000]))[2:].encode() + b"\r\n" + body[i:i + 2000] + b"\r\n" for i in range(0, len(body), 2000))
                wire += b"0\r\n\r\n" if framing == "chunked" else b"0\r\n"
            else:
                headers["Content-Length"] = str(len(body) + (framing == "truncated"))
                wire = body
            head = "HTTP/1.1 " + str(status) + " Test\r\n" + "".join(k + ": " + v + "\r\n" for k, v in headers.items()) + "\r\n"
            try:
                self.wfile.write(head.encode() + wire)
            except (OSError, ConnectionError):
                pass
    class Peer(socketserver.ThreadingTCPServer):
        daemon_threads = True
    with Peer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=lambda:server.serve_forever(poll_interval=.01), daemon=True)
        thread.start()
        try:
            yield server.server_address[1], seen
        finally:
            server.shutdown()
            thread.join(2)
