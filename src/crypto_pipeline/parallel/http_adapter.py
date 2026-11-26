"""Single-attempt HTTP adapter. Application bytes are identity encoded; no proxies or redirects."""

from dataclasses import dataclass
from functools import partial
import http.client
import queue
import socket
import ssl
import threading
import time
from urllib.parse import urlencode

from .model import Reply, STEP
from .writer import strict_json, validate
from ..storage.metadata import validate_specification

HOST = "fapi.binance.com"
SYMBOLS = ("BTCUSDT", "1000PEPEUSDT")
MARKET_CAP = 196608
META_CAP = 2097152


def url_path(task):
    if task.dataset == "metadata":
        return "/fapi/v1/exchangeInfo"
    if (
        task.symbol not in SYMBOLS
        or len(task.targets) != 25
        or task.targets[-1] - task.targets[0] != 24 * STEP
    ):
        raise ValueError("Only the sealed 25-member two-contract page is supported")
    candle = task.dataset == "klines"
    q = {
        "symbol": task.symbol,
        "interval" if candle else "period": "5m",
        "startTime": task.targets[0] - (STEP if candle else 0),
        "endTime": task.targets[-1] - (1 if candle else 0),
        "limit": 25,
    }
    return (
        ("/fapi/v1/klines" if candle else "/futures/data/openInterestHist")
        + "?"
        + urlencode(q)
    )


def left(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("whole HTTP deadline")
    return remaining


def resolve_once(deadline):
    """A delayed system resolver may finish later. Its thread cannot open a transport."""
    result = queue.Queue(maxsize=1)

    def resolve():
        try:
            result.put(socket.getaddrinfo(HOST, 443, type=socket.SOCK_STREAM)[0])
        except Exception as error:
            result.put(error)

    threading.Thread(target=resolve, daemon=True).start()
    try:
        address = result.get(timeout=left(deadline))
    except queue.Empty:
        raise TimeoutError("DNS deadline") from None
    if isinstance(address, Exception):
        raise ConnectionError("DNS failure") from address
    return address[0], address[4]


class FramedResponse(http.client.HTTPResponse):
    def _read_and_discard_trailer(self):
        # No trailers were negotiated. Require the final CRLF (stdlib accepts EOF here).
        if self.fp.readline(8193) != b"\r\n":
            raise http.client.IncompleteRead(b"")


class Body:
    def __init__(self, connection, sock, deadline, cap, account, scope=None):
        self.scope = scope
        self.connection = connection
        self.socket = sock
        self.deadline = deadline
        self.cap = cap
        self.account = account
        self.response = None
        self.count = 0
        self.frame = None
        self.finished = False
        self.closed = False
        self.staged = 0
        # shutdown also interrupts buffered header/chunk-line reads trickled across socket timeouts.
        self.timer = threading.Timer(left(deadline), self.interrupt)
        self.timer.daemon = True
        self.timer.start()

    def interrupt(self):
        try:
            self.socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def framing(self, headers):
        lengths = headers.get_all("Content-Length", [])
        tes = headers.get_all("Transfer-Encoding", [])
        ces = headers.get_all("Content-Encoding", [])
        if ces and [v.strip().lower() for v in ces] != ["identity"]:
            raise ConnectionError("unsupported content encoding")
        if (
            len(lengths) > 1
            or (lengths and tes)
            or tes
            and [v.strip().lower() for v in tes] != ["chunked"]
        ):
            raise ConnectionError("ambiguous HTTP framing")
        if lengths:
            n = lengths[0].strip()
            if not n.isascii() or not n.isdigit() or len(n) > 18 or int(n) > self.cap:
                raise ConnectionError("invalid or excessive declared length")
            self.frame = "fixed"
            self.declared = int(n)
        elif tes:
            self.frame = "chunked"
        elif self.response.will_close:
            self.frame = "close"
        else:
            raise ConnectionError("missing message boundary")

    def read(self, n):
        left(self.deadline)
        if self.finished:
            return b""
        if self.frame == "fixed" and self.count == self.declared:
            self.finished = True
            return b""
        if self.count >= self.cap:
            # A close- or chunk-delimited body at exactly the cap lacks proven EOF. No extra byte.
            raise ConnectionError("body cap reached without proven completion")
        try:
            chunk = self.response.read1(min(n, self.cap - self.count))
        except (OSError, http.client.HTTPException) as err:
            raise ConnectionError("incomplete HTTP entity") from err
        self.count += len(chunk)
        left(self.deadline)
        if not chunk:
            if self.frame == "fixed" and self.count != self.declared:
                raise ConnectionError("premature EOF")
            self.finished = True
        return chunk

    def qualify(self, ctx, task, receipt, path):
        if not self.finished or not receipt["complete"]:
            raise ConnectionError("incomplete response cannot be published")
        data = path.read_bytes()
        try:
            members, n = validate(task, receipt, data)
            if task.dataset == "metadata" and self.scope is not None:
                self.scope.roster.validate_metadata(strict_json(data)["symbols"])
            elif task.dataset == "metadata":
                selected = [
                    v
                    for v in strict_json(data)["symbols"]
                    if v.get("symbol") in SYMBOLS
                ]
                if sorted(v["symbol"] for v in selected) != sorted(SYMBOLS):
                    raise ValueError("missing or duplicate metadata identity")
                for v in selected:
                    validate_specification(v)
                    if (
                        v["baseAsset"] + v["quoteAsset"] != v["symbol"]
                        or v["quoteAsset"] != "USDT"
                        or v["contractType"] != "PERPETUAL"
                    ):
                        raise ValueError("unexpected native contract specification")
            elif n > len(task.targets) or any(
                row[3] not in ("valid", "duplicate_in_capture") for row in members
            ):
                raise ValueError("invalid or out-of-target page member")
        except (ValueError, KeyError, IndexError, TypeError, ArithmeticError) as err:
            if self.scope is not None:
                self.account("rejected_body", sha256=receipt["sha256"], bytes=len(data),
                             reason=str(err)[:180])
            raise ConnectionError("unusable response: " + str(err)) from err
        receipt["transport"] = {
            "framing": self.frame,
            "encoding": "identity",
            "entity_bytes": self.count,
            "decoded_bytes": len(data),
            "request_path": self.scope.route(task) if self.scope is not None else url_path(task),
            "verified": "complete",
        }
        if self.scope is not None:
            receipt["manifest"] = {"seal": self.scope.seal, "sha256": self.scope.roster.file_hash,
                                   "environment": getattr(self.scope, "environment", "isolated-loopback"), "venue": self.scope.roster.venue}
        self.account("body_validated", **receipt["transport"])

    def close(self):
        if self.closed:
            return
        self.closed = True
        self.timer.cancel()
        try:
            if self.response is not None:
                self.response.close()
            self.connection.close()
            self.socket.close()
        finally:
            self.account(
                "http_account",
                entity_bytes=self.count,
                decoded_bytes=self.count,
                staged_bytes=self.staged,
                framing=self.frame,
                complete=self.finished,
                encoding="identity",
                status=self.response.status if self.response else None,
            )


@dataclass(frozen=True)
class Transport:
    account: object
    loopback_port: int | None = None
    scope: object = None

    def __post_init__(self):
        if getattr(self.scope, "environment", None) == "production":
            raise ValueError("Production manifest requires the fixed TLS binding")
        if self.scope is not None and not (type(self.loopback_port) is int and 0 < self.loopback_port < 65536):
            raise ValueError("Manifest candidate requires a literal loopback peer")

    def __call__(self, task, deadline, aid):
        path = self.scope.route(task) if self.scope is not None else url_path(task)
        cap = META_CAP if task.dataset == "metadata" else MARKET_CAP
        return self.exchange(task.symbol, task.dataset, path, cap, deadline, aid)

    def check(self, deadline, aid):
        if self.scope is not None:
            raise ValueError("Expanded grants cannot issue a precheck")
        return self.exchange(
            "BTCUSDT",
            "oi",
            "/futures/data/openInterestHist?symbol=BTCUSDT&period=5m&limit=1",
            8192,
            deadline,
            aid,
        )

    def exchange(self, symbol, dataset, path, cap, deadline, aid):
        bounded = partial(self.account, aid)
        if self.scope is not None and hasattr(self.scope, "window_seal"):
            bounded("before_connect", path=path, cap=cap, host=HOST if self.loopback_port is None else "127.0.0.1")
        if self.loopback_port is None:
            ctx = ssl.create_default_context()
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            family, addr = resolve_once(deadline)
            host = HOST
        else:
            family, addr = socket.AF_INET, ("127.0.0.1", self.loopback_port)
            host = "127.0.0.1"
        sock = socket.socket(family, socket.SOCK_STREAM)
        conn = http.client.HTTPConnection(host)
        conn.auto_open = 0
        conn.response_class = FramedResponse
        body = None
        try:
            sock.settimeout(left(deadline))
            sock.connect(addr)
            if self.loopback_port is None:
                sock = ctx.wrap_socket(
                    sock, server_hostname=HOST, do_handshake_on_connect=False
                )
            body = Body(conn, sock, deadline, cap, bounded, self.scope)
            if self.loopback_port is None:
                sock.settimeout(left(deadline))
                sock.do_handshake()
            conn.sock = sock
            # The committed admission/physical-start receipt precedes the single possible request.
            # A crash between receipt and send is conservatively charged.
            bounded("http_start", path=path, cap=cap, host=host)
            left(deadline)
            conn.request(
                "GET",
                path,
                headers={
                    "Host": host,
                    "Accept-Encoding": "identity",
                    "Connection": "close",
                },
            )
            body.response = conn.getresponse()
            r = body.response
            if r.status == 200:
                left(deadline)
                body.framing(r.headers)
            # On an error, fetch trips the shared stop using status alone. No error body is consumed.
            return Reply(symbol, dataset, body, r.status, dict(r.getheaders()))
        except (OSError, http.client.HTTPException) as err:
            if body:
                body.close()
            else:
                sock.close()
            if time.monotonic() >= deadline:
                raise TimeoutError("HTTP deadline expired") from err
            raise ConnectionError(str(err)) from err
        except BaseException:
            if body:
                body.close()
            else:
                sock.close()
            raise
