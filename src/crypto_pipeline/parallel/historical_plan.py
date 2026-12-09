"""Plan exact, finite five-minute recovery pages from a read-only canonical snapshot."""
from dataclasses import asdict, dataclass
from functools import cached_property
from pathlib import Path
import re
from urllib.parse import urlencode

from ..gaps import GRACE, STREAMS
from .manifest import Roster, digest, packed, specification
from .manifest_readback import readonly
from .model import STEP, Task
from .writer import strict_json

PAGE_BYTES = 196608
BATCH_PAGES = 8
BATCH_BYTES = 64 * 1024**2
TOTAL_BYTES = 1024**3
FREE_RESERVE = 4 * 1024**3
MAX_PAGES = 512
RETENTION = 30 * 86400000


@dataclass(frozen=True, order=True)
class Stream:
    symbol: str
    dataset: str
    start: int   # Inclusive first possible bucket end.
    stop: int    # Exclusive bucket end.
    monitoring_start: int
    metadata_source: int
    specification_hash: str


@dataclass(frozen=True)
class Page:
    symbol: str
    dataset: str
    first: int
    count: int

    @property
    def task(self):
        if type(self.count) is not int or not 1 <= self.count <= 499:
            raise ValueError("Page must contain 1 to 499 expected keys")
        return Task(self.symbol, self.dataset,
                    tuple(range(self.first, self.first + self.count * STEP, STEP)), "recovery")

    @property
    def path(self):
        candle = self.dataset == "klines"
        query = {"symbol": self.symbol, "interval" if candle else "period": "5m",
                 "startTime": self.first - (STEP if candle else 0),
                 "endTime": self.first + (self.count - 1) * STEP - int(candle), "limit": self.count}
        endpoint = "/fapi/v1/klines" if candle else "/futures/data/openInterestHist"
        return endpoint + "?" + urlencode(query)


def registration(db, roster, symbol, dataset):
    member = next((m for m in roster.entries if m.symbol == symbol), None)
    if member is None or dataset not in STREAMS:
        raise ValueError("Unknown native stream")
    row = db.execute("""SELECT c.exchange_id,c.base_asset_id,c.quote_asset_id,c.margin_asset_id,
        c.contract_type,c.status,c.price_tick,c.quantity_step,c.contract_size,c.underlying_multiplier,
        c.specification_json,c.source_id,m.sha256,w.start_ms FROM contracts c
        JOIN metadata_sources m ON m.id=c.source_id JOIN monitoring_windows w
        ON w.exchange=c.exchange_id AND w.symbol=c.symbol
        WHERE c.symbol=? AND w.dataset=? AND w.interval='5m'""", (symbol, dataset)).fetchone()
    if row is None:
        raise ValueError("Missing native registration or monitoring window")
    spec = specification(strict_json(row[10]))
    filters = {f["filterType"]: f for f in spec["filters"]}
    expected = (roster.venue, *(roster.venue + ":" + v for v in (member.base, member.quote, member.margin)),
                "PERPETUAL", "TRADING", filters["PRICE_FILTER"]["tickSize"],
                filters["LOT_SIZE"]["stepSize"], spec["contractSize"], None)
    if tuple(row[:10]) != expected or packed(spec) != member.specification_json:
        raise ValueError("Native contract registration changed")
    return row[13], row[11], digest([spec, row[12]])


@dataclass(frozen=True)
class Grant:
    token: str
    environment: str
    as_of: int
    opens: int
    expires: int
    source: str
    streams: tuple
    pages: tuple

    def __post_init__(self):
        if (not re.fullmatch(r"range-[a-z0-9-]{3,48}", self.token)
                or self.environment not in ("isolated-loopback", "production")
                or not re.fullmatch(r"[a-f0-9]{64}", self.source)
                or not all(type(n) is int for n in (self.as_of, self.opens, self.expires))
                or not 0 < self.as_of <= self.opens < self.expires <= self.opens + 86400000):
            raise ValueError("Invalid finite grant identity, origin or admission window")
        if not 1 <= len(self.streams) <= 40 or len(self.pages) > MAX_PAGES:
            raise ValueError("Grant exceeds stream or page bounds")
        registered = {(s.symbol, s.dataset):s for s in self.streams}
        if len(registered) != len(self.streams):
            raise ValueError("Duplicate stream in grant")
        native = {m.symbol: m for m in self.roster.entries}
        for s in self.streams:
            if (s.symbol not in native or s.dataset not in GRACE or s.dataset not in STREAMS
                    or not all(type(v) is int and v > 0 and v % STEP == 0
                               for v in (s.start, s.stop, s.monitoring_start))
                    or s.start >= s.stop or s.stop - s.start > 60 * 86400000
                    or s.stop - STEP > self.as_of - GRACE[s.dataset]
                    or not re.fullmatch(r"[0-9a-f]{64}", s.specification_hash)):
                raise ValueError("Unsupported historical stream or maturity")
        last = {}
        for page in self.pages:
            task = page.task
            key = (page.symbol, page.dataset)
            s = registered.get(key)
            if (s is None or page.first < max(s.start, s.monitoring_start)
                    or task.targets[-1] >= s.stop or page.first <= last.get(key, 0)):
                raise ValueError("Overlapping, unordered or unmonitored targets")
            member = native[page.symbol]
            if ((member.listed and page.first - STEP < member.listed) or
                    (member.delivery and task.targets[-1] >= member.delivery)):
                raise ValueError("Period outside native contract lifetime")
            last[key] = task.targets[-1]

    @cached_property
    def roster(self):
        return Roster.reviewed(20)

    @cached_property
    def routes(self):
        return {p.task: p.path for p in self.pages}

    def route(self, task):
        try:
            return self.routes[task]
        except KeyError as error:
            raise ValueError("Request outside sealed range") from error

    @property
    def window_seal(self):
        """Request the transport’s pre-connect admission check as well as its wire-start check."""
        return self.seal

    @cached_property
    def document(self):
        return {**asdict(self), "format": "historical-range/1", "manifest": self.roster.file_hash,
                "routes":[p.path for p in self.pages],
                "interval_ms":STEP, "target_encoding":"first inclusive + count consecutive bucket ends",
                "budgets":{"physical_gets": len(self.pages), "metadata": 0, "retries": 0,
                           "weight":sum(p.task.weight for p in self.pages),
                           "oi_gets":sum(p.dataset == "oi" for p in self.pages),
                           "page_bytes":PAGE_BYTES, "total_entity_bytes":len(self.pages) * PAGE_BYTES,
                           "batch_pages":BATCH_PAGES, "batch_growth":BATCH_BYTES,
                           "aggregate_growth":TOTAL_BYTES, "free_reserve":FREE_RESERVE}}

    @cached_property
    def seal(self):
        return digest(self.document)

    @classmethod
    def load(cls, blob, seal):
        if len(blob) > 2_000_000:
            raise ValueError("Oversized plan")
        data = strict_json(blob)
        grant = cls(**{k: data[k] for k in ("token", "environment", "as_of", "opens", "expires", "source")},
                    streams=tuple(Stream(**s) for s in data["streams"]),
                    pages=tuple(Page(**p) for p in data["pages"]))
        if grant.seal != seal or packed(grant.document) != packed(data):
            raise ValueError("Range seal or budget mismatch")
        return grant


def plan(db_path, ranges, *, token, source, as_of, opens, expires, size=499,
         environment="isolated-loopback"):
    """A range is (symbol, dataset, inclusive start, exclusive end) in UTC epoch ms."""
    if type(size) is not int or not 1 <= size <= 499 or not 1 <= len(ranges) <= 40:
        raise ValueError("Invalid page size or number of requested streams")
    from contextlib import closing
    roster = Roster.reviewed(20)
    streams, pages = [], []
    with closing(readonly(Path(db_path))) as db:
        db.execute("BEGIN")
        for symbol, dataset, start, stop in sorted(ranges):
            first, source_id, spec = registration(db, roster, symbol, dataset)
            stream = Stream(symbol, dataset, start, stop, first, source_id, spec)
            streams.append(stream)
            # Validate the bounds before iterating even when the window has no missing keys.
            Grant(token, environment, as_of, opens, expires, source, (stream,), ())
            rows = db.execute(f"SELECT bucket_end_ms FROM {STREAMS[dataset]} "
                              "WHERE symbol=? AND bucket_end_ms>=? AND bucket_end_ms<?",
                              (symbol, max(start, first), stop))
            present = {row[0] for row in rows}
            group = []
            for end in range(max(start, first), stop, STEP):
                if group and (end in present or len(group) == size):
                    pages.append(Page(symbol, dataset, group[0], len(group)))
                    group = []
                if end not in present:
                    group.append(end)
            if group:
                pages.append(Page(symbol, dataset, group[0], len(group)))
    pages.sort(key=lambda p:(p.dataset != "oi", p.first, p.symbol))
    return Grant(token, environment, as_of, opens, expires, source, tuple(streams), tuple(pages))
