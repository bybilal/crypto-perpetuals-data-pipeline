"""Immutable reviewed instrument specifications and exact five-minute slot membership."""

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlencode

from .model import STEP, Task
from .writer import strict_json
from ..storage.metadata import validate_specification

MANIFEST_SHA256 = "29cd8df2f75f0f58c871d50fdc922a1c85d54d003e8ce53968363f32b8511c4d"
SIZES = (2, 5, 10, 20)
FIELDS = (
    "symbol", "pair", "baseAsset", "quoteAsset", "marginAsset", "contractType", "status",
    "onboardDate", "deliveryDate", "pricePrecision", "quantityPrecision", "baseAssetPrecision",
    "quotePrecision", "contractSize", "filters",
)
METADATA = Task("exchange", "metadata", (), "metadata")


def packed(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(obj):
    return hashlib.sha256(packed(obj).encode()).hexdigest()


def specification(record):
    validate_specification(record)
    out = {key: record.get(key) for key in FIELDS}
    out["filters"] = sorted(out["filters"], key=lambda f: f["filterType"])
    return out


@dataclass(frozen=True)
class Native:
    symbol: str
    base: str
    quote: str
    margin: str
    listed: int | None
    delivery: int | None
    specification_json: str


@dataclass(frozen=True)
class Roster:
    version: str
    venue: str
    file_hash: str
    entries: tuple[Native, ...]

    @classmethod
    def reviewed(cls, count):
        if type(count) is not int or count not in SIZES:
            raise ValueError("Choose an approved 2, 5, 10 or 20 contract prefix")
        data = Path(__file__).with_name("manifest_v1.json").read_bytes()
        if hashlib.sha256(data).hexdigest() != MANIFEST_SHA256:
            raise ValueError("Reviewed manifest hash mismatch")
        doc = strict_json(data)
        entries = []
        for item in doc["instruments"][:count]:
            spec = item["native"]
            entries.append(Native(spec["symbol"], spec["baseAsset"], spec["quoteAsset"],
                                  spec["marginAsset"], spec["onboardDate"], spec["deliveryDate"],
                                  packed(specification(spec))))
        return cls(doc["version"], doc["venue"], MANIFEST_SHA256, tuple(entries))

    def validate_metadata(self, records):
        wanted = {m.symbol: m.specification_json for m in self.entries}
        selected = [r for r in records if isinstance(r, dict) and r.get("symbol") in wanted]
        if len(selected) != len(wanted) or {r["symbol"] for r in selected} != set(wanted):
            raise ValueError("Missing or duplicate native instrument")
        for r in selected:
            if packed(specification(r)) != wanted[r["symbol"]]:
                raise ValueError("Changed native specification: " + r["symbol"])


@dataclass(frozen=True)
class Slot:
    token: str
    utc_ms: int
    commit: str
    tree: str
    roster: Roster

    def __post_init__(self):
        if not re.fullmatch(r"manifest-v1-[a-zA-Z0-9-]{8,64}", self.token):
            raise ValueError("Distinct manifest-v1 token namespace required")
        if type(self.utc_ms) is not int or self.utc_ms <= 0 or self.utc_ms % STEP != 60_000:
            raise ValueError("Expected an exact UTC five-minute calendar slot plus one minute")
        if any(not re.fullmatch(r"[0-9a-f]{40}", h) for h in (self.commit, self.tree)):
            raise ValueError("Full Git commit and tree required")
        if self.roster != Roster.reviewed(len(self.roster.entries)):
            raise ValueError("Unapproved manifest or instrument order")
        for entry in self.roster.entries:
            for ds in ("oi", "klines"):
                ends = self.ends(ds)
                if ((entry.listed is not None and ends[0] - STEP < entry.listed)
                        or (entry.delivery is not None and ends[-1] >= entry.delivery)):
                    raise ValueError("Target page crosses recorded contract lifetime")

    def ends(self, dataset):
        grace = {"oi": 600_000, "klines": 60_000}[dataset]
        last = (self.utc_ms - grace) // STEP * STEP
        return tuple(range(last - 24 * STEP, last + STEP, STEP))

    @property
    def tasks(self):
        return (METADATA, *(Task(m.symbol, ds, self.ends(ds))
                            for m in self.roster.entries for ds in ("oi", "klines")))

    @property
    def document(self):
        return dict(format="manifest-slot/1", token=self.token, slot_ms=self.utc_ms,
                    commit=self.commit, tree=self.tree, venue=self.roster.venue,
                    manifest_version=self.roster.version, manifest_sha256=self.roster.file_hash,
                    symbols=[m.symbol for m in self.roster.entries],
                    targets={ds: self.ends(ds) for ds in ("oi", "klines")},
                    endpoints=["/futures/data/openInterestHist", "/fapi/v1/klines", "/fapi/v1/exchangeInfo"],
                    interval="5m", budgets=self.budgets)

    @property
    def budgets(self):
        n = len(self.roster.entries)
        return dict(market_calls=2*n, metadata_calls=1, physical_attempts=1, fetch_workers=1,
                    writer_workers=1, slots=2, market_bytes=196608, metadata_bytes=2097152,
                    collection_bytes=2*n*196608+2097152, precheck_calls=0, deadline_seconds=3,
                    admission_seconds=135, drain_until_seconds=150, inspect_seconds=165,
                    incremental_disk_bytes=64*1024**2, free_reserve_bytes=4*1024**3)

    @property
    def seal(self):
        return digest(self.document)

    def route(self, task):
        if task == METADATA:
            return "/fapi/v1/exchangeInfo"
        if task not in self.tasks:
            raise ValueError("Page, dataset or contract outside sealed plan")
        candle = task.dataset == "klines"
        query = {"symbol": task.symbol, "interval" if candle else "period": "5m",
                 "startTime": task.targets[0] - (STEP if candle else 0),
                 "endTime": task.targets[-1] - (1 if candle else 0), "limit": 25}
        endpoint = "/fapi/v1/klines" if candle else "/futures/data/openInterestHist"
        return endpoint + "?" + urlencode(query)
