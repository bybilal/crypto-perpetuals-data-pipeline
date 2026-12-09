"""Invocation and bounded transport contracts for the isolated Phase 2 candidate."""

from dataclasses import dataclass, field
from pathlib import Path
import os
import time
import re
import threading
from typing import Callable
from ..normalization import INTERVAL_MS as STEP


def utc_ms():
    return time.time_ns() // 1_000_000


@dataclass(frozen=True)
class Instrument:
    symbol: str
    native: str
    quote: str
    start: int

    def __post_init__(self):
        if (
            not re.fullmatch(r"[A-Z0-9-]{1,32}", self.symbol)
            or not self.native
            or not self.quote
            or self.start < 0
            or self.start % STEP
        ):
            raise ValueError("Invalid instrument specification or monitoring boundary")


@dataclass(frozen=True)
class Task:
    symbol: str
    dataset: str
    targets: tuple
    kind: str = "fresh"

    def __post_init__(self):
        if self.kind not in ("fresh", "recovery", "metadata") or self.dataset not in (
            "oi",
            "klines",
            "metadata",
        ):
            raise ValueError("Unsupported task type")
        if self.dataset == "metadata":
            if self.symbol != "exchange" or self.targets or self.kind != "metadata":
                raise ValueError("Metadata is exchange-wide")
        elif (
            not 1 <= len(self.targets) <= 499
            or any(type(v) is not int or v <= 0 or v % STEP for v in self.targets)
            or tuple(sorted(set(self.targets))) != self.targets
        ):
            raise ValueError("Expected ordered, unique, bounded UTC periods")
        elif self.targets[-1] - self.targets[0] >= 499 * STEP:
            raise ValueError("Request envelope exceeds one page")

    @property
    def weight(self):
        if self.dataset == "oi":
            return 0
        return 2 if self.targets and 1 + (self.targets[-1] - self.targets[0]) // STEP >= 100 else 1


@dataclass(frozen=True)
class Limits:
    workers: int = 2
    slots: int = 4
    body_bytes: int = 192 * 1024
    ready_bytes: int = 768 * 1024
    weight: int = 1800
    oi: int = 750
    reserve: int = 16
    attempts: int = 2
    io_seconds: float = 5
    admission_seconds: float = 240
    drain_seconds: float = 5
    task_seconds: float = 120
    retry_ms: int = 2000
    max_tasks: int = 4096
    metadata_bytes: int | None = None

    def response_bytes(self, dataset):
        if dataset == "metadata" and self.metadata_bytes is not None:
            return self.metadata_bytes
        return self.body_bytes

    def __post_init__(self):
        if (
            self.workers not in (1, 2)
            or not self.workers <= self.slots <= 32
            or not 128 <= self.body_bytes <= 4 * 1024**2
        ):
            raise ValueError("Invalid worker, slot or capture bound")
        if self.metadata_bytes is not None and not self.body_bytes <= self.metadata_bytes <= min(
            4 * 1024**2, self.ready_bytes
        ):
            raise ValueError("Metadata reservation must fit the aggregate and absolute body limits")
        if self.ready_bytes < self.body_bytes * self.workers or self.ready_bytes > 64 * 1024**2:
            raise ValueError("Invalid byte budget")
        if (
            not 0 <= self.reserve < min(self.oi, self.weight)
            or not 1 <= self.attempts <= 3
            or min(self.io_seconds, self.admission_seconds, self.drain_seconds, self.task_seconds)
            <= 0
            or not 1 <= self.max_tasks <= 4096
            or self.retry_ms < 0
        ):
            raise ValueError("Invalid time, task or rate budget")


@dataclass
class Reply:
    symbol: str
    dataset: str
    body: object  # Binary stream supporting read(n) and close(); transport honors deadline.
    status: int = 200
    headers: dict = field(default_factory=dict)
    replay_source: dict | None = None  # Local copy adapter supplies the indexed original receipt.


@dataclass(frozen=True)
class Context:
    root: Path
    instruments: tuple
    transport: Callable
    limits: Limits = field(default_factory=Limits)
    now: Callable = utc_ms
    quota_clock: Callable = utc_ms
    hook: Callable = lambda *args: None
    stop_signal: threading.Event = field(default_factory=threading.Event, compare=False)

    def __post_init__(self):
        root = Path(self.root).resolve()
        outer = Path(os.environ.get("ENGINE_LAB_ROOT", "/nonexistent-laboratory")).resolve()
        if (
            not (outer / ".engine-lab").is_file()
            or os.environ.get("ENGINE_LAB_GUARDED") != "1"
            or not root.is_relative_to(outer)
        ):
            raise ValueError("Explicit guarded Phase 2 laboratory root required")
        if (
            not self.instruments
            or len(self.instruments) > 80
            or len({i.symbol for i in self.instruments}) != len(self.instruments)
        ):
            raise ValueError("Expected 1–80 unique instruments")
        object.__setattr__(self, "root", root)

    @property
    def db(self):
        return self.root / "data/db/market_data.sqlite3"

    @property
    def ops(self):
        return self.root / "data/state/dispatch.sqlite3"

    @property
    def raw(self):
        return self.root / "data/raw"

    @property
    def breaker(self):
        return self.root / "data/state/binance-access.json"
