"""Storage receipts for a single, locked collection operation on a shared volume."""
import ctypes
import errno
import fcntl
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import resource
import shutil
import stat
import sys
import time

VERSION = "owned-storage/1"
MAX_RECEIPT_FILE = 4 * 1024**2


class StorageStop(ValueError):
    def __init__(self, receipt):
        self.receipt = receipt
        super().__init__(receipt["reason"])


def free_bytes(root):
    return shutil.disk_usage(root).free


@lru_cache(maxsize=1)
def _mac_reader():
    # Darwin sys/resource.h, rusage_info_v4. Use this process only (no child counters).
    word = ctypes.c_uint64

    class Usage(ctypes.Structure):
        _fields_ = [("uuid", ctypes.c_ubyte * 16), ("through_disk_read", word * 17),
                    ("disk_written", word), ("qos_and_times", word * 9),
                    ("logical_written", word), ("remaining_fields", word * 7)]

    query = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pid_rusage
    query.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_void_p)
    query.restype = ctypes.c_int

    def read():
        usage = Usage()
        if query(os.getpid(), 4, ctypes.byref(usage)):
            raise OSError(ctypes.get_errno(), "proc_pid_rusage")
        return usage.logical_written, usage.disk_written
    return read


def process_writes():
    if sys.platform == "darwin":
        return _mac_reader()()
    if sys.platform.startswith("linux"):
        fields = dict(line.split(": ") for line in Path("/proc/self/io").read_text().splitlines())
        return int(fields["wchar"]), int(fields["write_bytes"])
    raise OSError(errno.ENOTSUP, "process write accounting unavailable")


def _line(record):
    return (json.dumps(record, separators=(",", ":"), sort_keys=True) + "\n").encode()


def receipt_path(root, key):
    if not re.fullmatch(r"[A-Za-z0-9-]{3,100}", key):
        raise ValueError("invalid storage operation identity")
    return root / "data/state" / ("storage-" + key + ".jsonl")


def _mark(files, key, path, device, *, directory=False):
    try:
        s = path.lstat()
    except FileNotFoundError:
        return
    allowed = stat.S_ISDIR if directory else stat.S_ISREG
    if not allowed(s.st_mode) or s.st_dev != device:
        raise ValueError("unexpected storage object: " + str(path))
    files[key] = [s.st_size, s.st_blocks * 512, s.st_ino]


def inventory(root, key, attempts, evidence):
    device = root.stat().st_dev
    state, raw = root / "data/state", root / "data/raw/v2"
    files = {}
    dirs = [root/"data", root/"data/db", state, root/"data/raw", raw, root/"logs"]
    for directory in dirs:
        _mark({}, "", directory, device, directory=True)
    for name in ("data/db/market_data.sqlite3", "data/state/dispatch.sqlite3", "data/state/one-slot.sqlite3"):
        for suffix in ("", "-wal", "-shm", "-journal"):
            _mark(files, name + suffix, root / (name + suffix), device)
    for name in ("binance-access.json", "binance-access.lock", "operator-paused", "writer.lock", "evidence-stop"):
        _mark(files, name, state/name, device)
    _mark(files, "meter", receipt_path(root, key), device)
    for pattern in (".access-*", "bound-restore-*.tmp"):
        for path in state.glob(pattern):
            _mark(files, path.name, path, device)
    breaker = state / "binance-access.json"
    clearance = json.loads(breaker.read_bytes()).get("cleared_run_id") if breaker.exists() else None
    for identity in {key, clearance} - {None}:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", identity):
            raise ValueError("invalid operation log identity")
        for ext in (".log", ".jsonl"):
            _mark(files, "logs/"+identity+ext, root/"logs"/(identity+ext), device)
    # A historical grant's aggregate footprint includes its per-batch receipt files.
    if key.startswith("range-"):
        for path in state.glob("storage-" + key + "-batch-*.jsonl"):
            _mark(files, "batch_meter/" + path.name, path, device)
    for aid in attempts:
        for basename in (aid, "."+aid):
            directory = raw/basename
            _mark(files, "raw/"+basename+"/", directory, device, directory=True)
            if not directory.exists():
                continue
            for path in directory.iterdir():
                _mark(files, "raw/"+basename+"/"+path.name, path, device)
    if evidence:
        directory, excluded = Path(evidence[0]), Path(evidence[1])
        _mark(files, "operation/", directory, device, directory=True)
        for path in directory.iterdir():
            if path != excluded:
                _mark(files, "operation/"+path.name, path, device)
    return files


def owned_growth(before, current):
    total = 0
    for key, (size, blocks, inode) in current.items():
        old_size, old_blocks, old_inode = before.get(key, (0, 0, inode))
        if key.endswith(".sqlite3") and old_inode != inode:
            raise ValueError("database identity changed: " + key)
        if inode != old_inode:
            old_size = old_blocks = 0
        total += max(0, size - old_size, blocks - old_blocks)
    if any(key.endswith(".sqlite3") and key not in current for key in before):
        raise ValueError("baseline database disappeared")
    return total


class Budget:
    """An append-only meter. Reopening a grant never resets its baseline, peak or fatal stop."""
    def __init__(self, root, key, header, rows, size, free):
        self.root, self.key, self.header = root, key, header
        self.path, self.size, self.free = receipt_path(root, key), size, free
        self.attempts = {r["attempt"] for r in rows if r.get("attempt")}
        self.last = rows[-1] if rows else {}
        try:
            self.counters = process_writes()
        except (OSError, ValueError, KeyError) as exc:
            raise StorageStop(dict(reason="accounting_uncertain", detail=str(exc))) from exc

    @classmethod
    def create(cls, root, key, reserve, cap, *, evidence=None, free=free_bytes):
        path = receipt_path(root, key)
        minimum = reserve + cap
        initial = free(root)
        if initial < minimum:
            raise StorageStop(dict(reason="below_global_reserve", free_bytes=initial, minimum_bytes=minimum))
        header = dict(policy=VERSION, root=str(root), key=key, minimum_bytes=minimum, cap=cap,
                      volume_start=initial, utc_ms=time.time_ns()//1000000, evidence=evidence,
                      files=inventory(root, key, (), evidence))
        content = _line(header)
        # Exclusive creation and directory sync preserve the original baseline across crashes.
        with path.open("xb") as out:
            os.fchmod(out.fileno(), 0o600)
            out.write(content)
            out.flush()
            os.fsync(out.fileno())
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return cls(root, key, header, [], len(content), free)

    @classmethod
    def open(cls, root, key, reserve, cap, *, free=free_bytes):
        path = receipt_path(root, key)
        try:
            if path.is_symlink() or path.stat().st_size > MAX_RECEIPT_FILE:
                raise ValueError("invalid storage receipt file")
            data = path.read_bytes()
            if not data.endswith(b"\n"):
                raise ValueError("partial storage receipt")
            header, *rows = [json.loads(line) for line in data.splitlines()]
            if (header["policy"], header["root"], header["key"], header["cap"], header["minimum_bytes"]) != (
                    VERSION, str(root), key, cap, reserve+cap):
                raise ValueError("storage grant binding differs")
            if not isinstance(header["files"], dict) or not isinstance(header["volume_start"], int):
                raise ValueError("invalid storage baseline")
            peak = 0
            for row in rows:
                if row["reason"] != "within_limits":
                    raise StorageStop(row)
                if (row["cap"] != cap or row["minimum_bytes"] != reserve + cap
                        or not isinstance(row["stage"], str) or not isinstance(row["utc_ms"], int)
                        or not 0 <= row["retained"] <= row["high_water"] < cap
                        or row["high_water"] < peak or row["free_bytes"] < reserve + cap):
                    raise ValueError("invalid storage receipt sequence")
                peak = row["high_water"]
            return cls(root, key, header, rows, len(data), free)
        except StorageStop:
            raise
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise StorageStop(dict(reason="accounting_uncertain", detail=str(exc))) from exc

    def _append(self, receipt):
        data = _line(receipt)
        flags = os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW
        with os.fdopen(os.open(self.path, flags), "ab", buffering=0) as out:
            fcntl.flock(out, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if os.fstat(out.fileno()).st_size != self.size or self.size+len(data) > MAX_RECEIPT_FILE:
                raise ValueError("storage evidence changed or exceeded its bound")
            if out.write(data) != len(data):
                raise OSError("incomplete storage receipt")
            os.fsync(out.fileno())
        self.size += len(data)

    def check(self, stage, *, attempt=None, reserve_bytes=0):
        if self.last.get("reason", "within_limits") != "within_limits":
            raise StorageStop(self.last)
        h = self.header
        rec = dict(stage=stage, utc_ms=time.time_ns()//1000000, minimum_bytes=h["minimum_bytes"],
                   cap=h["cap"], reason="within_limits")
        try:
            if type(reserve_bytes) is not int or reserve_bytes < 0:
                raise ValueError("invalid storage reservation")
            rec["next_entity_cap"] = reserve_bytes
            if attempt is not None:
                if not re.fullmatch(r"[0-9a-f]{32}", attempt) or attempt in self.attempts:
                    raise ValueError("invalid or duplicate capture reservation")
                for name in (attempt, "."+attempt):
                    if os.path.lexists(self.root/"data/raw/v2"/name):
                        raise ValueError("capture directory already exists")
                self.attempts.add(attempt)
                rec["attempt"] = attempt
            current = self.free(self.root)
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            rec.update(pid=os.getpid(), process_cpu_ns=time.process_time_ns(),
                       process_peak_rss_bytes=rss if sys.platform == "darwin" else rss * 1024)
            counters = process_writes()
            if any(new < old for old,new in zip(self.counters,counters)):
                raise ValueError("process write counter regressed")
            interval_writes = max(new-old for old,new in zip(self.counters,counters))
            retained = owned_growth(h["files"], inventory(self.root, self.key, self.attempts, h["evidence"]))
            # Charge churn between samples conservatively, even for unlinked temporary files.
            high = max(self.last.get("high_water", 0), retained,
                       self.last.get("retained", 0) + interval_writes)
            rec.update(free_bytes=current, retained=retained, interval_writes=interval_writes,
                       high_water=high, volume_delta=h["volume_start"]-current,
                       volume_signal=("unattributed_shared_volume_movement"
                                      if h["volume_start"]-current > retained else "none"))
            self.counters = counters
            if current < h["minimum_bytes"]:
                rec["reason"] = "below_global_reserve"
            elif high >= h["cap"]:
                rec["reason"] = "owned_budget_overrun"
            elif retained + reserve_bytes >= h["cap"]:
                rec["reason"] = "insufficient_owned_headroom"
        except (OSError, ValueError, TypeError, KeyError) as exc:
            rec.update(reason="accounting_uncertain", detail=str(exc))
        try:
            self._append(rec)
        except (OSError, ValueError) as exc:
            self.last = dict(rec, reason="accounting_uncertain", detail=str(exc))
            raise StorageStop(self.last) from exc
        self.last = rec
        if rec["reason"] != "within_limits":
            raise StorageStop(rec)
        return rec
