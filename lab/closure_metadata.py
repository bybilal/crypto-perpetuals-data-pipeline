"""Exercise cold-cache single flight using the full, previously indexed exchange response."""

from io import BytesIO
from pathlib import Path
import hashlib, json, threading
from phase2_fixture import setup, Instrument, Limits, Task, Reply, DAY
from crypto_pipeline.parallel.engine import run
from crypto_pipeline.parallel import journal as j


def experiment(root, body, symbols):
    ready, release = threading.Event(), threading.Event()
    starts = []

    def replay(task, deadline, aid):
        starts.append(aid)
        ready.set()
        if not release.wait(3):
            raise TimeoutError("Cold-cache test barrier")
        return Reply(task.symbol, task.dataset, BytesIO(body))

    ctx = setup(
        root,
        feed=replay,
        instruments=tuple(Instrument(s, base, "USDT", DAY) for s, base in symbols),
        limits=Limits(metadata_bytes=2 * 1024**2, ready_bytes=2 * 1024**2 + 384 * 1024),
    )
    page = Task("exchange", "metadata", (), "metadata")
    first = {}
    thread = threading.Thread(target=lambda: first.update(run(ctx, "cold-owner", [page])))
    thread.start()
    try:
        assert ready.wait(3)
        other = run(ctx, "cold-contender", [page])
    finally:
        release.set()
        thread.join(5)
    cache = run(ctx, "warm-cache", [page])
    assert first["tasks"] == {"stored": 1} and other["tasks"] == {"deferred_shared": 1}
    assert cache["tasks"] == {"cache_hit": 1} and len(starts) == 1
    with j.connection(ctx.db) as c:
        ids = [
            tuple(r) for r in c.execute("SELECT symbol,source_id FROM contracts ORDER BY symbol")
        ]
        assert len(ids) == 2 and len({i[1] for i in ids}) == 1
    with j.connection(ctx.ops) as c:
        reserved = json.loads(
            c.execute("SELECT detail FROM events WHERE kind='admitted'").fetchone()[0]
        )["reserved_bytes"]
        assert c.execute("SELECT count(*) FROM metadata_windows").fetchone()[0] == 1
    return dict(
        actual_body_bytes=len(body),
        sha256=hashlib.sha256(body).hexdigest(),
        source_members=ids,
        starts=len(starts),
        cold_competitor=other["tasks"],
        warm_cache=cache["tasks"],
        reserved_bytes=reserved,
    )
