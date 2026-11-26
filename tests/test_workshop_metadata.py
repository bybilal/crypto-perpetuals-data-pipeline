"""Qualify a shared exchange snapshot with a separate bounded reservation in an offline store."""

import json, os, sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from phase2_fixture import setup, Feed, Instrument, Limits, Task, DAY
from crypto_pipeline.parallel import journal as j
from crypto_pipeline.parallel.engine import run
from crypto_pipeline.cycle_collector import cached_metadata, METADATA_TTL_MS

pytestmark = pytest.mark.skipif(
    os.getenv("ENGINE_LAB_GUARDED") != "1", reason="Offline laboratory required"
)


def test_exchange_wide_cache_all_ten_and_ttl(tmp_path):
    template = json.loads((Path(__file__).parent / "fixtures/exchangeInfo.json").read_text())[
        "symbols"
    ][0]
    items = [dict(template, symbol=f"SIM-{i}", baseAsset=f"UNIT-{i}") for i in range(10)]
    # Include a large unconsumed exchange-level field comparable in size to the saved official response.
    feed = Feed(lambda t, a, rows: dict(symbols=items, fixture_padding="x" * 1189718))
    ctx = setup(
        tmp_path,
        feed=feed,
        instruments=tuple(
            Instrument(item["symbol"], item["baseAsset"], "USDT", DAY) for item in items
        ),
        limits=Limits(metadata_bytes=2 * 1024**2, ready_bytes=2 * 1024**2 + 2 * 192 * 1024),
    )
    task = Task("exchange", "metadata", (), "metadata")
    assert run(ctx, "one-exchange", [task])["tasks"] == {"stored": 1}
    assert (
        run(ctx, "all-ten-from-cache", [task])["tasks"] == {"cache_hit": 1} and len(feed.calls) == 1
    )
    with j.connection(ctx.db) as c:
        records = list(c.execute("select source_id from contracts"))
        assert len(records) == 10 and len({r[0] for r in records}) == 1
        source = c.execute("select retrieved_at_ms from metadata_sources").fetchone()[0]
        symbols = tuple(i.symbol for i in ctx.instruments)
        assert cached_metadata(
            c, ctx.raw, source + METADATA_TTL_MS - 1, project_root=ctx.root, symbols=symbols
        )
        assert not cached_metadata(
            c, ctx.raw, source + METADATA_TTL_MS, project_root=ctx.root, symbols=symbols
        )
        assert not cached_metadata(
            c, ctx.raw, source, project_root=ctx.root, symbols=(*symbols, "SIM-MISSING")
        )
    with j.connection(ctx.ops) as c:
        peak = json.loads(
            c.execute("select detail from events where kind='admitted'").fetchone()[0]
        )
        assert (
            peak["reserved_bytes"] == 2 * 1024**2 and ctx.limits.response_bytes("oi") == 192 * 1024
        )
    with pytest.raises(ValueError):
        Limits(metadata_bytes=2 * 1024**2, ready_bytes=768 * 1024)
