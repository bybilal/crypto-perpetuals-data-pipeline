"""Exercise the fleet binding and immutable API using generated data and a literal-loopback peer."""
import json
import os
from pathlib import Path

from fastapi.testclient import TestClient

from binding_fixture import FIRST, fixture_clear, peer_for, predecessor, server, window
from crypto_pipeline.parallel import binding_gates, manifest_slot, production_binding
from crypto_pipeline.parallel.manifest_readback import read_api


def main():
    if os.environ.get("ENGINE_LAB_GUARDED") != "1":
        raise SystemExit("Run python scripts/offline.py demo from a clean checkout.")
    root = Path(os.environ["ENGINE_LAB_ROOT"]) / "fleet-demo"
    pins = manifest_slot.source_identity()
    predecessor(root)
    plan = window(root, identity="synthetic-fleet-demo", pins=pins)
    peer = peer_for(plan, FIRST)
    with server(peer) as port:
        site = binding_gates.Deployment(root, "binding-rehearsal", port)
        production_binding.prepare(site, plan, plan.seal, root.parent / "before-demo",
                                   now=lambda: FIRST - 1000)
        fixture_clear(root)
        production_binding.control(site, plan.identity, plan.seal, "enable", now=lambda: FIRST - 100)
        try:
            result = production_binding.tick(site, plan.identity, plan.seal, now=lambda: FIRST)
        finally:
            production_binding.control(site, plan.identity, plan.seal, "pause")
            production_binding.control(site, plan.identity, plan.seal, "close")
    if result["state"] != "finished" or result["consumer_ready"] != 1000:
        raise RuntimeError("The synthetic fleet slot did not meet its evidence contract")
    publication = result["publication"]
    base = "/v1/publications/" + publication
    with TestClient(read_api(root)) as api:
        fleet = api.get(base + "/fleet")
        fleet.raise_for_status()
        end_ms = plan.slot(FIRST).ends("klines")[-1]
        cell = api.get(f"{base}/contracts/BTCUSDT/klines/{end_ms}")
        cell.raise_for_status()
    print(json.dumps({"environment": fleet.json()["environment"], "data": "synthetic",
                      "source_commit": pins[0], "contracts": len(fleet.json()["contracts"]),
                      "verified_target_memberships": result["consumer_ready"],
                      "fixture_peer_requests": len(peer.seen), "publication": publication,
                      "example_period": cell.json()["period"]["native_values"]}, indent=2))


if __name__ == "__main__":
    main()
