"""Read-only accounting for a finite range, including stopped and partially stored pages."""
from collections import Counter
from contextlib import closing
import json

from ..gaps import STREAMS
from .manifest_readback import readonly


def report(root, grant):
    sums = Counter({"physical_gets": 0, "header_responses": 0, "complete_pages": 0, "returned_members": 0,
                  "unique_returned_keys":0, "inserted":0, "matching":0, "locally_repaired_rows":0,
                  "conflicts":0, "recovered_registry":0, "fully_read_entities":0, "unusable_bodies":0,
                  "parseable_rejected_members":0, "unparsed_rejected_pages":0, "new_missing_registry":0, "unresolved":0,
                  "admitted_attempts":0, "skipped_owned_keys":0, "ip_weight":0, "oi_gets":0, "entity_bytes":0, "unbalanced_starts":0, "duplicates":0})
    pages = []
    with closing(readonly(root / "data/state/dispatch.sqlite3")) as journal, closing(readonly(root / "data/db/market_data.sqlite3")) as db:
        journal.execute("BEGIN")
        db.execute("BEGIN")
        exists = journal.execute("SELECT 1 FROM sqlite_schema WHERE name='historical_grants'").fetchone()
        row = journal.execute("SELECT * FROM historical_grants WHERE token=?", (grant.token,)).fetchone() if exists else None
        if row and row["seal"] != grant.seal:
            raise ValueError("Different stored range seal")
        for index, page in enumerate(grant.pages):
            keys = page.task.targets
            present = db.execute(f"SELECT count(*) FROM {STREAMS[page.dataset]} WHERE symbol=? AND bucket_end_ms BETWEEN ? AND ?",
                               (page.symbol, keys[0], keys[-1])).fetchone()[0]
            sums["expected"] += len(keys)
            sums["unresolved"] += len(keys) - present
            op = grant.token + "-p" + str(index + 1)
            wire = journal.execute("SELECT * FROM historical_pages WHERE op=?", (op,)).fetchone() if row else None
            if wire:
                sums["admitted_attempts"] += journal.execute("SELECT count(*) FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op=?", (op,)).fetchone()[0]
                if wire["outcome"] == "already_present":
                    sums["skipped_owned_keys"] += page.count
            if not wire or not wire["wire"]:
                continue
            aid = wire["wire"]
            attempt = journal.execute("SELECT state,weight,oi,code FROM attempts WHERE id=?", (aid,)).fetchone()
            detail = {"page": index + 1, "attempt": aid, "state": attempt["state"], "status": wire["status"],
                    "entity_bytes":wire["entity_bytes"], "source":None, "outcome":wire["outcome"]}
            sums["physical_gets"] += 1
            sums["ip_weight"] += attempt["weight"]
            sums["oi_gets"] += attempt["oi"]
            sums["header_responses"] += int(wire["status"] is not None)
            sums["unbalanced_starts"] += int(wire["entity_bytes"] is None)
            sums["entity_bytes"] += wire["entity_bytes"] or 0
            mark = db.execute("SELECT * FROM v2_capture_commits WHERE attempt=?", (aid,)).fetchone()
            evidence = [(r["kind"], json.loads(r["detail"])) for r in journal.execute(
                "SELECT kind,detail FROM events WHERE attempt=? AND kind IN ('http_account','rejected_body')", (aid,))]
            complete = any(k == "http_account" and fields.get("complete") for k, fields in evidence)
            sums["fully_read_entities"] += int(complete or bool(mark))
            for kind, fields in evidence:
                if kind == "rejected_body":
                    sums["unusable_bodies"] += 1
                    if "returned_members" in fields:
                        sums["parseable_rejected_members"] += fields["returned_members"]
                    else:
                        sums["unparsed_rejected_pages"] += 1
                    detail["rejection"] = fields
            if mark:
                source = db.execute("SELECT record_count FROM raw_files WHERE id=?", (mark["source_id"],)).fetchone()
                counts = Counter(s for _, s, _ in json.loads(mark["dispositions"]))
                covered = journal.execute("SELECT count(DISTINCT cover_ms) FROM members WHERE attempt=? AND cover_ms IS NOT NULL", (aid,)).fetchone()[0]
                sums["complete_pages"] += 1
                sums["returned_members"] += source[0]
                sums["unique_returned_keys"] += covered
                sums["inserted"] += counts["inserted"]
                sums["matching"] += counts["matching"]
                sums["duplicates"] += counts["duplicate_in_capture"]
                sums["conflicts"] += counts["canonical_conflict"]
                if journal.execute("SELECT 1 FROM events WHERE op=? AND kind='local_capture_repair'", (op,)).fetchone():
                    sums["locally_repaired_rows"] += counts["inserted"]
                detail.update(source=mark["source_id"], dispositions=dict(counts))
            sums["recovered_registry"] += db.execute("SELECT count(*) FROM observation_gaps WHERE recovered_run_id=?", (op,)).fetchone()[0]
            sums["new_missing_registry"] += db.execute("SELECT count(*) FROM observation_gaps WHERE detected_run_id=? AND status='missing'", (op,)).fetchone()[0]
            pages.append(detail)
    return {"state": row["state"] if row else "unstarted", "reason": row["reason"] if row else None,
            "seal":grant.seal, "totals":dict(sums), "pages":pages}
