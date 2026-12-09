"""Bounded views of observed connection failures and their independent evidence."""

import json
from .catalog import lookup


def observed(c, key=None):
    params = () if key is None else tuple(key)
    target = (
        ""
        if key is None
        else """ AND t.symbol=? AND t.ds=? AND EXISTS
        (SELECT 1 FROM json_each(t.targets) WHERE value=?)"""
    )
    rows = c.execute(
        """SELECT e.at,e.op,e.attempt,e.detail,t.symbol,t.ds,t.targets
        FROM events e JOIN attempts a ON a.id=e.attempt JOIN tasks t ON t.id=a.task
        WHERE e.kind='request_failed' AND json_extract(e.detail,'$.classification') IN ('network','timeout')"""
        + target
        + " ORDER BY e.seq DESC LIMIT 8",
        params,
    )
    results = []
    for row in rows:
        detail = json.loads(row["detail"])
        ends = json.loads(row["targets"])
        affected = []
        for end in ends[:32]:
            try:
                period = lookup(c, (row["symbol"], row["ds"], end))
                status, action = period["status"], period["action"]
            except ValueError:
                status, action = "outside_index", "investigate"
            affected.append(dict(end=end, status=status, next_action=action))
        peers = c.execute(
            """SELECT count(*) admitted,
          sum(EXISTS(SELECT 1 FROM events e WHERE e.attempt=a.id AND e.kind='transport_started')) started,
          sum(EXISTS(SELECT 1 FROM events e WHERE e.attempt=a.id AND e.kind='response_headers')) headers,
          sum(EXISTS(SELECT 1 FROM events e WHERE e.attempt=a.id AND e.kind='capture_ack'
              AND json_extract(e.detail,'$.complete')=1)) saved,
          sum(EXISTS(SELECT 1 FROM v2_capture_commits v WHERE v.attempt=a.id)) commits
          FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op=?""",
            (row["op"],),
        ).fetchone()
        waves = [
            r[0]
            for r in c.execute(
                "SELECT id FROM plans WHERE json_extract(doc,'$.incident')=? ORDER BY rowid DESC LIMIT 16",
                (row["attempt"],),
            )
        ]
        results.append(
            dict(
                id=row["attempt"],
                operation=row["op"],
                observed_ms=row["at"],
                error=detail.get("error_type") or detail["classification"],
                operator_note=None,
                symbol=row["symbol"],
                dataset=row["ds"],
                target_count=len(ends),
                affected=affected,
                operation_receipts=dict(peers),
                waves=waves,
            )
        )
    return results
