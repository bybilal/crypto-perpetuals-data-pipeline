"""Freeze typed identities and page effects, then run only the confirmed synthetic scope."""

from collections import Counter
from dataclasses import asdict, replace
import json
import re
import uuid
from . import catalog as k, journal as j
from .model import STEP, Task, utc_ms
from .engine import run, repair, claim_handle
from .capture import finalized
from .writer import validate
from .control import disk_ok

CAPS = dict(targets=64, requests=8, bytes=8 * 196608, runtime_ms=20000, ttl_ms=600000)
ACTIONS = {"repair", "readback", "recover"}


def row_signature(r):
    return [r["status"], r["action"], r["aid"], r["sid"], r["origin"]]


def capture_scope(ctx, c, r):
    a = c.execute(
        "SELECT a.digest,t.*,t.op AS original FROM attempts a JOIN tasks t ON t.id=a.task WHERE a.id=?",
        (r["aid"],),
    ).fetchone()
    if not a:
        raise ValueError("Unusable capture")
    receipt, _, body = finalized(ctx, r["aid"])
    if receipt["sha256"] != a["digest"] or receipt["operation"] != a["original"]:
        raise ValueError("Capture identity changed")
    task = j.task_for(a)
    members, _ = validate(task, receipt, body)
    if any(m[3] != "valid" or m[2] not in task.targets for m in members):
        raise ValueError("Unbounded or invalid capture membership")
    return [(task.symbol, task.dataset, t) for t in task.targets], a["digest"]


def owned(c, key, ours=None, local_attempt=None):
    sym, ds, end = key
    original = c.execute("SELECT task FROM attempts WHERE id=?", (local_attempt,)).fetchone()
    return bool(
        j.page_owner(
            c, sym, ds, end, end, plan=ours, original_task=original[0] if original else None
        )
    )


def exclusions(r):
    return {
        "none": "already present" if r["sid"] is not None else "outside monitoring",
        "wait": r["temporal"] if r["temporal"] != "due" else "active write",
        "investigate": r["status"],
        "outside_retention": "outside OI retention",
    }.get(r["action"], r["status"])


def grouped(keys):
    last = None
    page = []
    for sym, ds, end in sorted(keys, key=lambda v: (v[1] != "oi", v[0], v[1], v[2])):
        if page and ((sym, ds) != (last[0], last[1]) or end != last[2] + STEP or len(page) >= 499):
            yield page
            page = []
        last = (sym, ds, end)
        page.append(last)
    if page:
        yield page


def prepare(ctx, req):
    fields = {"token", "instance", "revision", "query", "ids", "all", "episode", "incident"}
    if not isinstance(req, dict) or set(req) - fields:
        raise ValueError("Unexpected plan fields")
    token = req.get("token")
    if not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,80}", token):
        raise ValueError("Invalid request identity")
    with j.connection(ctx.db, write=True, timeout=2) as c:
        m = k.meta(c)
        n = k.normalize(c, req.get("query", {}))
        selected = req.get("ids", [])
        if (
            not isinstance(selected, list)
            or len(selected) > CAPS["targets"]
            or type(req.get("all", False)) != bool
        ):
            raise ValueError("Selection exceeds 64 targets")
        explicit = sorted({k.key_for(m, x) for x in selected})
        all_matches = req.get("all", False)
        if bool(explicit) == all_matches:
            raise ValueError("Choose exact IDs or all matching")
        if req.get("instance") != m["instance"] or type(req.get("revision")) != int:
            raise k.Conflict("Source or revision missing")
        episode = req.get("episode")
        if episode is not None and (
            not isinstance(episode, str)
            or not c.execute("SELECT 1 FROM episodes WHERE id=?", (episode,)).fetchone()
        ):
            raise ValueError("Unknown episode")
        incident = req.get("incident")
        if incident is not None and (
            not isinstance(incident, str)
            or not c.execute(
                """SELECT 1 FROM events WHERE attempt=? AND kind='request_failed'
               AND json_extract(detail,'$.classification') IN ('network','timeout')""",
                (incident,),
            ).fetchone()
        ):
            raise ValueError("Unknown observed connection incident")
        binding = k.digest(
            [
                m["instance"],
                req["revision"],
                k.POLICY,
                k.SEMANTICS,
                m["registry"],
                CAPS,
                asdict(ctx.limits),
                n,
                explicit,
                all_matches,
                episode,
                *([incident] if incident is not None else []),
            ]
        )
        old = c.execute("SELECT * FROM plans WHERE token=?", (token,)).fetchone()
        if old:
            if old["request_hash"] != binding:
                raise k.Conflict("This token belongs to another exact request")
            return plan(c, old["id"])
        if (
            req["revision"] != m["rev"]
            or m["watermark"] != c.execute("SELECT coalesce(max(seq),0) FROM events").fetchone()[0]
        ):
            raise k.Conflict("Review newly published evidence first")
        if all_matches:
            sql, args = k.where(n)
            total = c.execute("SELECT count(*) FROM target WHERE " + sql, args).fetchone()[0]
            if total > CAPS["targets"]:
                raise ValueError(
                    f"{total} matching targets exceed the 64-target budget; narrow the filters"
                )
            explicit = [
                tuple(x)
                for x in c.execute(
                    "SELECT symbol,ds,end FROM target WHERE " + sql + " ORDER BY symbol,ds,end",
                    args,
                )
            ]
        if not explicit:
            raise ValueError("No targets selected")
        entries = {}
        local = {}
        network = []
        freeze = lambda r: dict(
            id=k.identity(m["instance"], *k.simplify(r), m["provider"]),
            before=row_signature(r),
            selected=tuple(k.simplify(r)) in explicit,
        )
        for key in explicit:
            r = k.lookup(c, key)
            rec = entries.setdefault(key, freeze(r))
            action = r["action"]
            if owned(c, key, local_attempt=r["aid"] if action in ("repair", "readback") else None):
                rec.update(reason="active-owned")
                continue
            if action not in ACTIONS:
                rec.update(reason=exclusions(r))
                continue
            if action == "recover":
                network.append(key)
                continue
            aid = r["aid"]
            if aid in local:
                continue
            try:
                scope, sha = capture_scope(ctx, c, r)
                peers = [k.lookup(c, x) for x in scope]
                if any(
                    owned(c, x, local_attempt=aid)
                    or z["action"] == "investigate"
                    or (
                        z["aid"] != aid
                        and z["sid"] is None
                        and z["action"] in ACTIONS - {"recover"}
                    )
                    for x, z in zip(scope, peers)
                ):
                    raise ValueError("Conflicting capture companion")
                if (
                    action == "readback"
                    and not c.execute(
                        "SELECT 1 FROM v2_capture_commits WHERE attempt=?", (aid,)
                    ).fetchone()
                ):
                    raise ValueError("Uncertain commit lacks marker")
            except (OSError, ValueError, KeyError) as exc:
                rec["reason"] = str(exc)
                continue
            local[aid] = dict(type=action, attempt=aid, sha256=sha, keys=scope)
            for x, z in zip(scope, peers):
                entries.setdefault(x, freeze(z))
        steps = list(local.values())
        touched = {tuple(x) for step in steps for x in step["keys"]}
        if sum(len(x["keys"]) for x in steps) != len(touched):
            raise ValueError("Overlapping saved pages require separate reviewed plans")
        for page in grouped(set(network) - touched):
            steps.append(dict(type="recover", keys=page))
        reserved = sum(x["type"] == "recover" for x in steps) * ctx.limits.attempts
        if (
            len(entries) > CAPS["targets"]
            or reserved > CAPS["requests"]
            or reserved * ctx.limits.body_bytes > CAPS["bytes"]
        ):
            raise ValueError("Whole-page or retry-inclusive budget exceeded; narrow the scope")
        for step in steps:
            for key in step["keys"]:
                entries[tuple(key)].update(action=step["type"])
        now = utc_ms()
        pid = uuid.uuid4().hex
        doc = dict(
            id=pid,
            instance=m["instance"],
            provider=m["provider"],
            revision=m["rev"],
            registry=m["registry"],
            policy=k.POLICY,
            semantics=k.SEMANTICS,
            as_of=m["asof"],
            reviewed=now,
            expires=now + CAPS["ttl_ms"],
            caps=CAPS,
            requests_reserved=reserved,
            bytes_reserved=reserved * ctx.limits.body_bytes,
            admission_policy=asdict(ctx.limits),
            episode=episode,
            query=n,
            membership=[entries[x] for x in sorted(entries)],
            steps=steps,
        )
        if incident is not None:
            doc["incident"] = incident
        seal = k.digest(doc)
        c.execute(
            "INSERT INTO plans VALUES(?,?,?,?,?,'reviewed',NULL)",
            (pid, token, binding, k.pack(doc), seal),
        )
        return plan(c, pid)


def plan(c, pid):
    row = c.execute("SELECT * FROM plans WHERE id=?", (pid,)).fetchone()
    if not row:
        raise ValueError("Unknown plan")
    return dict(
        doc=json.loads(row["doc"]),
        digest=row["digest"],
        status=row["status"],
        dispositions=[
            dict(v)
            for v in c.execute(
                """SELECT e.at,e.op,e.detail FROM events e
            JOIN plan_steps s ON s.op=e.op WHERE s.plan=? AND e.kind='reviewed_local_disposition'
            ORDER BY e.seq DESC LIMIT 8""",
                (pid,),
            )
        ],
        result=json.loads(row["result"]) if row["result"] else None,
    )


def execute(ctx, pid, seal):
    if not isinstance(pid, str) or not re.fullmatch("[0-9a-f]{32}", pid):
        raise ValueError("Invalid plan identity")
    with claim_handle(ctx, "plan-" + pid):
        return _execute(ctx, pid, seal)


def _execute(ctx, pid, seal):
    # Republish from canonical rows and rehashed original bytes before authorizing an action.
    with j.connection(ctx.db, write=True, timeout=2) as c:
        p = plan(c, pid)
        doc = p["doc"]
        m = k.meta(c)
        if seal != p["digest"] or k.digest(doc) != seal:
            raise k.Conflict("Plan digest mismatch")
        if p["status"] == "finished":
            return p
        if (
            doc.get("admission_policy") != asdict(ctx.limits)
            or doc["policy"] != k.POLICY
            or doc["semantics"] != k.SEMANTICS
            or doc["registry"] != m["registry"]
            or doc["instance"] != m["instance"]
        ):
            raise k.Conflict("Plan policy or environment changed")
        if utc_ms() > doc["expires"] and p["status"] == "reviewed":
            raise k.Conflict("Plan expired")
        if c.execute("SELECT 1 FROM episodes WHERE resume IS NULL").fetchone() or not disk_ok(ctx):
            raise k.Conflict("Admissions paused or storage floor reached")
        # Recheck source bytes and canonical evidence in the SAME transaction that fences dispatch.
        k.publish(ctx, [k.key_for(m, x["id"]) for x in doc["membership"]], transaction=c)
        prior = p["result"] or {}
        started = prior.get("started", utc_ms())
        outcomes = prior.get("outcomes", {})
        c.execute(
            "UPDATE plans SET status='running',result=? WHERE id=?",
            (k.pack(dict(started=started, outcomes=outcomes)), pid),
        )
        for entry in doc["membership"]:
            if entry.get("action"):
                key = k.key_for(m, entry["id"])
                if (
                    owned(c, key, pid, entry["before"][2] if entry["action"] != "recover" else None)
                    and not c.execute(
                        "SELECT 1 FROM plan_claims WHERE symbol=? AND ds=? AND end=? AND plan=?",
                        (*key, pid),
                    ).fetchone()
                ):
                    raise k.Conflict("Another operation owns a reviewed target")
                c.execute("INSERT OR IGNORE INTO plan_claims VALUES(?,?,?,?)", (*key, pid))
    frozen = {tuple(k.key_for(m, x["id"])): x for x in doc["membership"]}
    for seq, step in enumerate(doc["steps"]):
        keys = [tuple(x) for x in step["keys"]]
        op = f"wave-{pid}-{seq}"
        action = step["type"]
        with j.connection(ctx.db, write=True) as c:
            old = c.execute(
                "SELECT * FROM plan_steps WHERE plan=? AND seq=?", (pid, seq)
            ).fetchone()
            if old and old["status"] == "settled":
                outcomes.update(json.loads(old["outcome"]))
                continue
            dispatched = bool(c.execute("SELECT 1 FROM operations WHERE id=?", (op,)).fetchone())
            stop = c.execute("SELECT stop FROM config").fetchone()[0]
            paused = c.execute("SELECT 1 FROM episodes WHERE resume IS NULL").fetchone()
            expected = []
            batch = {}
            for key in keys:
                r = k.lookup(c, key)
                name = k.pack(list(key))
                if r["sid"] is not None and r["action"] == "investigate":
                    batch[name] = "integrity_blocked"
                elif r["sid"] is not None and (action != "readback" or r["action"] != "readback"):
                    batch[name] = "already_present"
                elif row_signature(r) != frozen[key]["before"]:
                    batch[name] = "deferred_evidence_changed"
                else:
                    expected.append(key)
            if action != "recover" and expected:
                try:
                    reference = k.lookup(c, expected[0])
                    actual, sha = capture_scope(ctx, c, reference)
                    if (
                        actual != keys
                        or sha != step["sha256"]
                        or any(v.startswith("deferred") for v in batch.values())
                    ):
                        raise ValueError()
                except (OSError, ValueError, KeyError):
                    batch.update({k.pack(t): "deferred_evidence_changed" for t in expected})
                    expected = []
            left = (started + CAPS["runtime_ms"] - utc_ms()) / 1000
            if (
                paused
                or not disk_ok(ctx)
                or left < 0.5
                or utc_ms() > doc["expires"]
                or (stop and action == "recover")
            ):
                batch.update({k.pack(t): "deferred" for t in expected})
                expected = []
            c.execute(
                "INSERT OR IGNORE INTO plan_steps VALUES(?,?,?,?,'intent',NULL)",
                (pid, seq, op, doc["episode"]),
            )
        if expected and not dispatched:
            limits = replace(
                ctx.limits,
                admission_seconds=min(ctx.limits.admission_seconds, max(0.1, left - 0.25)),
                io_seconds=min(ctx.limits.io_seconds, max(0.1, left - 0.25)),
                drain_seconds=min(0.25, ctx.limits.drain_seconds),
            )
            sub = replace(ctx, limits=limits)
            if action == "recover":
                # Split portions removed by concurrent arrivals without exceeding this confirmed page.
                # If there is a hole, defer rather than fetching an unconfirmed interval.
                split = list(grouped(expected))
                if len(split) == 1:
                    sym, ds, _ = expected[0]
                    run(
                        sub,
                        op,
                        [Task(sym, ds, tuple(t[2] for t in split[0]), "recovery")],
                        kind="recovery",
                    )
                else:
                    batch.update({k.pack(t): "deferred_fragmented" for t in expected})
            else:
                repair(
                    sub,
                    op,
                    attempt=step["attempt"],
                    limit=1,
                    binding=seal,
                    readback=action == "readback",
                )
            ctx.hook("after_wave_dispatch", None, op)
        k.publish(ctx, keys)
        with j.connection(ctx.db, write=True) as c:
            for key in keys:
                r = k.lookup(c, key)
                name = k.pack(key)
                ours = r["wave"] == pid and r["sid"] is not None
                if ours:
                    batch[name] = (
                        "repaired"
                        if action == "repair"
                        else "recovered"
                        if action == "recover"
                        else "readback"
                    )
                elif r["wave"] == pid and r["status"] in (
                    "omitted",
                    "request_failed",
                    "exhausted",
                    "rejected",
                    "integrity_issue",
                ):
                    batch[name] = "omitted" if r["status"] == "omitted" else "failed"
                elif (
                    action == "readback"
                    and r["status"] in ("stored", "stored_recovered", "stored_repaired")
                    and c.execute(
                        "SELECT 1 FROM events WHERE op=? AND kind='readback_ack'", (op,)
                    ).fetchone()
                ):
                    batch[name] = "readback"
                elif action == "readback" and r["action"] in ("readback", "investigate"):
                    batch[name] = "unknown"
                elif name not in batch:
                    batch[name] = (
                        "already_present"
                        if r["sid"] is not None
                        else "omitted"
                        if r["status"] == "omitted"
                        else "failed"
                        if r["status"]
                        in ("request_failed", "exhausted", "rejected", "integrity_issue")
                        else "unknown"
                        if dispatched or r["status"] in ("commit_unconfirmed", "unknown")
                        else "deferred"
                    )
            c.execute(
                "UPDATE plan_steps SET status='settled',outcome=? WHERE plan=? AND seq=?",
                (k.pack(batch), pid, seq),
            )
            outcomes.update(batch)
    with j.connection(ctx.db, write=True) as c:
        calls = c.execute(
            "SELECT count(*) FROM attempts a JOIN tasks t ON t.id=a.task JOIN plan_steps s ON t.op=s.op WHERE s.plan=?",
            (pid,),
        ).fetchone()[0]
        counts = Counter(outcomes.values())
        result = dict(
            started=started,
            finished=utc_ms(),
            outcomes=outcomes,
            counts=counts,
            planned=len(outcomes),
            resolved=sum(
                counts[t] for t in ("already_present", "readback", "repaired", "recovered")
            ),
            http_attempts=calls,
        )
        c.execute("UPDATE plans SET status='finished',result=? WHERE id=?", (k.pack(result), pid))
        for key in frozen:
            if outcomes.get(k.pack(key)) != "unknown":
                c.execute(
                    "DELETE FROM plan_claims WHERE plan=? AND symbol=? AND ds=? AND end=?",
                    (pid, *key),
                )
        return plan(c, pid)
