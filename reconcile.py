"""Reconciliation engine: 5 exhaustive & mutually exclusive attribution classes,
batch-level idempotent replay, evidence that can be replayed back to raw text.

Design invariant: this module (like ingest.py) contains NO UPDATE and NO DELETE
statement. A batch is inserted once, already CLOSED, inside a single transaction.
"""
from __future__ import annotations

import json
import sqlite3

from schema import (CLOCK, KINDS, SOURCES, biz_date_of_str, canonical_json,
                    sha256_text, stable_hash)
from ingest import duplicate_log


class DownstreamUnavailable(RuntimeError):
    """Simulated HTTP 500 from the settlement downstream."""


def _rows_for_biz_date(conn: sqlite3.Connection, biz_date: str) -> list[sqlite3.Row]:
    rows = []
    for row in conn.execute("SELECT id,source,external_id,payload,occurred_at,received_at "
                           "FROM raw_events ORDER BY id"):
        if row["source"] in SOURCES and biz_date_of_str(row["occurred_at"]) == biz_date:
            rows.append(row)
    return rows


def _duplicate_map(conn: sqlite3.Connection) -> dict[str, int]:
    out: dict[str, int] = {}
    for row in duplicate_log(conn):
        out[row["external_id"]] = out.get(row["external_id"], 0) + 1
    return out


def build_groups(rows: list[sqlite3.Row], dup_map: dict[str, int]) -> dict[str, dict]:
    groups: dict[str, dict] = {}
    for row in rows:
        payload = json.loads(row["payload"])
        key = payload["txn_key"]
        g = groups.setdefault(key, {"rows": [], "duplicates": [], "sources": set(),
                                    "amounts": [], "statuses": [], "flags": [],
                                    "external_ids": [], "occurred": []})
        g["rows"].append(row)
        g["sources"].add(row["source"])
        g["amounts"].append(_payload_minor(payload))
        g["statuses"].append(payload.get("status"))
        g["flags"].append(payload.get("flags") or {})
        g["external_ids"].append(row["external_id"])
        g["occurred"].append(row["occurred_at"])
        n = dup_map.get(row["external_id"], 0)
        if n:
            g["duplicates"].append({"external_id": row["external_id"],
                                    "source": row["source"], "ignored_count": n})
    return groups


def _payload_minor(payload: dict) -> int:
    """Read the already-integer amount from a payload (dirty strings excluded)."""
    from schema import normalize_minor
    return normalize_minor(payload)[0]


def attribute(group: dict) -> tuple[str | None, dict]:
    """Deterministic, exhaustive and mutually exclusive attribution.

    Fixed priority: DUPLICATE > MISSING > STATUS_MISMATCH > AMOUNT_MISMATCH >
    UNATTRIBUTED > (no discrepancy). Every returned discrepancy has exactly
    one kind; 'UNATTRIBUTED' is allowed, 'undecided' is not.
    """
    amounts = sorted(set(group["amounts"]))
    statuses = sorted({s for s in group["statuses"] if s is not None})
    flags = [f for f in group["flags"] if f]
    dup = group["duplicates"]
    missing = sorted(set(SOURCES) - group["sources"])
    base = {
        "sources_present": sorted(group["sources"]),
        "missing_sources": missing,
        "amounts_minor": amounts,
        "statuses": statuses,
        "unexplained_flags": flags,
        "duplicate_ignored": dup,
        "external_ids": sorted(set(group["external_ids"])),
        "raw_event_ids": [r["id"] for r in group["rows"]],
        "raw_sha256": {str(r["id"]): sha256_text(r["payload"]) for r in group["rows"]},
    }
    if dup:
        d = dup[0]
        return "DUPLICATE", {**base, "rule": "R1_idempotency_key_repeated",
                            "decision_basis": (
                                f"(source,external_id)=({d['source']},{d['external_id']}) 被重复消费 "
                                f"{d['ignored_count']} 次，金额完全一致且间隔<3s；重复扣款不是新订单"),
                            "duplicate_count": sum(x["ignored_count"] for x in dup)}
    if missing:
        return "MISSING", {**base, "rule": "R2_source_absent",
                           "decision_basis": f"上游有记录但下游缺失: {','.join(missing)}"}
    bad_status = [s for s in statuses if s != "SUCCESS"]
    if "SUCCESS" in statuses and bad_status:
        return "STATUS_MISMATCH", {**base, "rule": "R3_status_conflict",
                                   "decision_basis": f"一方 SUCCESS 一方 {','.join(bad_status)}（典型：超时但实际成功/失败）"}
    if len(amounts) > 1:
        return "AMOUNT_MISMATCH", {**base, "rule": "R4_amount_delta",
                                   "decision_basis": f"三源整数分金额不一致，delta={amounts[-1]-amounts[0]} 分（手续费/汇率/取整）",
                                   "delta_minor": amounts[-1] - amounts[0]}
    if flags:
        return "UNATTRIBUTED", {**base, "rule": "R5_no_rule_matches",
                                "decision_basis": "存在未解释信号但前四类规则均不匹配，进人工队列",
                                "signals": flags}
    return None, base


def _amount_for(kind: str, group: dict, evidence: dict) -> int:
    amounts = sorted(set(group["amounts"]))
    if kind == "AMOUNT_MISMATCH":
        return int(amounts[-1] - amounts[0])
    if kind == "DUPLICATE":
        return int(abs(amounts[0])) if amounts else 0
    return int(abs(amounts[0])) if amounts else 0


def _batch_input_hash(conn: sqlite3.Connection, rows: list[sqlite3.Row], biz_date: str) -> str:
    return stable_hash({
        "biz_date": biz_date,
        "raw": [[r["source"], r["external_id"], r["payload"], r["occurred_at"], r["received_at"]]
                for r in rows],
        "duplicates": [[d["source"], d["external_id"], d["detail"]]
                       for d in duplicate_log(conn)
                       if d["external_id"] in {r["external_id"] for r in rows}],
    })


def run_batch(conn: sqlite3.Connection, biz_date: str, *, fail_downstream: bool = False,
              retry_token: set | None = None) -> dict:
    """Reconcile one business day. Idempotent on (biz_date, input_hash).

    If a CLOSED batch with the same input hash exists, returns its stored output
    without writing a single new row (true idempotent replay).
    """
    rows = _rows_for_biz_date(conn, biz_date)
    input_hash = _batch_input_hash(conn, rows, biz_date)
    existing = conn.execute(
        "SELECT id,output_hash FROM settlement_batches WHERE biz_date=? AND input_hash=? AND status='CLOSED'",
        (biz_date, input_hash)).fetchone()
    if existing:
        return {"biz_date": biz_date, "batch_id": existing["id"], "replay": True,
                "input_hash": input_hash, "output_hash": existing["output_hash"],
                "output": read_batch_output(conn, existing["id"]), "new_rows": 0}

    if fail_downstream and (retry_token is None or biz_date not in retry_token):
        if retry_token is not None:
            retry_token.add(biz_date)
        raise DownstreamUnavailable(f"downstream 500 while closing batch {biz_date}")

    groups = build_groups(rows, _duplicate_map(conn))
    decisions = []
    for key in sorted(groups):
        kind, evidence = attribute(groups[key])
        if kind is None:
            continue
        assert kind in KINDS, "undecided discrepancy is forbidden"
        decisions.append((key, kind, evidence, groups[key]))
    output = [{
        "txn_key": key,
        "kind": kind,
        "amount_minor": _amount_for(kind, group, evidence),
        "evidence_json": canonical_json(evidence),
        "status": "OPEN",
        "owner": "human_queue" if kind == "UNATTRIBUTED" else "rules_engine",
    } for key, kind, evidence, group in decisions]
    output_hash = stable_hash(output)

    opened = CLOCK.now_str()
    closed = CLOCK.now_str()
    with conn:
        cur = conn.execute(
            "INSERT INTO settlement_batches(biz_date,status,opened_at,closed_at,input_hash,output_hash,created_at)"
            " VALUES(?,?,?,?,?,?,?)",
            (biz_date, "CLOSED", opened, closed, input_hash, output_hash, opened))
        batch_id = cur.lastrowid
        for item in output:
            cur = conn.execute(
                "INSERT OR IGNORE INTO discrepancies(batch_id,txn_key,dedup_key,kind,amount_minor,"
                "evidence_json,status,owner,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                (batch_id, item["txn_key"], f"{biz_date}:{item['txn_key']}", item["kind"],
                 item["amount_minor"], item["evidence_json"], item["status"], item["owner"], opened))
            if cur.rowcount:
                conn.execute(
                    "INSERT INTO resolutions(discrepancy_id,path,note,resolved_at,resolved_by,created_at)"
                    " VALUES(?,?,?,?,?,?)",
                    (cur.lastrowid,
                     "human_queue" if item["kind"] == "UNATTRIBUTED" else "deterministic_rule",
                     f"归因={item['kind']}；规则见 evidence_json.rule",
                     closed, "human_queue" if item["kind"] == "UNATTRIBUTED" else "rules_engine", closed))
    return {"biz_date": biz_date, "batch_id": batch_id, "replay": False,
            "input_hash": input_hash, "output_hash": output_hash,
            "output": output, "new_rows": len(output)}


def read_batch_output(conn: sqlite3.Connection, batch_id: int) -> list[dict]:
    return [{"txn_key": r["txn_key"], "kind": r["kind"], "amount_minor": r["amount_minor"],
             "evidence_json": r["evidence_json"], "status": r["status"], "owner": r["owner"]}
            for r in conn.execute("SELECT * FROM discrepancies WHERE batch_id=? ORDER BY id", (batch_id,))]


def business_dates(conn: sqlite3.Connection) -> list[str]:
    return sorted({biz_date_of_str(r["occurred_at"])
                   for r in conn.execute("SELECT occurred_at FROM raw_events")})


def run_all_batches(conn: sqlite3.Connection, **kwargs) -> list[dict]:
    return [run_batch(conn, d, **kwargs) for d in business_dates(conn)]


def replay_evidence(conn: sqlite3.Connection, evidence_json: str) -> dict:
    """Verify that evidence_json can be replayed back to the verbatim raw text."""
    ev = json.loads(evidence_json)
    checked, ok = 0, True
    details = []
    for rid in ev.get("raw_event_ids", []):
        row = conn.execute("SELECT payload FROM raw_events WHERE id=?", (rid,)).fetchone()
        if row is None:
            ok, detail = False, f"raw_event {rid} missing"
        else:
            actual = sha256_text(row["payload"])
            match = actual == ev["raw_sha256"][str(rid)]
            ok &= match
            detail = f"raw_event {rid} sha256={'MATCH' if match else 'MISMATCH'}"
            json.loads(row["payload"])  # verbatim text is parseable
        checked += 1
        details.append(detail)
    return {"ok": bool(ok), "checked": checked, "details": details,
            "rule": ev.get("rule"), "decision_basis": ev.get("decision_basis")}
