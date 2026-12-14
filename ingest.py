"""Append-only ingestion, idempotency key (source, external_id), ledger posting,
and append-only reversals. No UPDATE / DELETE anywhere in this module.
"""
from __future__ import annotations

import json
import sqlite3

from schema import CLOCK, SOURCE_SIGN, biz_date_of_str, canonical_json, normalize_minor, signed_minor


class IngestKilled(RuntimeError):
    """Simulates the process being killed halfway through a batch."""


def _audit(conn: sqlite3.Connection, source: str, external_id: str,
           action: str, detail: str | None = None) -> None:
    conn.execute(
        "INSERT INTO ingest_audit(source,external_id,action,detail,created_at) VALUES(?,?,?,?,?)",
        (source, external_id, action, detail, CLOCK.now_str()),
    )


def _append_raw(conn: sqlite3.Connection, event: dict) -> int | None:
    """Insert the verbatim payload. Returns raw_events.id, or None on duplicate.

    The payload string is written byte-for-byte as delivered; only metadata
    (business/arrival time, idempotency key) is extracted into columns.
    """
    payload_text = canonical_json(event["payload"])
    occurred_at = event["payload"]["occurred_at"]
    cur = conn.execute(
        "INSERT OR IGNORE INTO raw_events(source,external_id,payload,occurred_at,received_at,created_at)"
        " VALUES(?,?,?,?,?,?)",
        (event["source"], event["external_id"], payload_text, occurred_at,
         event["received_at"], CLOCK.now_str()),
    )
    if cur.rowcount == 0:
        _audit(conn, event["source"], event["external_id"], "duplicate_ignored",
               "idempotency key (source, external_id) already consumed")
        return None
    raw_id = cur.lastrowid
    _audit(conn, event["source"], event["external_id"], "accepted", f"raw_id={raw_id}")
    _, note = normalize_minor(event["payload"])
    if note:
        _audit(conn, event["source"], event["external_id"], "precision_repaired", note)
    return raw_id


def _post_entry(conn: sqlite3.Connection, raw_id: int, payload: dict, source: str) -> int:
    amount = SOURCE_SIGN[source] * normalize_minor(payload)[0]
    biz_date = biz_date_of_str(payload["occurred_at"])
    cur = conn.execute(
        "INSERT OR IGNORE INTO ledger_entries(entry_key,account_id,amount_minor,currency,"
        "direction,biz_date,ref_event_id,created_at) VALUES(?,?,?,?,?,?,?,?)",
        (f"E:{raw_id}:{source}", payload["account_id"], amount, payload["currency"],
         payload["direction"], biz_date, raw_id, CLOCK.now_str()),
    )
    return cur.lastrowid


def ingest_events(conn: sqlite3.Connection, events: list[dict], *,
                  delivery_order: list[int] | None = None,
                  commit_each: bool = False,
                  kill_after: int | None = None,
                  on_delivery=None) -> dict:
    """Deliver a batch of events in a given order.

    commit_each=True emulates a real worker that commits per message: a kill
    leaves a partial, replayable state instead of one giant transaction.
    kill_after=N raises IngestKilled after the N-th delivered event.
    """
    order = delivery_order if delivery_order is not None else list(range(len(events)))
    stats = {"delivered": 0, "accepted": 0, "duplicate_ignored": 0, "precision_repaired": 0}
    for n, idx in enumerate(order):
        event = events[idx]
        if on_delivery:
            on_delivery(n, event)
        raw_id = _append_raw(conn, event)
        if raw_id is None:
            stats["duplicate_ignored"] += 1
        else:
            _post_entry(conn, raw_id, event["payload"], event["source"])
            stats["accepted"] += 1
            if normalize_minor(event["payload"])[1]:
                stats["precision_repaired"] += 1
        stats["delivered"] += 1
        if commit_each:
            conn.commit()
        if kill_after is not None and stats["delivered"] == kill_after:
            conn.commit()
            raise IngestKilled(f"process killed after {kill_after} delivered events")
    if not commit_each:
        conn.commit()
    return stats


def post_reversal(conn: sqlite3.Connection, ledger_id: int, correct_minor: int,
                  reason: str) -> dict:
    """Accounting correction: append a reversing entry, never UPDATE the wrong one.

    To keep sum(ledger) == sum(raw) exactly, the reversal is paired with a NEW
    append-only 'adjustment' raw event (+ its own correct ledger entry). The old
    wrong entry and the reversal both remain as history.
    """
    row = conn.execute("SELECT * FROM ledger_entries WHERE id=?", (ledger_id,)).fetchone()
    if row is None:
        raise ValueError(f"unknown ledger entry {ledger_id}")
    if row["direction"] == "REVERSAL":
        raise ValueError("cannot reverse a reversal")
    # The reversing entry is itself backed by a NEW append-only raw event whose
    # normalized amount is exactly -old_amount, so sum(ledger)==sum(raw) holds.
    rev_ext_id = f"REV-{ledger_id:06d}"
    rev_payload = {
        "external_id": rev_ext_id, "txn_key": f"REVERSAL-{ledger_id}",
        "occurred_at": "2026-03-08T12:00:00Z",
        "amount_minor": -int(row["amount_minor"]),
        "currency": row["currency"], "status": "SUCCESS",
        "account_id": row["account_id"], "direction": "REVERSAL",
        "reason": reason, "reverses_ledger_id": ledger_id,
    }
    cur = conn.execute(
        "INSERT OR IGNORE INTO raw_events(source,external_id,payload,occurred_at,received_at,created_at)"
        " VALUES(?,?,?,?,?,?)",
        ("reversal", rev_ext_id, canonical_json(rev_payload), rev_payload["occurred_at"],
         "2026-03-08T12:00:00Z", CLOCK.now_str()),
    )
    rev_raw_id = cur.lastrowid
    _audit(conn, "reversal", rev_ext_id, "accepted", f"raw_id={rev_raw_id} reason={reason}")
    reversal_id = _post_entry(conn, rev_raw_id, rev_payload, "reversal")

    ext_id = f"ADJ-{ledger_id:06d}"
    payload = {
        "external_id": ext_id, "txn_key": f"ADJUST-{ledger_id}",
        "occurred_at": "2026-03-08T12:00:00Z", "amount_minor": int(correct_minor),
        "currency": row["currency"], "status": "SUCCESS",
        "account_id": row["account_id"], "direction": "DEBIT",
        "reason": reason, "reverses_ledger_id": ledger_id,
    }
    cur = conn.execute(
        "INSERT OR IGNORE INTO raw_events(source,external_id,payload,occurred_at,received_at,created_at)"
        " VALUES(?,?,?,?,?,?)",
        ("adjustment", ext_id, canonical_json(payload), payload["occurred_at"],
         "2026-03-08T12:00:00Z", CLOCK.now_str()),
    )
    raw_id = cur.lastrowid
    _audit(conn, "adjustment", ext_id, "accepted", f"raw_id={raw_id} reason={reason}")
    _post_entry(conn, raw_id, payload, "adjustment")
    conn.commit()
    return {"reversal_ledger_id": reversal_id, "reversal_raw_id": rev_raw_id,
            "adjustment_raw_id": raw_id,
            "old_amount_minor": int(row["amount_minor"]), "correct_minor": int(correct_minor)}


def sum_raw(conn: sqlite3.Connection) -> int:
    total = 0
    for row in conn.execute("SELECT source,payload FROM raw_events ORDER BY id"):
        total += signed_minor(json.loads(row["payload"]), row["source"])
    return total


def sum_ledger(conn: sqlite3.Connection) -> int:
    return int(conn.execute("SELECT COALESCE(SUM(amount_minor),0) FROM ledger_entries").fetchone()[0])


def check_balance(conn: sqlite3.Connection) -> dict:
    raw, ledger = sum_raw(conn), sum_ledger(conn)
    return {"raw_sum_minor": raw, "ledger_sum_minor": ledger,
            "balanced": raw == ledger, "delta_minor": ledger - raw}


def duplicate_log(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return list(conn.execute(
        "SELECT source,external_id,detail,created_at FROM ingest_audit "
        "WHERE action='duplicate_ignored' ORDER BY id"))
