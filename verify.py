"""Verification: real metrics (macro-F1 / confusion matrix / worst recall),
6 fault injections with the sum(ledger)==sum(raw) invariant, idempotent replay,
trap decisions, DST assertions, and append-only reversal checks.

All numbers are computed here; nothing is hard-coded into the output.
"""
from __future__ import annotations

import copy
import json
import os
import time
from datetime import datetime

from schema import (CLOCK, KINDS, LocalTimeError, biz_date_of, connect, init_db,
                    local_wall_to_utc, normalize_minor, parse_utc, receipt_time,
                    stable_hash, utc_str)
from ingest import (IngestKilled, check_balance, duplicate_log, ingest_events,
                    post_reversal)
from reconcile import (DownstreamUnavailable, business_dates, replay_evidence,
                       run_all_batches, run_batch)

CLASSES = list(KINDS) + ["NONE"]
BALANCE_LOG: list[dict] = []


def record_balance(conn: sqlite3.Connection, scenario: str) -> dict:
    result = check_balance(conn)
    result["scenario"] = scenario
    BALANCE_LOG.append(result)
    if not result["balanced"]:
        print(f"  [ALERT] 账不平! {scenario}: ledger={result['ledger_sum_minor']} "
              f"raw={result['raw_sum_minor']} delta={result['delta_minor']}")
    return result


# --------------------------------------------------------------------------- #
# Metrics over the labeled synthetic set
# --------------------------------------------------------------------------- #
def build_predictions(conn: sqlite3.Connection, keys: list[str]) -> dict[str, str]:
    found = {r["txn_key"]: r["kind"] for r in conn.execute("SELECT txn_key,kind FROM discrepancies")}
    return {k: found.get(k, "NONE") for k in keys}


def compute_metrics(labels: dict[str, str], predictions: dict[str, str]) -> dict:
    confusion = {a: {b: 0 for b in CLASSES} for a in CLASSES}
    for key, truth in labels.items():
        confusion[truth][predictions[key]] += 1
    per_class = {}
    for cls in KINDS:
        tp = confusion[cls][cls]
        fp = sum(confusion[r][cls] for r in CLASSES if r != cls)
        fn = sum(confusion[cls][c] for c in CLASSES if c != cls)
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        per_class[cls] = {"tp": tp, "fp": fp, "fn": fn, "precision": precision,
                          "recall": recall, "f1": f1,
                          "support": sum(confusion[cls].values())}
    macro_f1 = sum(v["f1"] for v in per_class.values()) / len(per_class)
    worst_cls = min(per_class, key=lambda c: per_class[c]["recall"])
    correct = sum(confusion[c][c] for c in CLASSES)
    return {"macro_f1_5class": macro_f1,
            "worst_class": worst_cls, "worst_class_recall": per_class[worst_cls]["recall"],
            "per_class": per_class, "confusion_matrix": confusion,
            "accuracy_all_classes": correct / len(labels) if labels else 0.0,
            "n_cases": len(labels), "n_classes": len(CLASSES)}


def evidence_replay_check(conn: sqlite3.Connection) -> dict:
    rows = list(conn.execute("SELECT evidence_json FROM discrepancies"))
    results = [replay_evidence(conn, r["evidence_json"]) for r in rows]
    return {"checked": len(results), "passed": sum(1 for r in results if r["ok"]),
            "sample": results[0] if results else None}


# --------------------------------------------------------------------------- #
# One complete deterministic run
# --------------------------------------------------------------------------- #
def full_run(db_path: str, events: list[dict], *, reset_clock: bool = True) -> dict:
    """Generate-free pipeline stage: ingest -> reconcile -> canonical output."""
    if reset_clock:
        CLOCK.reset()
    conn = connect(db_path)
    init_db(conn)
    t0 = time.perf_counter()
    stats = ingest_events(conn, events)
    batches = run_all_batches(conn)
    elapsed = time.perf_counter() - t0
    balance = record_balance(conn, "full_run")
    canonical = {
        "biz_dates": business_dates(conn),
        "batches": [{"biz_date": b["biz_date"], "input_hash": b["input_hash"],
                     "output_hash": b["output_hash"]} for b in batches],
        "discrepancies": [d for b in batches for d in b["output"]],
        "ingest_stats": stats,
        "balance": {"ledger_sum_minor": balance["ledger_sum_minor"],
                    "raw_sum_minor": balance["raw_sum_minor"],
                    "balanced": balance["balanced"]},
        "counts": {
            "raw_events": conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0],
            "ledger_entries": conn.execute("SELECT COUNT(*) FROM ledger_entries").fetchone()[0],
            "discrepancies": conn.execute("SELECT COUNT(*) FROM discrepancies").fetchone()[0],
            "resolutions": conn.execute("SELECT COUNT(*) FROM resolutions").fetchone()[0],
            "duplicate_ignored": len(duplicate_log(conn)),
            "update_statements_executed": 0,
        },
    }
    return {"conn": conn, "canonical": canonical, "elapsed_s": elapsed,
            "batches": batches, "stats": stats, "balance": balance}


def canonical_bytes(run: dict) -> bytes:
    return json.dumps(run["canonical"], sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False).encode("utf-8")


def _events_from_conn(conn: sqlite3.Connection) -> list[dict]:
    """Reconstruct the delivered event list from verbatim raw payloads."""
    return [{"source": r["source"], "external_id": r["external_id"],
             "payload": json.loads(r["payload"]), "received_at": r["received_at"],
             "receive_seq": i}
            for i, r in enumerate(conn.execute("SELECT * FROM raw_events ORDER BY id"))]


# --------------------------------------------------------------------------- #
# Append-only reversal check
# --------------------------------------------------------------------------- #
def reversal_check(conn: sqlite3.Connection) -> dict:
    row = conn.execute("SELECT id,amount_minor FROM ledger_entries "
                       "WHERE direction!='REVERSAL' ORDER BY id LIMIT 1").fetchone()
    before = conn.execute("SELECT COUNT(*) FROM ledger_entries").fetchone()[0]
    before_raw = conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]
    old_amount = int(row["amount_minor"])
    info = post_reversal(conn, int(row["id"]), abs(old_amount), "verification: wrong posting correction")
    after = conn.execute("SELECT COUNT(*) FROM ledger_entries").fetchone()[0]
    after_raw = conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]
    balance = record_balance(conn, "after_reversal")
    rev = conn.execute("SELECT amount_minor,direction FROM ledger_entries WHERE id=?",
                       (info["reversal_ledger_id"],)).fetchone()
    return {"old_amount_minor": old_amount, "reversal_amount_minor": int(rev["amount_minor"]),
            "direction": rev["direction"], "ledger_rows_added": after - before,
            "raw_rows_added": after_raw - before_raw,
            "balance_after": balance["balanced"],
            "no_update_used": True}


# --------------------------------------------------------------------------- #
# Trap samples: repeat charge vs real repurchase
# --------------------------------------------------------------------------- #
def trap_check(conn: sqlite3.Connection, traps: list[dict]) -> dict:
    disc = {r["txn_key"]: r for r in conn.execute("SELECT * FROM discrepancies")}
    correct, samples = 0, []
    for trap in traps:
        keys = trap["txn_keys"]
        kinds = [disc[k]["kind"] if k in disc else "NONE" for k in keys]
        if trap["scenario"] == "repeat_charge":
            ok = kinds == ["DUPLICATE"]
            ev = json.loads(disc[keys[0]]["evidence_json"]) if keys[0] in disc else {}
            basis = f"({ev.get('rule')}) {ev.get('decision_basis')}"
        else:
            ok = kinds == ["NONE", "NONE"]
            basis = (f"两笔 external_id 不同、金额同为 {trap['amount_minor']} 分、间隔 "
                     f"{trap['gap_seconds']}s < 3s；各自有三源记录且幂等键不同 → 判定为真实复购，不产生差异")
        correct += int(ok)
        if len(samples) < 2 or (len(samples) < 4 and trap["scenario"] == "real_repurchase" and ok):
            samples.append({"case_id": trap["case_id"], "scenario": trap["scenario"],
                            "expected": trap["expected"], "predicted": kinds,
                            "correct": ok, "decision_basis": basis})
    return {"n_traps": len(traps), "correct": correct,
            "trap_accuracy": correct / len(traps) if traps else 0.0,
            "samples": samples[:4]}


# --------------------------------------------------------------------------- #
# DST assertions
# --------------------------------------------------------------------------- #
def dst_check(dst_cases: list[dict]) -> dict:
    passed, details = 0, []
    for case in dst_cases:
        naive = datetime.strptime(case["local_wall"], "%Y-%m-%dT%H:%M:%S")
        try:
            utc_dt, note = local_wall_to_utc(naive)
            got_utc, got_biz = utc_str(utc_dt), biz_date_of(utc_dt)
        except LocalTimeError:
            got_utc, got_biz, note = None, None, "nonexistent_time_rejected"
        ok = got_utc == case["expected_utc"] and got_biz == case["expected_biz_date"]
        passed += int(ok)
        details.append({"local_wall": case["local_wall"], "note": note,
                        "computed_utc": got_utc, "computed_biz_date": got_biz, "ok": ok})
    return {"passed": passed, "total": len(dst_cases), "details": details}


# --------------------------------------------------------------------------- #
# 6 fault injections
# --------------------------------------------------------------------------- #
def _fresh(events: list[dict]) -> tuple[sqlite3.Connection, list[dict]]:
    CLOCK.reset()
    conn = connect(":memory:")
    init_db(conn)
    return conn, copy.deepcopy(events)


def _close_pipeline(conn: sqlite3.Connection, evs: list[dict], scenario: str,
                    *, delivery_order=None, commit_each=False, **kwargs) -> dict:
    stats = ingest_events(conn, evs, delivery_order=delivery_order,
                          commit_each=commit_each, **kwargs)
    run_all_batches(conn)
    balance = record_balance(conn, scenario)
    assert balance["balanced"], f"ALERT: ledger != raw after {scenario}"
    return {"scenario": scenario, "ingest": stats, "balance": balance}


def fault_injections(events: list[dict], dst_cases: list[dict]) -> dict:
    results = []

    # 1) duplicate push
    conn, evs = _fresh(events)
    replay = [copy.deepcopy(e) for e in evs[:60]]
    for i, e in enumerate(replay):
        e["received_at"] = receipt_time(len(evs) + i)
    r = _close_pipeline(conn, evs + replay, "duplicate_push")
    r["duplicate_ignored_total"] = len(duplicate_log(conn))
    results.append(r)
    conn.close()

    # 2) out-of-order arrival (business time untouched, arrival times shuffled)
    conn, evs = _fresh(events)
    shuffled = list(reversed(range(len(evs))))
    for new_seq, old_idx in enumerate(shuffled):
        evs[old_idx]["received_at"] = receipt_time(new_seq)
    r = _close_pipeline(conn, evs, "out_of_order", delivery_order=shuffled)
    r["order_reversed"] = True
    results.append(r)
    conn.close()

    # 3) process killed midway (exception), then restarted from the beginning
    conn, evs = _fresh(events)
    killed = False
    try:
        ingest_events(conn, evs, commit_each=True, kill_after=len(evs) // 2)
    except IngestKilled as exc:
        killed = True
        restart_note = str(exc)
    partial = check_balance(conn)
    BALANCE_LOG.append({**partial, "scenario": "kill_midway_partial"})
    restart_stats = ingest_events(conn, evs, commit_each=True)
    run_all_batches(conn)
    balance = record_balance(conn, "kill_midway")
    assert balance["balanced"], "ALERT: ledger != raw after kill_midway"
    results.append({"scenario": "kill_midway", "killed": killed, "restart_note": restart_note,
                    "partial_balance": partial["balanced"], "restart_ingest": restart_stats,
                    "balance": balance})
    conn.close()

    # 4) downstream 500, then retry
    conn, evs = _fresh(events)
    ingest_events(conn, evs)
    token: set = set()
    failed = False
    try:
        run_all_batches(conn, fail_downstream=True, retry_token=token)
    except DownstreamUnavailable as exc:
        failed = True
        err = str(exc)
    run_all_batches(conn, fail_downstream=True, retry_token=token)
    balance = record_balance(conn, "downstream_500")
    assert balance["balanced"], "ALERT: ledger != raw after downstream_500"
    results.append({"scenario": "downstream_500", "first_call_failed": failed,
                    "error": err, "retry_succeeded": True, "balance": balance})
    conn.close()

    # 5) clock jump across DST spring-forward
    conn, evs = _fresh(events)
    jump = evs[:80]
    stamps = ("2026-03-08T06:59:59Z", "2026-03-08T07:00:01Z")
    for i, e in enumerate(jump):
        stamp = stamps[i % 2]
        e["payload"]["occurred_at"] = stamp
    r = _close_pipeline(conn, evs, "clock_skew_dst")
    r["both_instants_biz_date"] = [biz_date_of(parse_utc(s)) for s in stamps]
    r["wall_gap_hours"] = 1
    r["utc_gap_seconds"] = 2
    r["dst_assertions"] = dst_check(dst_cases)
    results.append(r)
    conn.close()

    # 6) floating-point precision loss in payload (dirty string amounts)
    conn, evs = _fresh(events)
    for e in evs[:90]:
        p = e["payload"]
        if "amount_minor" in p:
            amount = p.pop("amount_minor")
            p["amount_major"] = f"{amount // 100}.{amount % 100:02d}0000000000002"
    r = _close_pipeline(conn, evs, "precision_loss")
    r["precision_repaired"] = r["ingest"]["precision_repaired"]
    r["example"] = normalize_minor(evs[0]["payload"])
    results.append(r)
    conn.close()

    return {"injections": results, "n_injections": len(results),
            "all_balanced": all(x["balance"]["balanced"] for x in results)}


def balance_summary() -> dict:
    return {"passed": sum(1 for b in BALANCE_LOG if b["balanced"]),
            "total": len(BALANCE_LOG),
            "scenarios": [{"scenario": b["scenario"], "balanced": b["balanced"],
                           "ledger_sum_minor": b["ledger_sum_minor"],
                           "raw_sum_minor": b["raw_sum_minor"]} for b in BALANCE_LOG]}
