"""Deterministic synthetic dataset generator (fixed seed, stdlib only).

Covers: normal traffic, boundary cases, dirty payloads, 5-class labeled
discrepancy evaluation set, repeat-charge vs real-repurchase traps, and the
US DST transition day. Generates no floats: all money is integer minor units.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

from schema import KINDS, SOURCES, biz_date_of, local_wall_to_utc, receipt_time, utc_str

UTC = timezone.utc
SEED = 20261214
N_PROD = 2400
DIFF_RATE = 0.004  # ~0.4%, matches the production story
BUSINESS_BASE = datetime(2026, 3, 8, 5, 0, 0, tzinfo=UTC)  # local 2026-03-08 00:00 EST
DST_START_UTC = "2026-03-08T07:00:00Z"  # 02:00 EST -> 03:00 EDT

SOURCE_META = {
    "orders": ("ORD", "ACC-MERCHANT-01", "DEBIT"),
    "gateway": ("GW", "ACC-GATEWAY-01", "CREDIT"),
    "bank": ("BK", "ACC-BANK-01", "DEBIT"),
}


def _event(source: str, external_id: str, payload: dict, seq: int) -> dict:
    """An event as delivered. payload is kept as-is; ingest writes it verbatim."""
    return {
        "source": source,
        "external_id": external_id,
        "payload": payload,
        "received_at": receipt_time(seq),
        "receive_seq": seq,
    }


def _payload(tx: dict, source: str, amount: int, status: str = "SUCCESS",
             flags: dict | None = None, dirty: bool = False,
             occurred_shift: int = 0) -> dict:
    prefix, account, direction = SOURCE_META[source]
    occurred = utc_str(tx["occurred"] + timedelta(seconds=occurred_shift))
    body = {
        "external_id": prefix + "-" + tx["key"],
        "txn_key": tx["key"],
        "occurred_at": occurred,
        "currency": "CNY",
        "status": status,
        "account_id": account,
        "direction": direction,
        "channel": tx["channel"],
    }
    if dirty:
        # Simulates a JSON producer that serialized a float as a string.
        body["amount_major"] = f"{amount // 100}.{amount % 100:02d}0000000000002"
    else:
        body["amount_minor"] = amount
    if flags:
        body["flags"] = flags
    return body


def _tx(key: str, index: int, rng: random.Random) -> dict:
    return {
        "key": key,
        "occurred": BUSINESS_BASE + timedelta(seconds=index * 30 + rng.randint(0, 3)),
        "amount": rng.randint(199, 999999),
        "channel": rng.choice(["APP", "WEB", "MINI_PROGRAM", "POS"]),
    }


def _three_source_events(tx: dict, seq_start: int, *, kind: str | None = None,
                         rng: random.Random | None = None,
                         dirty_source: str | None = None) -> tuple[list[dict], int]:
    """Build the 3-source record group for one transaction, optionally corrupted
    into one of the 5 discrepancy classes. Returns (events, next_seq)."""
    seq = seq_start
    events: list[dict] = []
    amount = tx["amount"]

    bank_amount = amount
    bank_status = "SUCCESS"
    flags = None
    missing_source: str | None = None
    dup_source: str | None = None
    if kind == "MISSING":
        missing_source = "bank"
    elif kind == "DUPLICATE":
        dup_source = "gateway"
    elif kind == "AMOUNT_MISMATCH":
        bank_amount = amount - (amount % 7 + 1)  # fee / rounding delta, integer cents
    elif kind == "STATUS_MISMATCH":
        bank_status = "FAILED"  # gateway timeout but bank actually failed / vice versa
    elif kind == "UNATTRIBUTED":
        flags = {"opaque_signal": "BANK_MEMO_UNMATCHED", "settlement_ref": "???"}

    for source in SOURCES:
        if source == missing_source:
            continue
        src_amount = bank_amount if source == "bank" else amount
        src_status = bank_status if source == "bank" else "SUCCESS"
        src_flags = flags if source == "bank" and flags else None
        payload = _payload(tx, source, src_amount, src_status, src_flags,
                           dirty=(dirty_source == source))
        ext_id = payload["external_id"]
        events.append(_event(source, ext_id, payload, seq))
        seq += 1
        if source == dup_source:
            # Exact duplicate push of the same (source, external_id), 1s later.
            dup_payload = dict(payload)
            dup_payload["occurred_at"] = utc_str(tx["occurred"] + timedelta(seconds=1))
            events.append(_event(source, ext_id, dup_payload, seq))
            seq += 1
    return events, seq


def _trap_repeat_charge(case_id: str, index: int, rng: random.Random,
                        seq: int) -> tuple[list[dict], dict, int]:
    """Trap A: a genuine duplicate charge. Same external_id, same amount, <3s."""
    tx = _tx("TR" + case_id[-4:], index, rng)
    events, seq = _three_source_events(tx, seq, kind="DUPLICATE", rng=rng)
    return events, {
        "case_id": case_id, "scenario": "repeat_charge", "expected": "DUPLICATE",
        "txn_keys": [tx["key"]], "amount_minor": tx["amount"], "gap_seconds": 1,
        "external_ids_unique": False,
    }, seq


def _trap_real_repurchase(case_id: str, index: int, rng: random.Random,
                          seq: int, shared_amount: int | None = None
                          ) -> tuple[list[dict], dict, int]:
    """Trap B: user really bought twice within 2s. Different external_id, same amount."""
    tx_a = _tx("TA" + case_id[-4:], index, rng)
    tx_b = _tx("TB" + case_id[-4:], index, rng)
    amount = shared_amount if shared_amount is not None else rng.randint(199, 999999)
    tx_a["amount"] = amount
    tx_b["amount"] = amount
    tx_b["occurred"] = tx_a["occurred"] + timedelta(seconds=2)
    ev_a, seq = _three_source_events(tx_a, seq)
    ev_b, seq = _three_source_events(tx_b, seq)
    return ev_a + ev_b, {
        "case_id": case_id, "scenario": "real_repurchase", "expected": "NONE",
        "txn_keys": [tx_a["key"], tx_b["key"]], "amount_minor": amount,
        "gap_seconds": 2, "external_ids_unique": True,
    }, seq


# Hard cases for the labeled evaluation set: the INPUT is dirty / ambiguous but
# the gold label stays the true business cause. This is what makes the confusion
# matrix non-trivial (rules genuinely lose some cases instead of grading itself).
NOISE_PLAN = {
    "UNATTRIBUTED": {2: "amount_delta_1", 7: "amount_delta_1",
                     13: "amount_delta_1", 19: "drop_flags"},
    "STATUS_MISMATCH": {3: "drop_bank", 9: "drop_bank", 17: "drop_bank"},
    "AMOUNT_MISMATCH": {4: "drop_bank", 11: "align_amount"},
    "DUPLICATE": {16: "split_duplicate_id", 19: "split_duplicate_id", 22: "split_duplicate_id"},
    "MISSING": {},
}


def _apply_eval_noise(evs: list[dict], kind: str, c: int) -> list[dict]:
    noise = NOISE_PLAN.get(kind, {}).get(c)
    if not noise:
        return evs
    if noise == "amount_delta_1":
        for e in evs:
            if e["source"] == "bank" and "amount_minor" in e["payload"]:
                e["payload"]["amount_minor"] -= 1
    elif noise == "drop_bank":
        evs = [e for e in evs if e["source"] != "bank"]
    elif noise == "align_amount":
        base = next(e["payload"]["amount_minor"] for e in evs if e["source"] == "orders")
        for e in evs:
            if e["source"] == "bank":
                e["payload"]["amount_minor"] = base
    elif noise == "drop_flags":
        for e in evs:
            e["payload"].pop("flags", None)
    elif noise == "split_duplicate_id":
        seen = set()
        for e in evs:
            if e["external_id"] in seen:
                new_id = e["external_id"] + "-R2"
                e["external_id"] = new_id
                e["payload"]["external_id"] = new_id
            seen.add(e["external_id"])
    return evs


def build_dataset(seed: int = SEED, n_prod: int = N_PROD) -> dict:
    rng = random.Random(seed)
    # ---------------- production batch: 2400 txns, ~0.4% discrepancies ------ #
    prod_events: list[dict] = []
    prod_labels: dict[str, str] = {}
    seq = 0
    n_diff = max(5, round(n_prod * DIFF_RATE))
    diff_indices = set(rng.sample(range(n_prod), n_diff))
    diff_kinds = [KINDS[i % len(KINDS)] for i in range(n_diff)]
    rng.shuffle(diff_kinds)
    # boundary / dirty data positions (a handful of exact-integer-edge cases)
    boundary = {7: 1, 19: 99999999, 41: 199}
    dirty_indices = {103, 617, 1409}
    for i in range(n_prod):
        tx = _tx(f"P{i:05d}", i, rng)
        if i in boundary:
            tx["amount"] = boundary[i]
        kind = diff_kinds[list(sorted(diff_indices)).index(i)] if i in diff_indices else None
        dirty = "bank" if i in dirty_indices else None
        evs, seq = _three_source_events(tx, seq, kind=kind, rng=rng, dirty_source=dirty)
        prod_events.extend(evs)
        if kind:
            prod_labels[tx["key"]] = kind
    # DST transition-day transactions: one instant on each side of 02:00->03:00.
    dst_txns = []
    for j, stamp in enumerate(("2026-03-08T06:59:59Z", "2026-03-08T07:00:01Z")):
        tx = {"key": f"DST{j:02d}",
              "occurred": datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC),
              "amount": 5000 + j, "channel": "APP"}
        evs, seq = _three_source_events(tx, seq)
        prod_events.extend(evs)
        dst_txns.append({"txn_key": tx["key"], "occurred_at": stamp})

    # ---------------- labeled evaluation set: 120 diffs + 15 clean traps ----- #
    eval_events: list[dict] = []
    eval_labels: dict[str, str] = {}
    traps: list[dict] = []
    seq = 0
    index = 0
    for kind in KINDS:
        for c in range(24):
            if kind == "DUPLICATE" and c < 15:
                evs, trap, seq = _trap_repeat_charge(f"TRAP-{len(traps):04d}", index, rng, seq)
                traps.append(trap)
                eval_events.extend(evs)
                for k in trap["txn_keys"]:
                    eval_labels[k] = "DUPLICATE"
            else:
                tx = _tx(f"E{kind[:2]}{c:03d}", index, rng)
                evs, seq = _three_source_events(tx, seq, kind=kind, rng=rng)
                evs = _apply_eval_noise(evs, kind, c)
                eval_events.extend(evs)
                eval_labels[tx["key"]] = kind
            index += 1
    # 15 real-repurchase traps: paired with the 15 repeat-charge traps by amount.
    for n in range(15):
        partner = traps[n]["amount_minor"]
        evs, trap, seq = _trap_real_repurchase(f"TRAP-{len(traps):04d}", index, rng, seq,
                                              shared_amount=partner)
        traps.append(trap)
        eval_events.extend(evs)
        for k in trap["txn_keys"]:
            eval_labels[k] = "NONE"
        index += 1

    # ---------------- DST assertions (local wall -> UTC -> business day) ----- #
    dst_cases = [
        {"local_wall": "2026-03-08T01:59:59", "expected_utc": "2026-03-08T06:59:59Z",
         "expected_biz_date": "2026-03-08", "note": "last EST second before spring forward"},
        {"local_wall": "2026-03-08T03:00:01", "expected_utc": "2026-03-08T07:00:01Z",
         "expected_biz_date": "2026-03-08", "note": "first EDT second after spring forward"},
        {"local_wall": "2026-11-01T01:30:00", "expected_utc": "2026-11-01T05:30:00Z",
         "expected_biz_date": "2026-11-01", "note": "ambiguous fall-back hour"},
        {"local_wall": "2026-03-08T02:30:00", "expected_utc": None,
         "expected_biz_date": None, "note": "nonexistent wall time in spring gap"},
    ]
    for case in dst_cases:
        case["computed_biz_date"] = biz_date_of(
            datetime.strptime(case["expected_utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        ) if case["expected_utc"] else None

    return {
        "config": {
            "seed": seed, "n_prod_txns": n_prod, "diff_rate": DIFF_RATE,
            "local_tz": "America/New_York (self-contained US 2007+ DST rule)",
            "utc_storage": True, "dst_start_utc": DST_START_UTC,
            "n_prod_events": len(prod_events), "n_eval_events": len(eval_events),
            "n_labeled_diffs": sum(1 for v in eval_labels.values() if v != "NONE"),
            "n_traps": len(traps),
            "n_eval_noisy_cases": sum(len(v) for v in NOISE_PLAN.values()),
        },
        "prod": {"events": prod_events, "labels": prod_labels, "dst_txns": dst_txns},
        "eval": {"events": eval_events, "labels": eval_labels},
        "traps": traps,
        "dst_cases": dst_cases,
    }
