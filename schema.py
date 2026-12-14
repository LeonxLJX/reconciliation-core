"""P1 reconciliation core: SQLite schema, deterministic clock, UTC/business-date
helpers (incl. a self-contained US DST rule), and integer-minor money handling.

Only the Python standard library is used. All money is an int in minor units
("cents"); floats are rejected by the normalizer on purpose.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN

UTC = timezone.utc

# A deterministic clock base. Nothing in this project calls datetime.now(),
# so two independent full runs produce byte-identical output.
CLOCK_BASE = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)
RECEIPT_BASE = datetime(2026, 3, 7, 0, 0, 0, tzinfo=UTC)

KINDS = ("MISSING", "DUPLICATE", "AMOUNT_MISMATCH", "STATUS_MISMATCH", "UNATTRIBUTED")
KIND_CN = {
    "MISSING": "漏单",
    "DUPLICATE": "重单",
    "AMOUNT_MISMATCH": "金额不符",
    "STATUS_MISMATCH": "状态不一致",
    "UNATTRIBUTED": "无法归因",
}
SOURCES = ("orders", "gateway", "bank")
# Sign of a source's contribution to the ledger, in integer minor units.
# order receivable (+) -> gateway clearing (-) -> bank settlement (+).
SOURCE_SIGN = {"orders": 1, "gateway": -1, "bank": 1,
               "reversal": 1, "adjustment": 1}


class DeterministicClock:
    """Monotonic fake wall clock; reset() before every independent full run."""

    def __init__(self, base: datetime = CLOCK_BASE):
        self.base = base
        self.tick = 0

    def reset(self) -> None:
        self.tick = 0

    def now(self) -> datetime:
        value = self.base + timedelta(seconds=self.tick)
        self.tick += 1
        return value

    def now_str(self) -> str:
        return utc_str(self.now())


CLOCK = DeterministicClock()


# --------------------------------------------------------------------------- #
# Time helpers. Everything is stored as an explicit UTC string.
# --------------------------------------------------------------------------- #
def utc_str(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def receipt_time(seq: int) -> str:
    """Deterministic received_at for the seq-th delivered event."""
    return utc_str(RECEIPT_BASE + timedelta(seconds=seq))


def _nth_sunday(year: int, month: int, n: int) -> date:
    first = date(year, month, 1)
    return first + timedelta(days=(6 - first.weekday()) % 7 + 7 * (n - 1))


def dst_start(year: int) -> datetime:
    """US DST starts 02:00 local standard time on the 2nd Sunday of March."""
    return datetime.combine(_nth_sunday(year, 3, 2), time(2, 0))


def dst_end(year: int) -> datetime:
    """US DST ends 02:00 local daylight time on the 1st Sunday of November."""
    return datetime.combine(_nth_sunday(year, 11, 1), time(2, 0))


class LocalTimeError(ValueError):
    pass


def utc_offset_hours(utc_dt: datetime) -> int:
    """Offset (-5 EST / -4 EDT) applicable to an UTC instant, DST-aware."""
    utc_dt = utc_dt.astimezone(UTC)
    edt_wall = (utc_dt - timedelta(hours=4)).replace(tzinfo=None)
    return -4 if dst_start(utc_dt.year) <= edt_wall < dst_end(utc_dt.year) else -5


def local_wall_to_utc(wall: datetime):
    """Convert a naive local wall time to UTC; reports DST anomalies.

    Returns (utc_datetime, note). Spring-forward nonexistent wall times raise
    LocalTimeError; fall-back ambiguous wall times are resolved to the first
    (daylight) occurrence and flagged, which is exactly the case the DST fault
    injection exercises.
    """
    wall = wall.replace(tzinfo=None)
    start, end = dst_start(wall.year), dst_end(wall.year)
    note = "standard"
    if start <= wall < end:
        offset = -4
        note = "daylight"
    elif start <= wall + timedelta(hours=1) < end and start.hour == 2 and wall.hour < 2:
        offset = -5  # defensive, not reachable for the 2007+ rule
    else:
        offset = -5
    if start <= wall < start + timedelta(hours=1):
        raise LocalTimeError(f"nonexistent local wall time in spring-forward gap: {wall}")
    # Fall-back hour 01:00-01:59 occurs twice (EDT then EST).
    if end - timedelta(hours=1) <= wall < end and wall.hour == 1:
        offset = -4
        note = "ambiguous_fall_back_resolved_to_first_occurrence"
    return (wall - timedelta(hours=offset)).replace(tzinfo=UTC), note


def biz_date_of(utc_dt: datetime) -> str:
    """Business day cut is computed in local (DST-aware) time, never in UTC."""
    return (utc_dt.astimezone(UTC) + timedelta(hours=utc_offset_hours(utc_dt))).date().isoformat()


def biz_date_of_str(utc_text: str) -> str:
    return biz_date_of(parse_utc(utc_text))


# --------------------------------------------------------------------------- #
# Money: integer minor units only.
# --------------------------------------------------------------------------- #
class MoneyError(ValueError):
    pass


def normalize_minor(payload: dict) -> tuple[int, str | None]:
    """Normalize one raw payload to integer minor units. Never produces a float.

    Returns (minor, repair_note). repair_note is non-None when a dirty
    floating-point-looking amount was deterministically repaired from a string
    via Decimal (fault injection: precision loss).
    """
    raw = None
    if "amount_minor" in payload:
        raw = payload["amount_minor"]
        if isinstance(raw, bool) or isinstance(raw, float):
            raise MoneyError(f"float/bool amount_minor forbidden: {raw!r}")
        if isinstance(raw, int):
            return raw, None
        if isinstance(raw, str):
            return int(Decimal(raw).quantize(Decimal(1), rounding=ROUND_HALF_EVEN)), "string_amount_minor_quantized"
    for key in ("amount_major", "amount_str", "amount"):
        if key in payload:
            raw = payload[key]
            if isinstance(raw, float):
                raise MoneyError(f"float {key} forbidden: {raw!r}")
            break
    if raw is None:
        raise MoneyError("no amount field in payload")
    try:
        decimal_value = Decimal(str(raw)) * Decimal(100)
    except (InvalidOperation, ValueError) as exc:
        raise MoneyError(f"unparsable amount {raw!r}") from exc
    quantized = decimal_value.quantize(Decimal(1), rounding=ROUND_HALF_EVEN)
    note = None
    if quantized != decimal_value:
        note = f"precision_repaired_from={raw!r}"
    return int(quantized), note


def signed_minor(payload: dict, source: str) -> int:
    return SOURCE_SIGN[source] * normalize_minor(payload)[0]


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def stable_hash(obj) -> str:
    return sha256_text(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False))


def canonical_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


# --------------------------------------------------------------------------- #
# Schema
# --------------------------------------------------------------------------- #
DDL = """
CREATE TABLE IF NOT EXISTS accounts (
  id          TEXT PRIMARY KEY,
  name        TEXT NOT NULL,
  currency    TEXT NOT NULL,
  type        TEXT NOT NULL,
  created_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS raw_events (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  source       TEXT NOT NULL,
  external_id  TEXT NOT NULL,
  payload      TEXT NOT NULL,           -- verbatim JSON, never transformed
  occurred_at  TEXT NOT NULL,           -- business time, UTC
  received_at  TEXT NOT NULL,           -- arrival time, UTC
  created_at   TEXT NOT NULL,
  UNIQUE (source, external_id)         -- idempotency key
);
CREATE TABLE IF NOT EXISTS ledger_entries (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  entry_key     TEXT NOT NULL UNIQUE,  -- append-only idempotency key
  account_id    TEXT NOT NULL,
  amount_minor  INTEGER NOT NULL,      -- signed integer minor units
  currency      TEXT NOT NULL,
  direction     TEXT NOT NULL,         -- DEBIT / CREDIT / REVERSAL
  biz_date      TEXT NOT NULL,
  ref_event_id  INTEGER NOT NULL,
  created_at    TEXT NOT NULL,
  FOREIGN KEY (ref_event_id) REFERENCES raw_events(id)
);
CREATE TABLE IF NOT EXISTS settlement_batches (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  biz_date     TEXT NOT NULL,
  status       TEXT NOT NULL,
  opened_at    TEXT NOT NULL,
  closed_at    TEXT,
  input_hash   TEXT NOT NULL,
  output_hash  TEXT,
  created_at   TEXT NOT NULL,
  UNIQUE (biz_date, input_hash)
);
CREATE TABLE IF NOT EXISTS discrepancies (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  batch_id       INTEGER NOT NULL,
  txn_key        TEXT NOT NULL,
  dedup_key      TEXT NOT NULL UNIQUE,
  kind           TEXT NOT NULL,
  amount_minor   INTEGER NOT NULL,
  evidence_json  TEXT NOT NULL,
  status         TEXT NOT NULL,
  owner          TEXT,
  created_at     TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS resolutions (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  discrepancy_id   INTEGER NOT NULL,
  path             TEXT NOT NULL,
  note             TEXT NOT NULL,
  resolved_at      TEXT NOT NULL,
  resolved_by      TEXT NOT NULL,
  created_at       TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ingest_audit (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  source       TEXT NOT NULL,
  external_id  TEXT NOT NULL,
  action       TEXT NOT NULL,          -- accepted / duplicate_ignored / precision_repaired
  detail       TEXT,
  created_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_raw_source ON raw_events(source);
CREATE INDEX IF NOT EXISTS idx_ledger_biz ON ledger_entries(biz_date);
CREATE INDEX IF NOT EXISTS idx_disc_batch ON discrepancies(batch_id);
"""

ACCOUNTS = (
    ("ACC-MERCHANT-01", "主商户应收户", "CNY", "merchant_receivable"),
    ("ACC-GATEWAY-01", "支付网关清算户", "CNY", "gateway_clearing"),
    ("ACC-BANK-01", "银行结算户", "CNY", "bank_settlement"),
    ("ACC-SUSPENSE-01", "差异挂账户", "CNY", "suspense"),
)


def connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = DELETE")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(DDL)
    for row in ACCOUNTS:
        conn.execute(
            "INSERT OR IGNORE INTO accounts(id,name,currency,type,created_at) VALUES(?,?,?,?,?)",
            (row[0], row[1], row[2], row[3], utc_str(CLOCK_BASE)),
        )
    conn.commit()
