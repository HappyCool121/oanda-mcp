"""SQLite state shared by the listener and the MCP server (WAL, short transactions).

There is no legacy state to migrate: a database is created once, with its schema
version and its OANDA environment+account binding, in one write transaction. Any
other schema version is refused with a clear error.

Invariants the listener relies on:
- `last_transaction_id` (the checkpoint) only moves forward, and only in the same SQLite
  transaction that records every transaction at or below it as queued or dropped.
- `sent` holds only transaction IDs above the checkpoint (pruned on every advance).
- An open gap is never skipped automatically; only an operator-authorized skip moves
  the checkpoint past it.
- Fan-out is bounded by admission: subscriptions never outnumber the outbox capacity,
  and active price alerts are capped, so one event or alert always fits.
- Times that are compared (alert expiry, outbox age, incidents) are integer epoch ms.
"""

import hashlib
import json
import os
import re
import sqlite3
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from .config import valid_bot, valid_chat

SCHEMA_VERSION = 1
DEFAULT_MAX_OUTBOX = 5000
MAX_ACTIVE_ALERTS = 50
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")

SCHEMA = [
    "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)",
    "CREATE TABLE sent (transaction_id INTEGER PRIMARY KEY, sent_at TEXT NOT NULL)",
    """CREATE TABLE subscriptions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        bot TEXT NOT NULL,
        chat_id TEXT,
        event_kinds TEXT,
        instruments TEXT,
        created_at TEXT NOT NULL)""",
    """CREATE TABLE outbox (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        bot TEXT NOT NULL,
        chat_id TEXT,
        event_id TEXT NOT NULL,
        subject TEXT NOT NULL,
        body TEXT NOT NULL,
        created_at TEXT NOT NULL,
        created_ms INTEGER NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt_at REAL NOT NULL DEFAULT 0,
        ambiguous INTEGER NOT NULL DEFAULT 0,
        last_error TEXT)""",
    """CREATE TABLE alerts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        instrument TEXT NOT NULL,
        direction TEXT NOT NULL CHECK (direction IN ('above', 'below')),
        price TEXT NOT NULL,
        note TEXT,
        expires_at TEXT,
        expires_ms INTEGER,
        bot TEXT,
        chat_id TEXT,
        status TEXT NOT NULL DEFAULT 'active',
        created_at TEXT NOT NULL,
        closed_at TEXT,
        trigger_bid TEXT,
        trigger_ask TEXT,
        trigger_time TEXT)""",
    "CREATE INDEX alerts_status ON alerts (status, instrument)",
    """CREATE TABLE gaps (
        from_id INTEGER PRIMARY KEY,
        to_id INTEGER NOT NULL,
        reason TEXT NOT NULL,
        opened_ms INTEGER NOT NULL,
        skip_authorized_ms INTEGER,
        closed_ms INTEGER,
        resolution TEXT)""",
    "CREATE TABLE incidents (condition TEXT PRIMARY KEY, outage_key TEXT NOT NULL)",
]

# Event kinds a subscription may filter on. Each forwarded message carries one or more.
EVENT_KINDS = {
    "fill",
    "take_profit",
    "stop_loss",
    "trailing_stop",
    "market",
    "limit",
    "stop_entry",
    "market_if_touched",
    "margin_closeout",
    "fill_other",
    "cancel",
    "margin_call",
    "price_alert",
    "listener",
}
ALERT_STATUSES = {"active", "triggered", "cancelled", "expired"}


class StoreError(RuntimeError):
    """The listener database is missing, or has a schema this code does not know."""


class BindingMismatch(StoreError):
    """The database belongs to a different OANDA environment or account."""


class CapacityError(ValueError):
    """Admission refused: fan-out or active alerts would exceed the configured capacity."""


def utcnow() -> str:
    return iso(datetime.now(UTC))


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def to_ms(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return int(value.timestamp() * 1000)


def iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def binding_for(environment: str, account_id: str) -> str:
    """Environment plus a hash of the account ID (the raw ID is never stored)."""
    digest = hashlib.sha256(account_id.encode()).hexdigest()[:16]
    return f"{environment}:{digest}"


def clean_text(value, limit, field):
    if value is None:
        return None
    text = str(value)
    if CONTROL_CHARS.search(text):
        raise ValueError(f"{field} must not contain control characters")
    text = text.strip()
    if len(text) > limit:
        raise ValueError(f"{field} must be at most {limit} characters")
    return text or None


def canonical(path: Path | str) -> Path:
    """One spelling per database file: every symlink (the file's own included) and '..'
    resolved, so aliases of one database share one lock."""
    return Path(path).expanduser().resolve()


class Store:
    def __init__(self, path: Path | str, *, binding=None, create=False):
        """Open the listener database.

        binding: (environment, account_id); checked against the database, and stored
        when this call creates it. create=True creates a missing database (schema,
        version and binding in one transaction); without it a missing database is an
        error, so status checks never create or seed anything.
        """
        path = canonical(path)
        self.path = path
        if not path.exists() and not create:
            raise StoreError(f"no listener database at {path}; the listener has not started")
        if create and binding is None:
            raise StoreError("creating a listener database requires an environment binding")
        if create:
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = sqlite3.connect(str(path), isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA busy_timeout = 10000")
        os.chmod(path, 0o600)
        wanted = binding_for(*binding) if binding else None
        with self.transaction() as db:
            tables = {
                row["name"]
                for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
            }
            if not tables:
                if not create:
                    raise StoreError(f"no listener database at {path}")
                for statement in SCHEMA:
                    db.execute(statement)
                self.set_meta("schema_version", SCHEMA_VERSION, db)
                self.set_meta("binding", wanted, db)
                self.set_meta("created_at", utcnow(), db)
            else:
                version = None
                if "meta" in tables:
                    row = db.execute(
                        "SELECT value FROM meta WHERE key = 'schema_version'"
                    ).fetchone()
                    version = row["value"] if row else None
                if version != str(SCHEMA_VERSION):
                    raise StoreError(
                        f"{path} has listener schema {version or 'unknown'}; this code needs "
                        f"schema {SCHEMA_VERSION}. Move the old file aside and restart."
                    )
                current = db.execute("SELECT value FROM meta WHERE key = 'binding'").fetchone()
                if wanted is not None and current["value"] != wanted:
                    raise BindingMismatch(
                        "This listener database belongs to a different OANDA environment or "
                        "account. Use another OANDA_LISTENER_DB."
                    )
        self.db.execute("PRAGMA journal_mode = WAL")

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield self.db
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        self.db.execute("COMMIT")

    # meta -----------------------------------------------------------------------------
    def get_meta(self, key, default=None):
        row = self.db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row["value"] if row and row["value"] is not None else default

    def set_meta(self, key, value, db=None):
        (db or self.db).execute(
            "INSERT INTO meta (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, None if value is None else str(value)),
        )

    def set_many(self, values: dict):
        with self.transaction() as db:
            for key, value in values.items():
                self.set_meta(key, value, db)

    @property
    def checkpoint(self) -> int | None:
        value = self.get_meta("last_transaction_id")
        return int(value) if value is not None else None

    @property
    def binding(self) -> str | None:
        return self.get_meta("binding")

    # capacity ---------------------------------------------------------------------------
    @property
    def max_outbox(self) -> int:
        """The running listener's capacity (persisted at its startup)."""
        return int(self.get_meta("max_outbox", DEFAULT_MAX_OUTBOX))

    def set_capacity(self, max_outbox: int):
        with self.transaction() as db:
            subscriptions = db.execute("SELECT COUNT(*) FROM subscriptions").fetchone()[0]
            if subscriptions > max_outbox:
                raise CapacityError(
                    f"{subscriptions} subscriptions exceed OANDA_LISTENER_MAX_OUTBOX="
                    f"{max_outbox}; one event could never be queued. Raise the cap or "
                    "remove subscriptions."
                )
            self.set_meta("max_outbox", int(max_outbox), db)

    # subscriptions ----------------------------------------------------------------------
    def _insert_subscription(self, db, bot, chat_id, kinds=None, names=None):
        count = db.execute("SELECT COUNT(*) FROM subscriptions").fetchone()[0]
        if count + 1 > self.max_outbox:
            raise CapacityError(
                f"a subscription beyond {self.max_outbox} (the outbox capacity) could make "
                "one event's fan-out larger than the queue"
            )
        return db.execute(
            "INSERT INTO subscriptions (bot, chat_id, event_kinds, instruments, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                bot,
                chat_id,
                json.dumps(kinds) if kinds else None,
                json.dumps(names) if names else None,
                utcnow(),
            ),
        ).lastrowid

    def seed_default_subscription(self, bot, chat_id):
        """Seed once per database; an unsubscribed default is never re-added."""
        bot, chat_id = valid_bot(bot), valid_chat(chat_id)
        with self.transaction() as db:
            if self.get_meta("default_subscription_seeded") is not None:
                return False
            self._insert_subscription(db, bot, chat_id)
            self.set_meta("default_subscription_seeded", utcnow(), db)
        return True

    def add_subscription(self, bot, chat_id=None, event_kinds=None, instruments=None):
        bot, chat_id = valid_bot(bot), valid_chat(chat_id)
        kinds = sorted({kind.strip().lower() for kind in event_kinds or [] if kind.strip()})
        unknown = set(kinds) - EVENT_KINDS
        if unknown:
            raise ValueError(
                f"Unknown event kinds {sorted(unknown)}; choose from {sorted(EVENT_KINDS)}"
            )
        names = sorted({name.strip().upper() for name in instruments or [] if name.strip()})
        with self.transaction() as db:
            row_id = self._insert_subscription(db, bot, chat_id, kinds, names)
        return self.get_subscription(row_id)

    @staticmethod
    def _subscription(row):
        return {
            "id": row["id"],
            "bot": row["bot"],
            "chat_id": row["chat_id"],
            "event_kinds": json.loads(row["event_kinds"]) if row["event_kinds"] else None,
            "instruments": json.loads(row["instruments"]) if row["instruments"] else None,
            "created_at": row["created_at"],
        }

    def get_subscription(self, subscription_id):
        row = self.db.execute(
            "SELECT * FROM subscriptions WHERE id = ?", (subscription_id,)
        ).fetchone()
        return self._subscription(row) if row else None

    def list_subscriptions(self, bot=None):
        rows = self.db.execute("SELECT * FROM subscriptions ORDER BY id").fetchall()
        subs = [self._subscription(row) for row in rows]
        return [sub for sub in subs if bot is None or sub["bot"] == valid_bot(bot)]

    def remove_subscription(self, subscription_id):
        return (
            self.db.execute("DELETE FROM subscriptions WHERE id = ?", (subscription_id,)).rowcount
            > 0
        )

    def recipients(self, kinds: set[str], instruments: set[str], every=False):
        """Subscriptions whose filters match (every=True ignores filters, for listener
        incidents); each (bot, chat) appears once."""
        seen, matched = set(), []
        for sub in self.list_subscriptions():
            if not every:
                if sub["event_kinds"] and not kinds & set(sub["event_kinds"]):
                    continue
                # Account-wide events (no instrument) pass instrument filters.
                if sub["instruments"] and instruments and not instruments & set(sub["instruments"]):
                    continue
            key = (sub["bot"], sub["chat_id"])
            if key not in seen:
                seen.add(key)
                matched.append(key)
        return matched

    # sent ids, checkpoint and outbox ----------------------------------------------------
    def already_sent(self, transaction_ids) -> set[int]:
        ids = [int(value) for value in transaction_ids]
        if not ids:
            return set()
        marks = ",".join("?" * len(ids))
        rows = self.db.execute(
            f"SELECT transaction_id FROM sent WHERE transaction_id IN ({marks})", ids
        ).fetchall()
        return {row["transaction_id"] for row in rows}

    def enqueue(self, db, recipients, subject, body, event_id):
        """Every body starts with a fixed machine-readable line: `event-id: <id>`."""
        if not event_id:
            raise TypeError("every queued message needs a stable event id")
        stamp, ms = utcnow(), now_ms()
        for bot, chat_id in recipients:
            db.execute(
                "INSERT INTO outbox (bot, chat_id, event_id, subject, body, created_at, "
                "created_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (bot, chat_id, event_id, subject, f"event-id: {event_id}\n{body}", stamp, ms),
            )

    def outbox_room(self) -> int:
        return self.max_outbox - self.queued_count()

    def commit_group(self, transaction_ids, recipients, subject, body, checkpoint, event_id):
        """Queue a message, mark its transactions sent and move the checkpoint, atomically."""
        with self.transaction() as db:
            self.enqueue(db, recipients, subject, body, event_id)
            stamp = utcnow()
            db.executemany(
                "INSERT OR IGNORE INTO sent (transaction_id, sent_at) VALUES (?, ?)",
                [(int(value), stamp) for value in transaction_ids],
            )
            if checkpoint is not None:
                self._advance(db, checkpoint)

    def _advance(self, db, checkpoint):
        current = self.checkpoint
        if current is None or int(checkpoint) > current:
            self.set_meta("last_transaction_id", int(checkpoint), db)
            self.set_meta("checkpoint_ms", now_ms(), db)
            # IDs at or below the checkpoint are never processed again.
            db.execute("DELETE FROM sent WHERE transaction_id <= ?", (int(checkpoint),))

    def advance_checkpoint(self, checkpoint):
        with self.transaction() as db:
            self._advance(db, checkpoint)

    def sent_count(self):
        return self.db.execute("SELECT COUNT(*) FROM sent").fetchone()[0]

    def queued_messages(self, limit=200):
        rows = self.db.execute("SELECT * FROM outbox ORDER BY id LIMIT ?", (limit,)).fetchall()
        return [dict(row) for row in rows]

    def due_heads(self, now=None):
        """The oldest queued row of each recipient, if it is due."""
        now = time.time() if now is None else now
        rows = self.db.execute(
            "SELECT o.* FROM outbox o JOIN (SELECT MIN(id) AS id FROM outbox "
            "GROUP BY bot, IFNULL(chat_id, '')) heads ON heads.id = o.id "
            "WHERE o.next_attempt_at <= ? ORDER BY o.id",
            (now,),
        ).fetchall()
        return [dict(row) for row in rows]

    def delivered(self, message_id):
        self.db.execute("DELETE FROM outbox WHERE id = ?", (message_id,))

    def delivery_failed(self, message_id, error, retry_at, ambiguous=False):
        self.db.execute(
            "UPDATE outbox SET attempts = attempts + 1, next_attempt_at = ?, last_error = ?, "
            "ambiguous = ambiguous + ? WHERE id = ?",
            (retry_at, str(error)[:300], 1 if ambiguous else 0, message_id),
        )

    def queued_count(self):
        return self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]

    def oldest_queued(self):
        row = self.db.execute(
            "SELECT id, created_at, created_ms, attempts, last_error FROM outbox "
            "ORDER BY id LIMIT 1"
        ).fetchone()
        return dict(row) if row else None

    def backlog(self):
        rows = self.db.execute(
            "SELECT bot, chat_id, COUNT(*) AS queued, MIN(created_at) AS oldest, "
            "MAX(attempts) AS max_attempts, SUM(ambiguous) AS ambiguous "
            "FROM outbox GROUP BY bot, IFNULL(chat_id, '') ORDER BY MIN(id)"
        ).fetchall()
        return [dict(row) for row in rows]

    # gaps -------------------------------------------------------------------------------
    def open_gap(self):
        row = self.db.execute(
            "SELECT * FROM gaps WHERE closed_ms IS NULL ORDER BY from_id LIMIT 1"
        ).fetchone()
        return dict(row) if row else None

    def open_gap_range(self, from_id, to_id, reason):
        """Record an unresolved gap. Returns True only the first time a gap starting at
        `from_id` is ever opened: a gap that reopens (closed earlier, or still open) is
        never announced again."""
        with self.transaction() as db:
            existing = db.execute("SELECT * FROM gaps WHERE from_id = ?", (from_id,)).fetchone()
            if existing:
                db.execute(
                    "UPDATE gaps SET to_id = ?, reason = ?, closed_ms = NULL, resolution = NULL "
                    "WHERE from_id = ?",
                    (max(to_id, existing["to_id"]), reason, from_id),
                )
                return False
            db.execute(
                "INSERT OR REPLACE INTO gaps (from_id, to_id, reason, opened_ms) "
                "VALUES (?, ?, ?, ?)",
                (from_id, to_id, reason, now_ms()),
            )
        return True

    def close_gap(self, from_id, resolution):
        self.db.execute(
            "UPDATE gaps SET closed_ms = ?, resolution = ? WHERE from_id = ? AND closed_ms IS NULL",
            (now_ms(), resolution, from_id),
        )

    def is_skipped(self, tx_id) -> bool:
        """True if an operator authorized skipping this ID (kept across restarts)."""
        row = self.db.execute(
            "SELECT 1 FROM gaps WHERE skip_authorized_ms IS NOT NULL AND from_id <= ? "
            "AND to_id >= ?",
            (tx_id, tx_id),
        ).fetchone()
        return row is not None

    def authorize_skip(self, from_id, to_id):
        """Operator decision (`oanda-listener skip-gap`). Only an open gap that starts
        right after the checkpoint can be skipped, and only through its own end."""
        with self.transaction() as db:
            gap = db.execute(
                "SELECT * FROM gaps WHERE closed_ms IS NULL ORDER BY from_id LIMIT 1"
            ).fetchone()
            if gap is None:
                raise ValueError("there is no open gap to skip")
            if int(from_id) != gap["from_id"] or not gap["from_id"] <= int(to_id) <= gap["to_id"]:
                raise ValueError(
                    f"the open gap is {gap['from_id']}-{gap['to_id']}; skip must start at "
                    f"{gap['from_id']} and end inside it"
                )
            db.execute(
                "UPDATE gaps SET skip_authorized_ms = ?, to_id = ? WHERE from_id = ?",
                (now_ms(), int(to_id), gap["from_id"]),
            )

    # incidents (check-stale once-per-outage keys) ---------------------------------------
    def claim_incident(self, condition: str, outage_key: str) -> bool:
        """Atomically record that this outage of `condition` was reported."""
        with self.transaction() as db:
            row = db.execute(
                "SELECT outage_key FROM incidents WHERE condition = ?", (condition,)
            ).fetchone()
            if row and row["outage_key"] == outage_key:
                return False
            db.execute(
                "INSERT INTO incidents (condition, outage_key) VALUES (?, ?) "
                "ON CONFLICT(condition) DO UPDATE SET outage_key = excluded.outage_key",
                (condition, outage_key),
            )
        return True

    def clear_incident(self, condition: str):
        self.db.execute("DELETE FROM incidents WHERE condition = ?", (condition,))

    # alerts -----------------------------------------------------------------------------
    def add_alert(
        self, instrument, direction, price, note=None, expires_at=None, bot=None, chat_id=None
    ):
        if direction not in {"above", "below"}:
            raise ValueError("direction must be 'above' or 'below'")
        try:
            level = Decimal(str(price))
        except InvalidOperation:
            raise ValueError("price must be a number") from None
        if not level.is_finite() or level <= 0:
            raise ValueError("price must be positive")
        if chat_id and not bot:
            raise ValueError("chat_id needs a bot")
        note = clean_text(note, 500, "note")
        bot = valid_bot(bot) if bot else None
        chat_id = valid_chat(chat_id)
        expires, expires_ms = None, None
        if expires_at is not None:
            if isinstance(expires_at, str):
                expires_at = datetime.fromisoformat(expires_at.replace("Z", "+00:00"))
            expires_ms = to_ms(expires_at)
            if expires_ms <= now_ms():
                raise ValueError("expires_at must be in the future")
            expires = iso(expires_at)
        with self.transaction() as db:
            active = db.execute("SELECT COUNT(*) FROM alerts WHERE status = 'active'").fetchone()
            if active[0] >= MAX_ACTIVE_ALERTS:
                raise CapacityError(
                    f"at most {MAX_ACTIVE_ALERTS} active price alerts (they cannot be replayed, "
                    "so their messages are stored even when the outbox is full)"
                )
            row_id = db.execute(
                "INSERT INTO alerts (instrument, direction, price, note, expires_at, "
                "expires_ms, bot, chat_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    instrument,
                    direction,
                    str(level),
                    note,
                    expires,
                    expires_ms,
                    bot,
                    chat_id,
                    utcnow(),
                ),
            ).lastrowid
        return self.get_alert(row_id)

    def get_alert(self, alert_id):
        row = self.db.execute("SELECT * FROM alerts WHERE id = ?", (alert_id,)).fetchone()
        return dict(row) if row else None

    def expire_alerts(self, now: datetime | None = None):
        moment = to_ms(now) if now else now_ms()
        return self.db.execute(
            "UPDATE alerts SET status = 'expired', closed_at = ? "
            "WHERE status = 'active' AND expires_ms IS NOT NULL AND expires_ms <= ?",
            (utcnow(), moment),
        ).rowcount

    def list_alerts(self, status="active"):
        if status in (None, "all"):
            rows = self.db.execute("SELECT * FROM alerts ORDER BY id").fetchall()
        else:
            if status not in ALERT_STATUSES:
                raise ValueError(f"status must be one of {sorted(ALERT_STATUSES)} or all")
            rows = self.db.execute(
                "SELECT * FROM alerts WHERE status = ? ORDER BY id", (status,)
            ).fetchall()
        return [dict(row) for row in rows]

    def cancel_alert(self, alert_id):
        return (
            self.db.execute(
                "UPDATE alerts SET status = 'cancelled', closed_at = ? "
                "WHERE id = ? AND status = 'active'",
                (utcnow(), alert_id),
            ).rowcount
            > 0
        )

    def trigger_alert(self, alert_id, bid, ask, price_time, recipients, subject, body, now=None):
        """Fire once. Expiry is compared in integer milliseconds, with the processing time
        taken AFTER the write lock is held (`now` overrides it only in tests). The message
        is stored even when the outbox is full: a quote cannot be replayed, and active
        alerts are capped at MAX_ACTIVE_ALERTS instead."""
        with self.transaction() as db:
            moment = to_ms(now) if now is not None else now_ms()
            changed = db.execute(
                "UPDATE alerts SET status = 'triggered', closed_at = ?, trigger_bid = ?, "
                "trigger_ask = ?, trigger_time = ? WHERE id = ? AND status = 'active' "
                "AND (expires_ms IS NULL OR expires_ms > ?)",
                (utcnow(), str(bid), str(ask), price_time, alert_id, moment),
            ).rowcount
            if changed:
                self.enqueue(db, recipients, subject, body, f"oanda-alert-{alert_id}")
        return changed > 0
