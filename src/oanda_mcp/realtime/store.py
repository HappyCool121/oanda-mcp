"""SQLite state shared by the listener and the MCP server (WAL, short transactions).

Invariants the listener relies on:
- `last_transaction_id` (the checkpoint) only moves forward, and only in the same SQLite
  transaction that records every transaction at or below it as sent/queued or dropped.
- `sent` holds only transaction IDs above the checkpoint (pruned on every advance), so it
  is bounded by the listener's in-flight window.
- The outbox is bounded by `max_outbox`. When it is full, transaction processing stops
  (the checkpoint stops) so OANDA can replay later; price alerts, which cannot be
  replayed, are still stored.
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

DEFAULT_MAX_OUTBOX = 5000
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS sent (transaction_id INTEGER PRIMARY KEY, sent_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS subscriptions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    bot TEXT NOT NULL,
    chat_id TEXT,
    event_kinds TEXT,
    instruments TEXT,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    bot TEXT NOT NULL,
    chat_id TEXT,
    subject TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL DEFAULT 0,
    last_error TEXT
);
CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    instrument TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('above', 'below')),
    price TEXT NOT NULL,
    note TEXT,
    expires_at TEXT,
    bot TEXT,
    chat_id TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    closed_at TEXT,
    trigger_bid TEXT,
    trigger_ask TEXT,
    trigger_time TEXT
);
CREATE INDEX IF NOT EXISTS alerts_status ON alerts (status, instrument);
"""

# Columns added after the first schema; added in place on older databases.
OUTBOX_COLUMNS = {
    "event_id": "TEXT",
    "ambiguous": "INTEGER NOT NULL DEFAULT 0",
}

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


class BindingMismatch(RuntimeError):
    """The database belongs to a different OANDA environment or account."""


def utcnow() -> str:
    return iso(datetime.now(UTC))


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


class AlertsMixin:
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
        expires = None
        if expires_at is not None:
            if isinstance(expires_at, str):
                expires_at = datetime.fromisoformat(expires_at.replace("Z", "+00:00"))
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=UTC)
            if expires_at <= datetime.now(UTC):
                raise ValueError("expires_at must be in the future")
            expires = iso(expires_at)
        cursor = self.db.execute(
            "INSERT INTO alerts (instrument, direction, price, note, expires_at, bot, chat_id, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (instrument, direction, str(level), note, expires, bot, chat_id, utcnow()),
        )
        return self.get_alert(cursor.lastrowid)

    def get_alert(self, alert_id):
        row = self.db.execute("SELECT * FROM alerts WHERE id = ?", (alert_id,)).fetchone()
        return dict(row) if row else None

    def expire_alerts(self, now: datetime | None = None):
        stamp = iso(now or datetime.now(UTC))
        return self.db.execute(
            "UPDATE alerts SET status = 'expired', closed_at = ? "
            "WHERE status = 'active' AND expires_at IS NOT NULL AND expires_at <= ?",
            (stamp, stamp),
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

    def trigger_alert(
        self, alert_id, bid, ask, price_time, recipients, subject, body, now=None, event_id=None
    ):
        """Fire once: only the caller that flips an active, unexpired alert to 'triggered'
        queues a message. Expiry is judged at processing time (`now`, wall clock).
        The message is stored even when the outbox is full: a quote cannot be replayed."""
        stamp = iso(now or datetime.now(UTC))
        with self.transaction() as db:
            changed = db.execute(
                "UPDATE alerts SET status = 'triggered', closed_at = ?, trigger_bid = ?, "
                "trigger_ask = ?, trigger_time = ? WHERE id = ? AND status = 'active' "
                "AND (expires_at IS NULL OR expires_at > ?)",
                (stamp, str(bid), str(ask), price_time, alert_id, stamp),
            ).rowcount
            if changed:
                self.enqueue(db, recipients, subject, body, event_id)
        return changed > 0


class Store(AlertsMixin):
    def __init__(self, path: Path | str, *, max_outbox: int = DEFAULT_MAX_OUTBOX):
        """Opening never seeds a subscription; only the listener's startup does."""
        path = Path(path)
        if str(path) != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.path = path
        self.max_outbox = max_outbox
        self.db = sqlite3.connect(str(path), isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA busy_timeout = 5000")
        if str(path) != ":memory:":
            self.db.execute("PRAGMA journal_mode = WAL")
            os.chmod(path, 0o600)
        self.db.executescript(SCHEMA)
        existing = {row["name"] for row in self.db.execute("PRAGMA table_info(outbox)")}
        for column, kind in OUTBOX_COLUMNS.items():
            if column not in existing:
                self.db.execute(f"ALTER TABLE outbox ADD COLUMN {column} {kind}")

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

    # binding ----------------------------------------------------------------------------
    @property
    def binding(self) -> str | None:
        return self.get_meta("binding")

    def bind(self, environment: str, account_id: str):
        """Claim this database for one environment and account, or refuse."""
        wanted = binding_for(environment, account_id)
        with self.transaction() as db:
            current = self.get_meta("binding")
            if current is None:
                self.set_meta("binding", wanted, db)
            elif current != wanted:
                raise BindingMismatch(
                    "This listener database belongs to a different OANDA environment or "
                    "account. Use another OANDA_LISTENER_DB."
                )

    def check_binding(self, environment: str, account_id: str):
        current = self.binding
        if current is not None and current != binding_for(environment, account_id):
            raise BindingMismatch(
                "The oanda-listener on this database watches a different OANDA environment "
                "or account than this MCP server."
            )

    # subscriptions ----------------------------------------------------------------------
    def seed_default_subscription(self, bot, chat_id):
        """Seed once per database; an unsubscribed default is never re-added."""
        with self.transaction() as db:
            if self.get_meta("default_subscription_seeded") is not None:
                return False
            db.execute(
                "INSERT INTO subscriptions (bot, chat_id, created_at) VALUES (?, ?, ?)",
                (valid_bot(bot), valid_chat(chat_id), utcnow()),
            )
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
        cursor = self.db.execute(
            "INSERT INTO subscriptions (bot, chat_id, event_kinds, instruments, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                bot,
                chat_id,
                json.dumps(kinds) if kinds else None,
                json.dumps(names) if names else None,
                utcnow(),
            ),
        )
        return self.get_subscription(cursor.lastrowid)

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

    def recipients(self, kinds: set[str], instruments: set[str]):
        """Subscriptions whose filters match; each (bot, chat) appears once."""
        seen, matched = set(), []
        for sub in self.list_subscriptions():
            if sub["event_kinds"] and not kinds & set(sub["event_kinds"]):
                continue
            # Account-wide events (no instrument, e.g. margin calls) pass instrument filters.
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

    def enqueue(self, db, recipients, subject, body, event_id=None):
        for bot, chat_id in recipients:
            db.execute(
                "INSERT INTO outbox (bot, chat_id, subject, body, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (bot, chat_id, subject, body, utcnow(), event_id),
            )

    def outbox_room(self) -> int:
        return self.max_outbox - self.queued_count()

    def commit_group(self, transaction_ids, recipients, subject, body, checkpoint, event_id=None):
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
        """The oldest queued row of each recipient, if it is due. Per-recipient order is
        kept, and one blocked recipient never hides another's messages."""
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
            "SELECT created_at, attempts, last_error FROM outbox ORDER BY id LIMIT 1"
        ).fetchone()
        return dict(row) if row else None

    def backlog(self):
        rows = self.db.execute(
            "SELECT bot, chat_id, COUNT(*) AS queued, MIN(created_at) AS oldest, "
            "MAX(attempts) AS max_attempts, SUM(ambiguous) AS ambiguous "
            "FROM outbox GROUP BY bot, IFNULL(chat_id, '') ORDER BY MIN(id)"
        ).fetchall()
        return [dict(row) for row in rows]

    # check-stale marker -----------------------------------------------------------------
    def claim_outage(self, outage: str) -> bool:
        """Atomically record that `outage` was reported; False if already reported."""
        with self.transaction() as db:
            if self.get_meta("stale_alerted_for") == outage:
                return False
            self.set_meta("stale_alerted_for", outage, db)
        return True

    def clear_outage_unless(self, outage: str):
        with self.transaction() as db:
            current = self.get_meta("stale_alerted_for")
            if current is not None and current != outage:
                self.set_meta("stale_alerted_for", None, db)
