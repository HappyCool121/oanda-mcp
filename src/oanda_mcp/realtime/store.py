"""SQLite state shared by the listener and the MCP server (WAL, short transactions).

A database is created once, with its schema version and its OANDA environment+account
binding, in one write transaction. Schema v1 and v2 databases migrate atomically to v3
explicitly via `oanda-listener migrate` or on listener startup (`prepare_store`). Because
schema v3 only adds the listener-only `unprotected_alerts` table, non-migrating opens
(`status`, `check-stale`, and MCP listener tools) also accept schema v2 databases without
mutating them, while still refusing schema v1 and any unversioned or unknown schema.

Invariants the listener relies on:
- `last_transaction_id` (the checkpoint) only moves forward, and only in the same SQLite
  transaction that records every transaction at or below it as queued or dropped.
- `sent` holds only transaction IDs above the checkpoint (pruned on every advance).
- An open gap is never skipped automatically; only an operator-authorized skip moves
  the checkpoint past it.
- Fan-out is bounded by admission: subscriptions never outnumber the outbox capacity,
  and active price alerts are capped. Price alerts have their own independent outbox cap
  and Priority 2 tier so they never starve transaction events or margin emergencies.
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

SCHEMA_VERSION = 3
DEFAULT_MAX_OUTBOX = 5000
DEFAULT_MAX_ALERT_OUTBOX = 200
MIN_ALERT_OUTBOX = 10
MAX_ACTIVE_ALERTS = 50
PRIORITY_CRITICAL = 0
PRIORITY_HIGH = 1
PRIORITY_NORMAL = 2
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
V1_REQUIRED_TABLES = {"meta", "sent", "subscriptions", "outbox", "alerts", "gaps", "incidents"}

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
        last_error TEXT,
        priority INTEGER NOT NULL DEFAULT 1,
        kind TEXT NOT NULL DEFAULT 'tx')""",
    (
        "CREATE INDEX IF NOT EXISTS outbox_recipient_priority "
        "ON outbox (bot, IFNULL(chat_id, ''), priority, id)"
    ),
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
        trigger_time TEXT,
        delayed INTEGER NOT NULL DEFAULT 0)""",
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
    """CREATE TABLE unprotected_alerts (
        trade_id TEXT PRIMARY KEY,
        instrument TEXT,
        alerted_at TEXT NOT NULL)""",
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
    "exit_changed",
    "margin_call",
    "price_alert",
    "unprotected_trade",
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
    delta = value.astimezone(UTC) - EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1000 + delta.microseconds // 1000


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


def _table_columns(db: sqlite3.Connection, table: str) -> set[str]:
    return {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}


def _migrate_v1_to_v2(db: sqlite3.Connection, tables: set[str]):
    """Atomically migrate a schema v1 database to schema v2 inside an active transaction."""
    if not V1_REQUIRED_TABLES <= tables:
        missing = sorted(V1_REQUIRED_TABLES - tables)
        raise StoreError(f"listener schema 1 database is missing tables: {', '.join(missing)}")
    outbox_cols = _table_columns(db, "outbox")
    if "priority" not in outbox_cols:
        db.execute("ALTER TABLE outbox ADD COLUMN priority INTEGER NOT NULL DEFAULT 1")
    if "kind" not in outbox_cols:
        db.execute("ALTER TABLE outbox ADD COLUMN kind TEXT NOT NULL DEFAULT 'tx'")
    db.execute(
        "UPDATE outbox SET priority = ?, kind = 'price_alert' WHERE event_id LIKE 'oanda-alert-%'",
        (PRIORITY_NORMAL,),
    )
    db.execute(
        "UPDATE outbox SET priority = ?, kind = 'listener' WHERE event_id LIKE 'oanda-gap-%'",
        (PRIORITY_CRITICAL,),
    )
    db.execute(
        "CREATE INDEX IF NOT EXISTS outbox_recipient_priority "
        "ON outbox (bot, IFNULL(chat_id, ''), priority, id)"
    )
    alert_cols = _table_columns(db, "alerts")
    if "delayed" not in alert_cols:
        db.execute("ALTER TABLE alerts ADD COLUMN delayed INTEGER NOT NULL DEFAULT 0")
    db.execute("UPDATE meta SET value = '2' WHERE key = 'schema_version'")


def _migrate_v2_to_v3(db: sqlite3.Connection, tables: set[str]):
    """Atomically migrate a schema v2 database to schema v3 inside an active transaction."""
    if not V1_REQUIRED_TABLES <= tables:
        missing = sorted(V1_REQUIRED_TABLES - tables)
        raise StoreError(f"listener schema 2 database is missing tables: {', '.join(missing)}")
    db.execute(
        """CREATE TABLE IF NOT EXISTS unprotected_alerts (
            trade_id TEXT PRIMARY KEY,
            instrument TEXT,
            alerted_at TEXT NOT NULL)"""
    )
    db.execute("UPDATE meta SET value = ? WHERE key = 'schema_version'", (str(SCHEMA_VERSION),))


def migrate_database(path: Path | str, *, binding=None) -> dict:
    """Explicit, idempotent single-transaction migration from schema v1/v2 to v3."""
    resolved = canonical(path)
    if not resolved.exists():
        raise StoreError(f"no listener database at {resolved}; the listener has not started")
    wanted = binding_for(*binding) if binding else None
    db = sqlite3.connect(str(resolved), isolation_level=None, check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout = 10000")
    try:
        db.execute("BEGIN IMMEDIATE")
        try:
            tables = {
                row["name"]
                for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
            }
            if not tables:
                raise StoreError(f"no listener database at {resolved}")
            version = None
            if "meta" in tables:
                row = db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
                version = row["value"] if row else None
            if version not in {"1", "2", str(SCHEMA_VERSION)}:
                raise StoreError(
                    f"{resolved} has listener schema {version or 'unknown'}; this code needs "
                    f"schema {SCHEMA_VERSION}. Move the old file aside and restart."
                )
            current = db.execute("SELECT value FROM meta WHERE key = 'binding'").fetchone()
            if wanted is not None and (current is None or current["value"] != wanted):
                raise BindingMismatch(
                    "This listener database belongs to a different OANDA environment or "
                    "account. Use another OANDA_LISTENER_DB."
                )
            migrated = False
            from_version = int(version)
            if version == "1":
                _migrate_v1_to_v2(db, tables)
                _migrate_v2_to_v3(db, tables)
                migrated = True
            elif version == "2":
                _migrate_v2_to_v3(db, tables)
                migrated = True
            db.execute("COMMIT")
        except BaseException:
            db.execute("ROLLBACK")
            raise
        if migrated:
            db.execute("PRAGMA journal_mode = WAL")
        return {
            "path": str(resolved),
            "migrated": migrated,
            "from_version": from_version,
            "to_version": SCHEMA_VERSION,
        }
    finally:
        db.close()


class Store:
    def __init__(self, path: Path | str, *, binding=None, create=False, migrate=False):
        """Open the listener database.

        binding: (environment, account_id); checked against the database, and stored
        when this call creates it. create=True creates a missing database (schema,
        version and binding in one transaction); without it a missing database is an
        error, so status checks never create or seed anything.
        migrate=True atomically migrates a schema v1 or v2 database to v3 (used by listener
        startup and `oanda-listener migrate`; never by read-only `status`/`check-stale` or
        MCP tools). Non-migrating opens accept schema v2 and v3 while still refusing v1.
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
        wanted = binding_for(*binding) if binding else None
        try:
            if create or migrate:
                with self.transaction() as db:
                    self._check_or_init(db, path, wanted, create=create, migrate=migrate)
                if create:
                    os.chmod(path, 0o600)
            else:
                self._check_readonly(self.db, path, wanted)
            mode = self.db.execute("PRAGMA journal_mode").fetchone()
            if not mode or str(mode[0]).lower() != "wal":
                self.db.execute("PRAGMA journal_mode = WAL")
        except BaseException:
            self.db.close()
            raise

    def _check_readonly(self, db: sqlite3.Connection, path: Path, wanted: str | None):
        tables = {
            row["name"] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        if not tables:
            raise StoreError(f"no listener database at {path}")
        version = None
        if "meta" in tables:
            row = db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
            version = row["value"] if row else None
        if version == "1":
            raise StoreError(
                f"{path} has listener schema 1; this code needs schema {SCHEMA_VERSION}. "
                "Run `oanda-listener migrate` or restart the listener to migrate."
            )
        if version not in {"2", str(SCHEMA_VERSION)}:
            raise StoreError(
                f"{path} has listener schema {version or 'unknown'}; this code needs "
                f"schema {SCHEMA_VERSION}. Move the old file aside and restart."
            )
        current = db.execute("SELECT value FROM meta WHERE key = 'binding'").fetchone()
        if wanted is not None and (current is None or current["value"] != wanted):
            raise BindingMismatch(
                "This listener database belongs to a different OANDA environment or "
                "account. Use another OANDA_LISTENER_DB."
            )

    def _check_or_init(
        self,
        db: sqlite3.Connection,
        path: Path,
        wanted: str | None,
        *,
        create: bool,
        migrate: bool,
    ):
        tables = {
            row["name"] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        if not tables:
            if not create:
                raise StoreError(f"no listener database at {path}")
            for statement in SCHEMA:
                db.execute(statement)
            self.set_meta("schema_version", SCHEMA_VERSION, db)
            self.set_meta("binding", wanted, db)
            self.set_meta("created_at", utcnow(), db)
            return
        version = None
        if "meta" in tables:
            row = db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
            version = row["value"] if row else None
        if version in {"1", "2"}:
            current = db.execute("SELECT value FROM meta WHERE key = 'binding'").fetchone()
            if wanted is not None and (current is None or current["value"] != wanted):
                raise BindingMismatch(
                    "This listener database belongs to a different OANDA environment or "
                    "account. Use another OANDA_LISTENER_DB."
                )
            if not migrate:
                if version == "2":
                    # Schema v3 only adds listener-only unprotected_alerts; non-migrating
                    # callers (MCP tools, status, check-stale) can safely read/write v2.
                    return
                raise StoreError(
                    f"{path} has listener schema 1; this code needs schema {SCHEMA_VERSION}. "
                    "Run `oanda-listener migrate` or restart the listener to migrate."
                )
            if version == "1":
                _migrate_v1_to_v2(db, tables)
            _migrate_v2_to_v3(db, tables)
            return
        if version != str(SCHEMA_VERSION):
            raise StoreError(
                f"{path} has listener schema {version or 'unknown'}; this code needs "
                f"schema {SCHEMA_VERSION}. Move the old file aside and restart."
            )
        current = db.execute("SELECT value FROM meta WHERE key = 'binding'").fetchone()
        if wanted is not None and (current is None or current["value"] != wanted):
            raise BindingMismatch(
                "This listener database belongs to a different OANDA environment or "
                "account. Use another OANDA_LISTENER_DB."
            )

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
    def get_meta(self, key, default=None, db=None):
        row = (db or self.db).execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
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
        """The running listener's transaction outbox capacity (persisted at its startup)."""
        return int(self.get_meta("max_outbox", DEFAULT_MAX_OUTBOX))

    @property
    def max_alert_outbox(self) -> int:
        """The running listener's independent price-alert outbox cap."""
        return int(self.get_meta("max_alert_outbox", DEFAULT_MAX_ALERT_OUTBOX))

    def set_capacity(self, max_outbox: int, max_alert_outbox: int | None = None):
        with self.transaction() as db:
            subscriptions = db.execute("SELECT COUNT(*) FROM subscriptions").fetchone()[0]
            if subscriptions > max_outbox:
                raise CapacityError(
                    f"{subscriptions} subscriptions exceed OANDA_LISTENER_MAX_OUTBOX="
                    f"{max_outbox}; one event could never be queued. Raise the cap or "
                    "remove subscriptions."
                )
            self.set_meta("max_outbox", int(max_outbox), db)
            if max_alert_outbox is not None:
                self.set_meta("max_alert_outbox", max(MIN_ALERT_OUTBOX, int(max_alert_outbox)), db)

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

    def enqueue(
        self,
        db,
        recipients,
        subject,
        body,
        event_id,
        *,
        priority: int = PRIORITY_HIGH,
        kind: str = "tx",
    ):
        """Every body starts with a fixed machine-readable line: `event-id: <id>`."""
        if not event_id:
            raise TypeError("every queued message needs a stable event id")
        stamp, ms = utcnow(), now_ms()
        for bot, chat_id in recipients:
            db.execute(
                "INSERT INTO outbox (bot, chat_id, event_id, subject, body, created_at, "
                "created_ms, priority, kind) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    bot,
                    chat_id,
                    event_id,
                    subject,
                    f"event-id: {event_id}\n{body}",
                    stamp,
                    ms,
                    int(priority),
                    kind,
                ),
            )

    def queued_tx_count(self) -> int:
        row = self.db.execute("SELECT COUNT(*) FROM outbox WHERE kind != 'price_alert'").fetchone()
        return row[0]

    def queued_alert_count(self) -> int:
        row = self.db.execute("SELECT COUNT(*) FROM outbox WHERE kind = 'price_alert'").fetchone()
        return row[0]

    def outbox_room(self) -> int:
        """Room for normal transaction messages: queued price alerts never starve transactions."""
        return self.max_outbox - self.queued_tx_count()

    def critical_outbox_room(self, recipient_count: int = 1) -> int:
        """Room for Priority 0 events (margin calls, closeouts, gap incidents): reserves extra
        headroom above max_outbox so emergencies are never blocked by fills or alerts."""
        reserve = max(int(recipient_count) * 4, 20)
        return self.max_outbox + reserve - self.queued_tx_count()

    def commit_group(
        self,
        transaction_ids,
        recipients,
        subject,
        body,
        checkpoint,
        event_id,
        *,
        priority: int = PRIORITY_HIGH,
        kind: str = "tx",
    ):
        """Queue a message, mark its transactions sent and move the checkpoint, atomically."""
        with self.transaction() as db:
            self.enqueue(db, recipients, subject, body, event_id, priority=priority, kind=kind)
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
        """The highest-priority, oldest queued row of each recipient, if it is due.

        Preserves strict chronological order within each priority tier per recipient while
        letting higher-priority messages (e.g. Priority 0 margin calls) preempt lower tiers
        even if a lower-priority message is in retry backoff.
        """
        now = time.time() if now is None else now
        rows = self.db.execute(
            "SELECT id, bot, chat_id, event_id, subject, body, created_at, created_ms, "
            "attempts, next_attempt_at, ambiguous, last_error, priority, kind "
            "FROM ("
            "  SELECT o.*, ROW_NUMBER() OVER ("
            "    PARTITION BY bot, IFNULL(chat_id, '') ORDER BY priority ASC, id ASC"
            "  ) AS rn "
            "  FROM outbox o"
            ") ranked "
            "WHERE rn = 1 AND next_attempt_at <= ? "
            "ORDER BY priority ASC, id ASC",
            (now,),
        ).fetchall()
        return [dict(row) for row in rows]

    def prune_expired_alert_outbox(
        self, ttl_hours: float | None, now_ms_value: int | None = None
    ) -> int:
        """Drop queued price_alert rows older than ttl_hours and record durable drop metrics."""
        if ttl_hours is None or ttl_hours <= 0:
            return 0
        current_ms = now_ms() if now_ms_value is None else int(now_ms_value)
        cutoff_ms = current_ms - int(ttl_hours * 3_600_000)
        with self.transaction() as db:
            deleted = db.execute(
                "DELETE FROM outbox WHERE kind = 'price_alert' AND created_ms <= ?",
                (cutoff_ms,),
            ).rowcount
            if deleted > 0:
                prior = int(self.get_meta("dropped_alert_messages", 0, db=db))
                self.set_meta("dropped_alert_messages", prior + deleted, db)
                self.set_meta("last_alert_drop_at", utcnow(), db)
        return deleted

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

    def authorize_skip_range(self, from_id: int, to_id: int):
        """Atomically authorize skipping a verified-absent range starting at the open gap."""
        from_id, to_id = int(from_id), int(to_id)
        if to_id < from_id:
            raise ValueError("to_id must be >= from_id")
        with self.transaction() as db:
            gap = db.execute(
                "SELECT * FROM gaps WHERE closed_ms IS NULL ORDER BY from_id LIMIT 1"
            ).fetchone()
            if gap is None:
                raise ValueError("there is no open gap to skip")
            if from_id != gap["from_id"]:
                raise ValueError(
                    f"the open gap starts at {gap['from_id']}; skip must start at {gap['from_id']}"
                )
            changed = db.execute(
                "UPDATE gaps SET to_id = ?, skip_authorized_ms = ? "
                "WHERE from_id = ? AND closed_ms IS NULL",
                (to_id, now_ms(), gap["from_id"]),
            ).rowcount
            if changed != 1:
                raise ValueError("the open gap changed while authorizing skip")

    def apply_skipped_gap(
        self,
        from_id: int,
        final_to_id: int,
        resolution: str,
        checkpoint: int | None,
    ) -> bool:
        """Atomically shrink/close an authorized gap, record `last_skipped_range`, and
        advance the checkpoint inside a single BEGIN IMMEDIATE transaction."""
        from_id, final_to_id = int(from_id), int(final_to_id)
        if final_to_id < from_id:
            raise ValueError("final_to_id must be >= from_id")
        with self.transaction() as db:
            changed = db.execute(
                "UPDATE gaps SET to_id = ?, closed_ms = ?, resolution = ? "
                "WHERE from_id = ? AND closed_ms IS NULL AND skip_authorized_ms IS NOT NULL",
                (final_to_id, now_ms(), resolution, from_id),
            ).rowcount
            if changed != 1:
                return False
            self.set_meta("last_skipped_range", f"{from_id}-{final_to_id} skipped by operator", db)
            if checkpoint is not None:
                self._advance(db, checkpoint)
        return True

    def close_skipped_gap(self, from_id: int, to_id: int, resolution: str):
        """Close an authorized gap with its final (possibly shrunk) `to_id`."""
        with self.transaction() as db:
            db.execute(
                "UPDATE gaps SET to_id = ?, closed_ms = ?, resolution = ? "
                "WHERE from_id = ? AND closed_ms IS NULL",
                (int(to_id), now_ms(), resolution, int(from_id)),
            )

    def revoke_and_close_gap(self, from_id: int, resolution: str):
        """Close a gap as recovered and clear any pending skip authorization so the ID is
        never treated as skipped after a restart."""
        with self.transaction() as db:
            db.execute(
                "UPDATE gaps SET skip_authorized_ms = NULL, closed_ms = ?, resolution = ? "
                "WHERE from_id = ? AND closed_ms IS NULL",
                (now_ms(), resolution, int(from_id)),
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

    # unprotected trade alerts (once per trade, persisted across restarts) ---------------
    @staticmethod
    def _require_unprotected_alerts_table(db: sqlite3.Connection):
        row = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'unprotected_alerts'"
        ).fetchone()
        if row is None:
            raise StoreError(
                f"unprotected_alerts table requires listener schema {SCHEMA_VERSION}; "
                "run `oanda-listener migrate` or restart the listener to migrate."
            )

    def claim_unprotected_trade(self, trade_id: str, instrument: str | None = None) -> bool:
        """Record that `trade_id` was alerted as unprotected. True only on first claim."""
        tid = str(trade_id)
        with self.transaction() as db:
            self._require_unprotected_alerts_table(db)
            changed = db.execute(
                "INSERT OR IGNORE INTO unprotected_alerts (trade_id, instrument, alerted_at) "
                "VALUES (?, ?, ?)",
                (tid, instrument, utcnow()),
            ).rowcount
        return changed > 0

    def commit_unprotected_trade_alert(
        self,
        trade_id: str,
        instrument: str | None,
        recipients,
        subject: str,
        body: str,
    ) -> bool:
        """Atomically claim `trade_id` and enqueue its alert once per trade."""
        tid = str(trade_id)
        with self.transaction() as db:
            self._require_unprotected_alerts_table(db)
            changed = db.execute(
                "INSERT OR IGNORE INTO unprotected_alerts (trade_id, instrument, alerted_at) "
                "VALUES (?, ?, ?)",
                (tid, instrument, utcnow()),
            ).rowcount
            if changed > 0 and recipients:
                self.enqueue(
                    db,
                    recipients,
                    subject,
                    body,
                    f"oanda-unprotected-{tid}",
                    priority=PRIORITY_HIGH,
                    kind="unprotected_trade",
                )
        return changed > 0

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

    def expire_alerts(
        self, now: datetime | None = None, *, exclude_instruments: set[str] | None = None
    ):
        moment = to_ms(now) if now else now_ms()
        if exclude_instruments:
            excluded = sorted(exclude_instruments)
            marks = ",".join("?" * len(excluded))
            return self.db.execute(
                "UPDATE alerts SET status = 'expired', closed_at = ? "
                "WHERE status = 'active' AND expires_ms IS NOT NULL AND expires_ms <= ? "
                f"AND instrument NOT IN ({marks})",
                (utcnow(), moment, *excluded),
            ).rowcount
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

    def trigger_alert(
        self,
        alert_id,
        bid,
        ask,
        price_time,
        recipients,
        subject,
        body,
        now=None,
        *,
        delayed: bool = False,
        event_ms: int | None = None,
    ):
        """Fire once. Expiry is compared in integer milliseconds, using `event_ms` for
        delayed candle backfill or the processing time taken AFTER the write lock is held
        (`now` overrides it in tests). Price alerts use their own independent outbox cap
        (`max_alert_outbox`, evicting oldest queued price alerts on overflow) so they are
        stored even when the transaction outbox is full and never starve transactions."""
        with self.transaction() as db:
            if event_ms is not None:
                moment = int(event_ms)
            elif now is not None:
                moment = to_ms(now)
            else:
                moment = now_ms()
            changed = db.execute(
                "UPDATE alerts SET status = 'triggered', closed_at = ?, trigger_bid = ?, "
                "trigger_ask = ?, trigger_time = ?, delayed = ? "
                "WHERE id = ? AND status = 'active' "
                "AND (expires_ms IS NULL OR expires_ms > ?)",
                (utcnow(), str(bid), str(ask), price_time, 1 if delayed else 0, alert_id, moment),
            ).rowcount
            if changed and recipients:
                queued_alerts = db.execute(
                    "SELECT COUNT(*) FROM outbox WHERE kind = 'price_alert'"
                ).fetchone()[0]
                effective_cap = max(self.max_alert_outbox, len(recipients))
                overflow = queued_alerts + len(recipients) - effective_cap
                if overflow > 0:
                    deleted = db.execute(
                        "DELETE FROM outbox WHERE id IN ("
                        "  SELECT id FROM outbox WHERE kind = 'price_alert' "
                        "  ORDER BY id ASC LIMIT ?"
                        ")",
                        (overflow,),
                    ).rowcount
                    if deleted > 0:
                        prior = int(self.get_meta("dropped_alert_messages", 0, db=db))
                        self.set_meta("dropped_alert_messages", prior + deleted, db)
                        self.set_meta("last_alert_drop_at", utcnow(), db)
                self.enqueue(
                    db,
                    recipients,
                    subject,
                    body,
                    f"oanda-alert-{alert_id}",
                    priority=PRIORITY_NORMAL,
                    kind="price_alert",
                )
        return changed > 0
