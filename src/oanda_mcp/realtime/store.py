"""SQLite state shared by the listener and the MCP server (WAL, short transactions)."""

import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from .config import DEFAULT_BOT, DEFAULT_CHAT, valid_bot, valid_chat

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
"""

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
}


def utcnow() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


class Store:
    def __init__(self, path: Path | str, *, default_recipient=(DEFAULT_BOT, DEFAULT_CHAT)):
        path = Path(path)
        if str(path) != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.path = path
        self.db = sqlite3.connect(str(path), isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA busy_timeout = 5000")
        if str(path) != ":memory:":
            self.db.execute("PRAGMA journal_mode = WAL")
            os.chmod(path, 0o600)
        self.db.executescript(SCHEMA)
        self._migrate()
        if default_recipient:
            self.seed_default_subscription(*default_recipient)

    def _migrate(self):
        """Later parts add tables; every statement is idempotent."""
        for statement in EXTRA_SCHEMA:
            self.db.executescript(statement)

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
        return row["value"] if row else default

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

    # subscriptions ----------------------------------------------------------------------
    def seed_default_subscription(self, bot, chat_id):
        """Seed once per database; an unsubscribed default is never re-added."""
        with self.transaction() as db:
            if self.get_meta("default_subscription_seeded") is not None:
                return
            db.execute(
                "INSERT INTO subscriptions (bot, chat_id, created_at) VALUES (?, ?, ?)",
                (valid_bot(bot), valid_chat(chat_id), utcnow()),
            )
            self.set_meta("default_subscription_seeded", utcnow(), db)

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

    # sent ids and outbox ----------------------------------------------------------------
    def already_sent(self, transaction_ids) -> set[int]:
        ids = [int(value) for value in transaction_ids]
        if not ids:
            return set()
        marks = ",".join("?" * len(ids))
        rows = self.db.execute(
            f"SELECT transaction_id FROM sent WHERE transaction_id IN ({marks})", ids
        ).fetchall()
        return {row["transaction_id"] for row in rows}

    def enqueue(self, db, recipients, subject, body):
        for bot, chat_id in recipients:
            db.execute(
                "INSERT INTO outbox (bot, chat_id, subject, body, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (bot, chat_id, subject, body, utcnow()),
            )

    def commit_group(self, transaction_ids, recipients, subject, body, checkpoint):
        """Queue a message, mark its transactions sent and advance the checkpoint atomically."""
        with self.transaction() as db:
            self.enqueue(db, recipients, subject, body)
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

    def advance_checkpoint(self, checkpoint):
        with self.transaction() as db:
            self._advance(db, checkpoint)

    def queued_messages(self, limit=200):
        rows = self.db.execute("SELECT * FROM outbox ORDER BY id LIMIT ?", (limit,)).fetchall()
        return [dict(row) for row in rows]

    def delivered(self, message_id):
        self.db.execute("DELETE FROM outbox WHERE id = ?", (message_id,))

    def delivery_failed(self, message_id, error, retry_at):
        self.db.execute(
            "UPDATE outbox SET attempts = attempts + 1, next_attempt_at = ?, last_error = ? "
            "WHERE id = ?",
            (retry_at, error[:300], message_id),
        )

    def queued_count(self):
        return self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]

    def oldest_queued(self):
        row = self.db.execute(
            "SELECT created_at, attempts, last_error FROM outbox ORDER BY id LIMIT 1"
        ).fetchone()
        return dict(row) if row else None


EXTRA_SCHEMA: list[str] = []
