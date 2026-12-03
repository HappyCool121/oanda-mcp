"""Tests for Item 7: SQLite schema v1 -> v2 migration, independent bounded alert outbox,
priority-tiered delivery preemption, TTL pruning, and health observability."""

import asyncio
import json
import sqlite3
from datetime import UTC, datetime, timedelta

import httpx
import pytest
import respx

from oanda_mcp.config import Settings
from oanda_mcp.realtime import cli
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.delivery import DeliveryResult, deliver_due
from oanda_mcp.realtime.health import check_stale, listener_status
from oanda_mcp.realtime.listener import TransactionListener, prepare_store
from oanda_mcp.realtime.store import (
    PRIORITY_CRITICAL,
    PRIORITY_HIGH,
    SCHEMA_VERSION,
    BindingMismatch,
    Store,
    StoreError,
    binding_for,
    migrate_database,
)
from oanda_mcp.realtime.streaming import ReadOnlyClient, StreamError

from .conftest import ACCOUNT, BASE
from .realtime_helpers import BINDING, FakeClock, FakeResponse, FakeStreamHTTP, fill, store_at

SETTINGS = Settings(api_token="fake-test-token", account_id="test-account")
WEDNESDAY = datetime(2026, 1, 7, 15, 0, tzinfo=UTC)

V1_SCHEMA = [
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


def create_v1_db(path, binding=BINDING):
    db = sqlite3.connect(path)
    for stmt in V1_SCHEMA:
        db.execute(stmt)
    db.execute("INSERT INTO meta (key, value) VALUES ('schema_version', '1')")
    db.execute("INSERT INTO meta (key, value) VALUES ('binding', ?)", (binding_for(*binding),))
    db.execute("INSERT INTO meta (key, value) VALUES ('last_transaction_id', '42')")
    db.execute(
        "INSERT INTO subscriptions (bot, chat_id, created_at) VALUES ('anda', 'c1', '2026-01-01Z')"
    )
    db.execute(
        "INSERT INTO outbox (bot, chat_id, event_id, subject, body, created_at, created_ms) "
        "VALUES ('anda', 'c1', 'oanda-tx-10', 'fill', 'event-id: oanda-tx-10\nb', '2026-01-01Z', 1)"
    )
    db.execute(
        "INSERT INTO outbox (bot, chat_id, event_id, subject, body, created_at, created_ms) "
        "VALUES ('anda', 'c1', 'oanda-alert-5', 'alert', 'event-id: oanda-alert-5\nb', "
        "'2026-01-01Z', 2)"
    )
    db.execute(
        "INSERT INTO outbox (bot, chat_id, event_id, subject, body, created_at, created_ms) "
        "VALUES ('anda', 'c1', 'oanda-gap-101', 'gap', 'event-id: oanda-gap-101\nb', "
        "'2026-01-01Z', 3)"
    )
    db.execute(
        "INSERT INTO alerts (instrument, direction, price, created_at) "
        "VALUES ('EUR_USD', 'above', '1.1000', '2026-01-01T10:00:00Z')"
    )
    db.commit()
    db.close()


# ------------------------------------------------------------------ Schema v1 -> v2 migration
def test_readonly_status_and_check_stale_never_mutate_v1_db(tmp_path, monkeypatch, capsys):
    path = tmp_path / "v1.sqlite3"
    create_v1_db(path)
    monkeypatch.setenv("OANDA_LISTENER_DB", str(path))

    with pytest.raises(SystemExit) as status_exit:
        cli.main(["status"])
    assert status_exit.value.code == 1
    out = json.loads(capsys.readouterr().out)
    assert out["needs_attention"] is True
    assert "schema 1" in out["error"] and "migrate" in out["error"]

    with pytest.raises(SystemExit) as stale_exit:
        cli.main(["check-stale"])
    assert stale_exit.value.code == 0
    assert "schema 1" in capsys.readouterr().out

    # Verify v1 database was NEVER mutated.
    db = sqlite3.connect(path)
    assert db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()[0] == "1"
    outbox_cols = {r[1] for r in db.execute("PRAGMA table_info(outbox)")}
    alert_cols = {r[1] for r in db.execute("PRAGMA table_info(alerts)")}
    assert "priority" not in outbox_cols and "kind" not in outbox_cols
    assert "delayed" not in alert_cols
    db.close()


@pytest.mark.parametrize("bad_version", [None, "0", "999", "v1"])
def test_unknown_or_unversioned_schema_still_refused(tmp_path, bad_version):
    path = tmp_path / "bad.sqlite3"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    db.execute("CREATE TABLE outbox (id INTEGER PRIMARY KEY)")
    if bad_version is not None:
        db.execute("INSERT INTO meta (key, value) VALUES ('schema_version', ?)", (bad_version,))
    db.commit()
    db.close()

    with pytest.raises(StoreError, match="schema"):
        Store(path, binding=BINDING, create=True, migrate=True)
    with pytest.raises(StoreError, match="schema"):
        migrate_database(path, binding=BINDING)


def test_cli_migrate_v1_to_v2_is_atomic_backfills_and_idempotent(tmp_path, monkeypatch, capsys):
    path = tmp_path / "v1.sqlite3"
    create_v1_db(path)
    monkeypatch.setenv("OANDA_LISTENER_DB", str(path))

    # Wrong env refused before touching DB.
    monkeypatch.setenv("OANDA_ENV", "live")
    with pytest.raises(SystemExit) as live_exit:
        cli.main(["migrate"])
    assert live_exit.value.code == 2
    assert "practice" in capsys.readouterr().err

    # Wrong account binding refused before touching DB.
    monkeypatch.setenv("OANDA_ENV", "practice")
    monkeypatch.setenv("OANDA_ACCOUNT_ID", "other-account")
    with pytest.raises(SystemExit) as bind_exit:
        cli.main(["migrate"])
    assert bind_exit.value.code == 2
    assert "BindingMismatch" in capsys.readouterr().err

    # Unset OANDA_ENV / OANDA_ACCOUNT_ID: offline migration succeeds.
    monkeypatch.delenv("OANDA_ENV")
    monkeypatch.delenv("OANDA_ACCOUNT_ID")
    with pytest.raises(SystemExit) as first:
        cli.main(["migrate"])
    assert first.value.code == 0
    assert f"from schema 1 to schema {SCHEMA_VERSION}" in capsys.readouterr().out

    # Verify backfilled priorities, kinds, index, alerts.delayed, and schema_version.
    store = Store(path, binding=BINDING)
    assert store.get_meta("schema_version") == str(SCHEMA_VERSION)
    assert store.checkpoint == 42
    by_event = {row["event_id"]: row for row in store.queued_messages()}
    assert (by_event["oanda-tx-10"]["priority"], by_event["oanda-tx-10"]["kind"]) == (1, "tx")
    assert (by_event["oanda-alert-5"]["priority"], by_event["oanda-alert-5"]["kind"]) == (
        2,
        "price_alert",
    )
    assert (by_event["oanda-gap-101"]["priority"], by_event["oanda-gap-101"]["kind"]) == (
        0,
        "listener",
    )
    (alert,) = store.list_alerts("active")
    assert alert["delayed"] == 0
    indexes = {
        r[0]
        for r in store.db.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'outbox'"
        )
    }
    assert "outbox_recipient_priority" in indexes
    store.close()

    # Re-running migrate is an idempotent no-op.
    with pytest.raises(SystemExit) as second:
        cli.main(["migrate"])
    assert second.value.code == 0
    assert f"already at schema {SCHEMA_VERSION}" in capsys.readouterr().out


def test_prepare_store_auto_migrates_v1_and_checks_binding_first(tmp_path):
    path = tmp_path / "auto.sqlite3"
    create_v1_db(path)

    # Binding mismatch must fail BEFORE migrating.
    wrong = Settings(api_token="t", account_id="wrong-account")
    with pytest.raises(BindingMismatch):
        prepare_store(wrong, ListenerConfig(db_path=path))
    db = sqlite3.connect(path)
    assert db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()[0] == "1"
    db.close()

    store = prepare_store(SETTINGS, ListenerConfig(db_path=path, max_alert_outbox=50))
    assert store.get_meta("schema_version") == str(SCHEMA_VERSION)
    assert store.max_alert_outbox == 50
    store.close()


def test_corrupt_v1_migration_rolls_back_atomically(tmp_path):
    path = tmp_path / "corrupt_v1.sqlite3"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    db.execute("CREATE TABLE outbox (id INTEGER PRIMARY KEY, event_id TEXT)")
    db.execute("INSERT INTO meta (key, value) VALUES ('schema_version', '1')")
    db.commit()
    db.close()

    with pytest.raises(StoreError, match="missing tables"):
        migrate_database(path)

    db = sqlite3.connect(path)
    assert db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()[0] == "1"
    cols = {r[1] for r in db.execute("PRAGMA table_info(outbox)")}
    assert "priority" not in cols
    db.close()


# ------------------------------------------------------------------ Config env parsing
def test_config_from_env_parses_v2_options(monkeypatch):
    monkeypatch.setenv("OANDA_LISTENER_MAX_ALERT_OUTBOX", "5")
    monkeypatch.setenv("OANDA_LISTENER_ALERT_OUTBOX_TTL_HOURS", "2.5")
    monkeypatch.setenv("OANDA_LISTENER_ALERT_BACKFILL_MAX_HOURS", "48")
    cfg = ListenerConfig.from_env()
    assert cfg.max_alert_outbox == 10  # clamped to min 10
    assert cfg.alert_outbox_ttl_hours == 2.5
    assert cfg.alert_backfill_max_hours == 48.0

    monkeypatch.setenv("OANDA_LISTENER_ALERT_OUTBOX_TTL_HOURS", "0")
    with pytest.raises(ValueError, match="positive"):
        ListenerConfig.from_env()

    monkeypatch.setenv("OANDA_LISTENER_ALERT_OUTBOX_TTL_HOURS", "")
    monkeypatch.setenv("OANDA_LISTENER_ALERT_BACKFILL_MAX_HOURS", "-5")
    with pytest.raises(ValueError, match="positive"):
        ListenerConfig.from_env()


# ------------------------------------------------------------------ Bounded alert cap & starvation
async def test_queued_price_alerts_never_starve_transactions(tmp_path):
    store = store_at(tmp_path / "starve.sqlite3")
    store.seed_default_subscription("anda", "c1")
    store.set_capacity(max_outbox=10, max_alert_outbox=50)
    store.advance_checkpoint(100)
    store.set_meta("account_currency", "SGD")

    # Queue 50 price_alert rows (5x larger than transaction max_outbox=10).
    for i in range(50):
        alert = store.add_alert("EUR_USD", "above", "1.1000")
        assert store.trigger_alert(
            alert["id"], "1.1005", "1.1007", "2026-01-01T10:00:00Z", [("anda", "c1")], f"a{i}", "b"
        )
    assert store.queued_alert_count() == 50
    assert store.queued_tx_count() == 0
    assert store.outbox_room() == 10  # completely unaffected by alerts!

    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": "101"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(200, json={"transactions": [fill(101)]})
    )
    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "starve.sqlite3", max_outbox=10, max_alert_outbox=50),
        store,
        rest,
        FakeStreamHTTP([FakeResponse([])]),
        clock=clock,
        sleep=noop_sleep,
    )
    with pytest.raises(StreamError):
        await listener.connect_once()
    clock.advance(5)
    await listener.flush_ready()
    assert store.checkpoint == 101
    assert store.queued_tx_count() == 1
    assert store.get_meta("backpressure_since") is None
    await rest.close()
    store.close()


def test_alert_outbox_evicts_oldest_alerts_and_never_evicts_tx(tmp_path):
    store = store_at(tmp_path / "evict.sqlite3")
    store.set_capacity(max_outbox=100, max_alert_outbox=10)
    # Seed non-alert tx & margin_call rows first.
    store.commit_group(
        [1], [("anda", "c1")], "tx-fill", "b", 1, "oanda-tx-1", priority=1, kind="tx"
    )
    store.commit_group(
        [2], [("anda", "c1")], "mc-enter", "b", 2, "oanda-tx-2", priority=0, kind="margin_call"
    )
    # Fire 15 alerts against cap=10 -> oldest 5 alerts dropped, newest 10 kept.
    for i in range(15):
        alert = store.add_alert("EUR_USD", "above", "1.1000")
        assert store.trigger_alert(
            alert["id"],
            "1.1010",
            "1.1012",
            "2026-01-01T10:00:00Z",
            [("anda", "c1")],
            f"alert-{i}",
            "body",
        )
    assert store.queued_tx_count() == 2
    assert store.queued_alert_count() == 10
    assert int(store.get_meta("dropped_alert_messages")) == 5
    assert store.get_meta("last_alert_drop_at") is not None
    alert_subjects = [m["subject"] for m in store.queued_messages() if m["kind"] == "price_alert"]
    assert alert_subjects == [f"alert-{i}" for i in range(5, 15)]
    tx_subjects = [m["subject"] for m in store.queued_messages() if m["kind"] != "price_alert"]
    assert tx_subjects == ["tx-fill", "mc-enter"]
    store.close()


def test_effective_alert_cap_fits_large_fanout(tmp_path):
    store = store_at(tmp_path / "fanout.sqlite3")
    store.set_capacity(max_outbox=100, max_alert_outbox=10)
    # Pre-queue 10 old alerts.
    for i in range(10):
        a = store.add_alert("EUR_USD", "above", "1.1")
        store.trigger_alert(a["id"], "1.2", "1.2", "t", [("anda", "c1")], f"old-{i}", "b")
    # Fire one alert to 15 recipients (> max_alert_outbox=10): effective cap = 15.
    recipients = [(f"bot{i}", None) for i in range(15)]
    big = store.add_alert("EUR_USD", "above", "1.1")
    assert store.trigger_alert(big["id"], "1.2", "1.2", "t", recipients, "big", "b")
    assert store.queued_alert_count() == 15
    assert int(store.get_meta("dropped_alert_messages")) == 10
    assert all(m["subject"] == "big" for m in store.queued_messages())
    store.close()


async def test_alert_outbox_ttl_prunes_only_expired_alerts_before_delivery(tmp_path):
    store = store_at(tmp_path / "ttl.sqlite3")
    store.commit_group([1], [("anda", "c1")], "old-tx", "b", 1, "oanda-tx-1", priority=1, kind="tx")
    a_old = store.add_alert("EUR_USD", "above", "1.1")
    a_fresh = store.add_alert("EUR_USD", "above", "1.1")
    store.trigger_alert(a_old["id"], "1.2", "1.2", "t", [("anda", "c1")], "old-alert", "b")
    store.trigger_alert(a_fresh["id"], "1.2", "1.2", "t", [("anda", "c1")], "fresh-alert", "b")

    now_sec = 1_700_000_000.0
    now_ms_val = int(now_sec * 1000)
    # Make old-tx and old-alert 2 hours old; fresh-alert 10 minutes old.
    store.db.execute(
        "UPDATE outbox SET created_ms = ? WHERE subject IN ('old-tx', 'old-alert')",
        (now_ms_val - 2 * 3_600_000,),
    )
    store.db.execute(
        "UPDATE outbox SET created_ms = ? WHERE subject = 'fresh-alert'",
        (now_ms_val - 600_000,),
    )

    sent = []

    class Fake:
        async def send(self, bot, chat, subject, body):
            sent.append(subject)
            return DeliveryResult(True, message_id="m1")

    res = await deliver_due(store, Fake(), now=now_sec, alert_ttl_hours=1.0)
    assert res == {"sent": 2, "failed": 0, "ambiguous": 0}
    assert sent == ["old-tx", "fresh-alert"]  # old-alert pruned; old-tx NEVER pruned
    assert int(store.get_meta("dropped_alert_messages")) == 1
    assert store.get_meta("last_alert_drop_at") is not None
    store.close()


# ------------------------------------------------------------------ Priority delivery preemption
async def test_priority_zero_preempts_backed_off_lower_priority_and_preserves_tier_fifo(tmp_path):
    store = store_at(tmp_path / "prio.sqlite3")
    # Recipient anda has a Priority 2 alert in retry backoff, two Priority 1 fills, and a P0 mc.
    a = store.add_alert("EUR_USD", "above", "1.1")
    store.trigger_alert(a["id"], "1.2", "1.2", "t", [("anda", "c1")], "p2-alert-backoff", "b")
    alert_row = store.queued_messages()[0]
    store.delivery_failed(alert_row["id"], "temp", retry_at=2000.0)

    store.commit_group([1], [("anda", "c1")], "p1-fill-1", "b", 1, "oanda-tx-1", priority=1)
    store.commit_group([2], [("anda", "c1")], "p1-fill-2", "b", 2, "oanda-tx-2", priority=1)
    store.commit_group(
        [3],
        [("anda", "c1")],
        "p0-margin-call",
        "b",
        3,
        "oanda-tx-3",
        priority=0,
        kind="margin_call",
    )

    sent = []

    class Fake:
        async def send(self, bot, chat, subject, body):
            sent.append(subject)
            if subject == "p1-fill-1":
                return DeliveryResult(False, "transient")
            return DeliveryResult(True, message_id="m1")

    # At now=1000, p2-alert is backed off until 2000, but p0-margin-call preempts immediately!
    # Then p1-fill-1 is attempted and fails, holding back p1-fill-2 (strict FIFO within P1).
    res = await deliver_due(store, Fake(), now=1000.0)
    assert sent == ["p0-margin-call", "p1-fill-1"]
    assert res == {"sent": 1, "failed": 1, "ambiguous": 0}
    assert [m["subject"] for m in store.queued_messages()] == [
        "p2-alert-backoff",
        "p1-fill-1",
        "p1-fill-2",
    ]
    store.close()


async def test_all_priority_zero_across_recipients_deliver_before_p1_and_p2(tmp_path):
    store = store_at(tmp_path / "global_prio.sqlite3")
    # Enqueue P2 first, then P1, then P0 across multiple recipients.
    a1 = store.add_alert("EUR_USD", "above", "1.1")
    a2 = store.add_alert("GBP_USD", "above", "1.2")
    store.trigger_alert(a1["id"], "1.2", "1.2", "t", [("bot_b", None)], "b-p2", "b")
    store.trigger_alert(a2["id"], "1.3", "1.3", "t", [("bot_c", None)], "c-p2", "b")
    store.commit_group([1], [("bot_a", None)], "a-p1", "b", 1, "oanda-tx-1", priority=PRIORITY_HIGH)
    store.commit_group([2], [("bot_c", None)], "c-p1", "b", 2, "oanda-tx-2", priority=PRIORITY_HIGH)
    store.commit_group(
        [3],
        [("bot_a", None)],
        "a-p0-first",
        "b",
        3,
        "oanda-tx-3",
        priority=PRIORITY_CRITICAL,
        kind="margin_call",
    )
    store.commit_group(
        [4],
        [("bot_b", None)],
        "b-p0",
        "b",
        4,
        "oanda-tx-4",
        priority=PRIORITY_CRITICAL,
        kind="margin_call",
    )
    store.commit_group(
        [5],
        [("bot_a", None)],
        "a-p0-second",
        "b",
        5,
        "oanda-tx-5",
        priority=PRIORITY_CRITICAL,
        kind="margin_closeout",
    )

    order = []

    class Fake:
        async def send(self, bot, chat, subject, body):
            order.append(subject)
            return DeliveryResult(True, message_id="m")

    res = await deliver_due(store, Fake(), now=1000.0)
    assert res == {"sent": 7, "failed": 0, "ambiguous": 0}
    # All P0 first (preserving A's chronological order a-p0-first -> a-p0-second), then P1, then P2
    assert order[:3] == ["a-p0-first", "b-p0", "a-p0-second"]
    assert order[3:5] == ["a-p1", "c-p1"]
    assert order[5:] == ["b-p2", "c-p2"]
    store.close()


# ------------------------------------------------------------------ Health observability
def test_health_exposes_v2_outbox_metrics_and_dedupes_alert_drops(tmp_path):
    store = store_at(tmp_path / "health.sqlite3")
    store.set_capacity(max_outbox=50, max_alert_outbox=10)
    store.set_meta("last_heartbeat_at", (WEDNESDAY - timedelta(seconds=5)).isoformat())
    store.commit_group([1], [("anda", "c1")], "tx", "b", 1, "oanda-tx-1", priority=1, kind="tx")
    for i in range(12):
        a = store.add_alert("EUR_USD", "above", "1.1")
        store.trigger_alert(a["id"], "1.2", "1.2", "t", [("anda", "c1")], f"a{i}", "b")

    status = listener_status(store, WEDNESDAY)
    assert status["queued_messages"] == 11
    assert status["queued_tx_messages"] == 1
    assert status["queued_alert_messages"] == 10
    assert status["outbox_capacity"] == 50
    assert status["alert_outbox_capacity"] == 10
    assert status["dropped_alert_messages"] == 2
    assert status["last_alert_drop_at"] is not None
    assert status["needs_attention"] is True
    assert any(item["condition"] == "alert_drops" for item in status["attention"])

    # check_stale reports alert_drops ONCE and does not spam on repeated runs.
    code1, msg1 = check_stale(store, WEDNESDAY)
    assert code1 == 0 and "alert_drops" in msg1 and "2 queued price alert" in msg1
    t2 = WEDNESDAY + timedelta(minutes=15)
    store.set_meta("last_heartbeat_at", (t2 - timedelta(seconds=5)).isoformat())
    code2, msg2 = check_stale(store, t2)
    assert code2 == 1 and "already reported" in msg2

    # Another drop increments the counter -> reports once again, then stays quiet.
    a_extra = store.add_alert("EUR_USD", "above", "1.1")
    store.trigger_alert(a_extra["id"], "1.2", "1.2", "t", [("anda", "c1")], "extra", "b")
    t3 = WEDNESDAY + timedelta(minutes=30)
    store.set_meta("last_heartbeat_at", (t3 - timedelta(seconds=5)).isoformat())
    code3, msg3 = check_stale(store, t3)
    assert code3 == 0 and "3 queued price alert" in msg3
    t4 = WEDNESDAY + timedelta(minutes=45)
    store.set_meta("last_heartbeat_at", (t4 - timedelta(seconds=5)).isoformat())
    code4, _ = check_stale(store, t4)
    assert code4 == 1
    store.close()


def test_alert_drops_attention_ages_out_after_24h_unless_saturated(tmp_path):
    store = store_at(tmp_path / "ageout.sqlite3")
    store.set_capacity(max_outbox=50, max_alert_outbox=10)
    for i in range(12):
        a = store.add_alert("EUR_USD", "above", "1.1")
        store.trigger_alert(a["id"], "1.2", "1.2", "t", [("anda", "c1")], f"a{i}", "b")
    drop_time = WEDNESDAY
    store.set_meta("last_alert_drop_at", drop_time.isoformat().replace("+00:00", "Z"))

    # 1 hour after drop, even after draining alerts -> still needs attention (recent drop).
    for row in store.queued_messages():
        store.delivered(row["id"])
    t_recent = drop_time + timedelta(hours=1)
    store.set_meta("last_heartbeat_at", (t_recent - timedelta(seconds=5)).isoformat())
    status_recent = listener_status(store, t_recent)
    assert status_recent["needs_attention"] is True
    assert any(c["condition"] == "alert_drops" for c in status_recent["attention"])
    assert check_stale(store, t_recent)[0] == 0
    assert check_stale(store, t_recent)[0] == 1

    # 25 hours after drop with healthy outbox (< cap) -> clears cleanly!
    t_aged = drop_time + timedelta(hours=25)
    store.set_meta("last_heartbeat_at", (t_aged - timedelta(seconds=5)).isoformat())
    status_aged = listener_status(store, t_aged)
    assert status_aged["needs_attention"] is False
    assert status_aged["dropped_alert_messages"] == 2
    code, msg = check_stale(store, t_aged)
    assert code == 1 and "ok (all checks pass)" in msg

    # 25 hours after drop BUT alert outbox saturated again -> surfaces alert_drops!
    for i in range(10):
        a = store.add_alert("EUR_USD", "above", "1.1")
        store.trigger_alert(a["id"], "1.2", "1.2", "t", [("anda", "c1")], f"sat-{i}", "b")
    store.set_meta("last_alert_drop_at", drop_time.isoformat().replace("+00:00", "Z"))
    store.db.execute("UPDATE outbox SET created_ms = ?", (int(t_aged.timestamp() * 1000),))
    status_sat = listener_status(store, t_aged)
    assert status_sat["needs_attention"] is True
    assert any(c["condition"] == "alert_drops" for c in status_sat["attention"])
    store.close()


def test_listener_status_is_strictly_readonly_and_does_not_expire_overdue_alerts(tmp_path):
    store = store_at(tmp_path / "ro_status.sqlite3")
    store.set_meta("last_heartbeat_at", (WEDNESDAY - timedelta(seconds=5)).isoformat())
    alert = store.add_alert(
        "EUR_USD", "above", "1.1000", expires_at=datetime.now(UTC) + timedelta(hours=1)
    )
    past_ms = int((WEDNESDAY - timedelta(minutes=30)).timestamp() * 1000)
    store.db.execute("UPDATE alerts SET expires_ms = ? WHERE id = ?", (past_ms, alert["id"]))

    status = listener_status(store, WEDNESDAY)
    assert status["active_alerts"] == 1
    # Alert must remain active in SQLite so PriceAlertWatcher can backfill it first!
    assert store.get_alert(alert["id"])["status"] == "active"
    store.close()


def test_pricing_backfill_error_surfaces_attention_and_clears_on_recovery(tmp_path):
    store = store_at(tmp_path / "bf_health.sqlite3")
    store.set_meta("last_heartbeat_at", (WEDNESDAY - timedelta(seconds=5)).isoformat())
    store.set_meta("pricing_backfill_error", "EUR_USD: HTTP 500")

    status = listener_status(store, WEDNESDAY)
    assert status["needs_attention"] is True
    assert any(
        c["condition"] == "pricing_backfill" and "EUR_USD: HTTP 500" in c["detail"]
        for c in status["attention"]
    )
    code1, msg1 = check_stale(store, WEDNESDAY)
    assert code1 == 0 and "pricing_backfill" in msg1
    assert check_stale(store, WEDNESDAY)[0] == 1  # deduplicated

    # Once backfill succeeds and clears pricing_backfill_error, attention clears cleanly.
    store.set_meta("pricing_backfill_error", None)
    assert listener_status(store, WEDNESDAY)["needs_attention"] is False
    code_ok, msg_ok = check_stale(store, WEDNESDAY)
    assert code_ok == 1 and "ok (all checks pass)" in msg_ok
    store.close()


def test_cli_migrate_checks_account_binding_even_when_oanda_env_unset(
    tmp_path, monkeypatch, capsys
):
    path = tmp_path / "v1_bind.sqlite3"
    create_v1_db(path)
    monkeypatch.setenv("OANDA_LISTENER_DB", str(path))
    monkeypatch.delenv("OANDA_ENV", raising=False)
    monkeypatch.setenv("OANDA_ACCOUNT_ID", "wrong-account")

    with pytest.raises(SystemExit) as bad:
        cli.main(["migrate"])
    assert bad.value.code == 2
    assert "BindingMismatch" in capsys.readouterr().err

    # Verify v1 DB was NOT mutated on mismatch.
    db = sqlite3.connect(path)
    assert db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()[0] == "1"
    db.close()

    # Matching OANDA_ACCOUNT_ID with OANDA_ENV unset succeeds.
    monkeypatch.setenv("OANDA_ACCOUNT_ID", "test-account")
    with pytest.raises(SystemExit) as ok:
        cli.main(["migrate"])
    assert ok.value.code == 0
    assert f"from schema 1 to schema {SCHEMA_VERSION}" in capsys.readouterr().out
