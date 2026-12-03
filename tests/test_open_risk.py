"""Offline tests for total open-risk cap, risk snapshot, and listener unprotected_trade alert."""

import json
import sqlite3
from decimal import Decimal

import httpx
import pytest
import respx

from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.models import OrderIntent
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.listener import TransactionListener, prepare_store
from oanda_mcp.realtime.store import SCHEMA_VERSION, Store, binding_for, migrate_database
from oanda_mcp.realtime.streaming import ReadOnlyClient
from oanda_mcp.safety import SafetyError
from oanda_mcp.server import create_server
from oanda_mcp.service import TradingService

from .conftest import ACCOUNT, BASE, spec
from .realtime_helpers import (
    BINDING,
    FakeClock,
    FakeStreamHTTP,
    cancel,
    fill,
)


def _make_service(broker, **overrides):
    settings = Settings(api_token="fake-test-token", account_id="test-account", **overrides)
    service = TradingService(OANDAClient(settings))
    service.orders.clock = lambda: broker.now
    return service


# ------------------------------------------------------------------ Config defaults & validation


def test_open_risk_caps_default_unset_and_validate(monkeypatch):
    s = Settings.from_env()
    assert s.max_total_open_risk is None
    assert s.max_total_open_risk_pct_nav is None

    monkeypatch.setenv("MAX_TOTAL_OPEN_RISK", "")
    monkeypatch.setenv("MAX_TOTAL_OPEN_RISK_PCT_NAV", "")
    s_empty = Settings.from_env()
    assert s_empty.max_total_open_risk is None
    assert s_empty.max_total_open_risk_pct_nav is None

    monkeypatch.setenv("MAX_TOTAL_OPEN_RISK", "250")
    monkeypatch.setenv("MAX_TOTAL_OPEN_RISK_PCT_NAV", "3.5")
    s_set = Settings.from_env()
    assert s_set.max_total_open_risk == Decimal("250")
    assert s_set.max_total_open_risk_pct_nav == Decimal("3.5")

    monkeypatch.setenv("MAX_TOTAL_OPEN_RISK_PCT_NAV", "101")
    with pytest.raises(ValueError):
        Settings.from_env()


# ------------------------------------------------------------------ Multi-currency risk snapshot


async def test_risk_snapshot_multi_currency_trailing_stop_and_pending_entries(broker):
    # Account currency is SGD, NAV = 10,000 SGD.
    broker.account.update(currency="SGD", NAV="10000")
    broker.instruments = [
        spec("EUR_USD"),
        spec("USD_JPY", pipLocation=-2, displayPrecision=3),
        spec("GBP_USD"),
    ]
    # Open trades:
    # 1. Long 1000 EUR_USD @ 1.10000: fixed SL 1.09000 (10 USD) vs trailing 1.09600 (4 USD)
    #    -> nearest stop is trailing (4 USD * 1.35 SGD/USD = 5.40 SGD).
    # 2. Short 1000 USD_JPY @ 150.000, fixed SL 151.000 (1000 JPY * 0.009 SGD/JPY = 9.00 SGD).
    broker.open_trades = [
        {
            "id": "10",
            "state": "OPEN",
            "instrument": "EUR_USD",
            "currentUnits": "1000",
            "price": "1.10000",
            "stopLossOrder": {"id": "11", "price": "1.09000"},
            "trailingStopLossOrder": {
                "id": "12",
                "distance": "0.00400",
                "trailingStopValue": "1.09600",
            },
            "clientExtensions": {"tag": "bot:onda", "comment": "breakout"},
        },
        {
            "id": "20",
            "state": "OPEN",
            "instrument": "USD_JPY",
            "currentUnits": "-1000",
            "price": "150.000",
            "stopLossOrder": {"id": "21", "price": "151.000"},
        },
    ]
    # Pending entry: Buy 2000 GBP_USD @ 1.25000, trailing 0.00500 -> 10 USD * 1.35 = 13.50 SGD.
    broker.pending = [
        {
            "id": "30",
            "type": "LIMIT",
            "state": "PENDING",
            "instrument": "GBP_USD",
            "units": "2000",
            "price": "1.25000",
            "trailingStopLossOnFill": {"distance": "0.00500"},
        }
    ]

    def multi_pricing(request):
        return httpx.Response(
            200,
            json={
                "prices": [
                    {
                        "instrument": "EUR_USD",
                        "time": broker.timestamp,
                        "tradeable": True,
                        "bids": [{"price": "1.10000"}],
                        "asks": [{"price": "1.10010"}],
                    },
                    {
                        "instrument": "USD_JPY",
                        "time": broker.timestamp,
                        "tradeable": True,
                        "bids": [{"price": "150.000"}],
                        "asks": [{"price": "150.020"}],
                    },
                    {
                        "instrument": "GBP_USD",
                        "time": broker.timestamp,
                        "tradeable": True,
                        "bids": [{"price": "1.25500"}],
                        "asks": [{"price": "1.25520"}],
                    },
                ],
                "homeConversions": [
                    {"currency": "USD", "accountLoss": "1.35", "positionValue": "1.35"},
                    {"currency": "JPY", "accountLoss": "0.009", "positionValue": "0.009"},
                ],
            },
        )

    respx.get(BASE + ACCOUNT + "/pricing").mock(side_effect=multi_pricing)

    service = _make_service(
        broker,
        max_total_open_risk=Decimal("100"),
        max_total_open_risk_pct_nav=Decimal("0.5"),  # 0.5% of 10,000 = 50 SGD (tighter!)
    )
    try:
        snap = await service.get_risk_snapshot()
        assert snap["currency"] == "SGD"
        assert Decimal(snap["open_trades_risk"]) == Decimal("14.40")
        assert Decimal(snap["pending_entries_risk"]) == Decimal("13.50")
        assert Decimal(snap["total_open_risk"]) == Decimal("27.90")
        assert Decimal(snap["total_open_risk_pct_nav"]) == Decimal("0.28")
        assert snap["has_unprotected"] is False

        # Nearest stop on trade 10 was trailing (5.40 SGD).
        t10 = next(t for t in snap["open_trades"] if t["trade_id"] == "10")
        assert t10["effective_stop_source"] == "trailing"
        assert Decimal(t10["risk_amount"]) == Decimal("5.40")
        assert t10["bot"] == "onda" and t10["strategy"] == "breakout"

        # By-instrument breakdown.
        assert Decimal(snap["by_instrument"]["EUR_USD"]["total_risk"]) == Decimal("5.40")
        assert Decimal(snap["by_instrument"]["USD_JPY"]["total_risk"]) == Decimal("9.00")
        assert Decimal(snap["by_instrument"]["GBP_USD"]["total_risk"]) == Decimal("13.50")

        # Effective cap is min(100, 50) = 50 -> headroom 50 - 27.90 = 22.10 SGD.
        assert Decimal(snap["caps"]["effective_cap"]) == Decimal("50")
        assert Decimal(snap["caps"]["headroom"]) == Decimal("22.10")

        # MCP tool get_risk_snapshot works read-only.
        app = create_server(service.client.settings)
        try:
            raw = await app.call_tool("get_risk_snapshot", {})
            parsed = json.loads(raw[0].text)
            assert Decimal(parsed["total_open_risk"]) == Decimal("27.90")
        finally:
            async with app.settings.lifespan(app):
                pass
    finally:
        await service.client.close()


# --------------------------------------------------------- Cap enforcement & unprotected trades


async def test_total_open_risk_cap_blocks_excess_and_unprotected_trades(broker, intent_data):
    # Account currency USD, NAV = 10,000.
    # Existing open trade has $40 risk (1000 units * 0.04000).
    broker.open_trades = [
        {
            "id": "10",
            "state": "OPEN",
            "instrument": "EUR_USD",
            "currentUnits": "1000",
            "price": "1.10000",
            "stopLossOrder": {"id": "11", "price": "1.06000"},
        }
    ]
    # New order: 1000 units, 10 pip SL + 11 pip priceBound (0.10%) = 21 pips -> $2.10 risk.
    # Cap = $42 -> $40 + $2.10 = $42.10 > $42 -> BLOCKED!
    service_tight = _make_service(broker, max_total_open_risk=Decimal("42"))
    try:
        with pytest.raises(SafetyError, match="MAX_TOTAL_OPEN_RISK"):
            await service_tight.orders.prepare(OrderIntent(**intent_data))
    finally:
        await service_tight.client.close()

    # Cap = $43 -> $40 + $2.10 = $42.10 <= $43 -> ALLOWED!
    service_ok = _make_service(broker, max_total_open_risk=Decimal("43"))
    try:
        prepared = await service_ok.orders.prepare(OrderIntent(**intent_data))
        assert Decimal(prepared["preview"]["guardrails"]["total_open_risk"]) == Decimal("40")
        assert Decimal(prepared["preview"]["guardrails"]["projected_total_open_risk"]) == Decimal(
            "42.10"
        )
    finally:
        await service_ok.client.close()

    # PCT NAV cap: 0.42% of 10,000 = $42 -> BLOCKED!
    service_pct = _make_service(broker, max_total_open_risk_pct_nav=Decimal("0.42"))
    try:
        with pytest.raises(SafetyError, match="MAX_TOTAL_OPEN_RISK"):
            await service_pct.orders.prepare(OrderIntent(**intent_data))
    finally:
        await service_pct.client.close()

    # Unprotected open trade (no fixed/trailing stop) -> unlimited risk -> BLOCKS new entry!
    broker.open_trades = [
        {
            "id": "99",
            "state": "OPEN",
            "instrument": "EUR_USD",
            "currentUnits": "1000",
            "price": "1.10000",
        }
    ]
    service_unprot = _make_service(broker, max_total_open_risk=Decimal("999999"))
    try:
        with pytest.raises(SafetyError, match="Unprotected.*99"):
            await service_unprot.orders.prepare(OrderIntent(**intent_data))
    finally:
        await service_unprot.client.close()

    # When caps are UNSET (default), unprotected trade is still reported in snapshot & summary,
    # while new orders are not blocked by the unset cap.
    snap = await broker.service.get_risk_snapshot()
    assert snap["has_unprotected"] is True
    assert snap["unlimited_risk"] is True
    assert [t["trade_id"] for t in snap["unprotected_trades"]] == ["99"]
    prepared_default = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert prepared_default["confirmation_token"]


async def test_daily_summary_includes_open_risk_headroom_and_unprotected(broker):
    broker.open_trades = [
        {
            "id": "10",
            "state": "OPEN",
            "instrument": "EUR_USD",
            "currentUnits": "1000",
            "price": "1.10000",
            "stopLossOrder": {"id": "11", "price": "1.08000"},
        },
        {
            "id": "12",
            "state": "OPEN",
            "instrument": "EUR_USD",
            "currentUnits": "500",
            "price": "1.10000",
        },
    ]
    respx.get(BASE + ACCOUNT + "/transactions").mock(
        return_value=httpx.Response(200, json={"pages": []})
    )
    service = _make_service(broker, max_total_open_risk=Decimal("200"))
    try:
        summary = await service.get_daily_summary()
        g = summary["guardrails"]
        assert g["max_total_open_risk"] == "200"
        assert Decimal(g["total_open_risk"]) == Decimal("20")
        assert g["has_unprotected_trades"] is True
        assert g["unprotected_trades_count"] == 1
        assert g["unprotected_trades"][0]["trade_id"] == "12"
        # Unlimited risk because trade 12 is unprotected -> headroom is 0.
        assert Decimal(g["open_risk_headroom"]) == Decimal("0")
    finally:
        await service.client.close()


# ------------------------------------------------------------------ Schema v2 -> v3 migration


def test_schema_v2_to_v3_migration_is_atomic_and_idempotent(tmp_path):
    path = tmp_path / "v2.sqlite3"
    db = sqlite3.connect(path)
    for stmt in [
        "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)",
        "CREATE TABLE sent (transaction_id INTEGER PRIMARY KEY, sent_at TEXT NOT NULL)",
        """CREATE TABLE subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT, bot TEXT NOT NULL, chat_id TEXT,
            event_kinds TEXT, instruments TEXT, created_at TEXT NOT NULL)""",
        """CREATE TABLE outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT, bot TEXT NOT NULL, chat_id TEXT,
            event_id TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL,
            created_at TEXT NOT NULL, created_ms INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at REAL NOT NULL DEFAULT 0,
            ambiguous INTEGER NOT NULL DEFAULT 0, last_error TEXT,
            priority INTEGER NOT NULL DEFAULT 1, kind TEXT NOT NULL DEFAULT 'tx')""",
        """CREATE TABLE alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT, instrument TEXT NOT NULL,
            direction TEXT NOT NULL, price TEXT NOT NULL, note TEXT, expires_at TEXT,
            expires_ms INTEGER, bot TEXT, chat_id TEXT, status TEXT NOT NULL DEFAULT 'active',
            created_at TEXT NOT NULL, closed_at TEXT, trigger_bid TEXT, trigger_ask TEXT,
            trigger_time TEXT, delayed INTEGER NOT NULL DEFAULT 0)""",
        """CREATE TABLE gaps (
            from_id INTEGER PRIMARY KEY, to_id INTEGER NOT NULL, reason TEXT NOT NULL,
            opened_ms INTEGER NOT NULL, skip_authorized_ms INTEGER, closed_ms INTEGER,
            resolution TEXT)""",
        "CREATE TABLE incidents (condition TEXT PRIMARY KEY, outage_key TEXT NOT NULL)",
    ]:
        db.execute(stmt)
    db.execute("INSERT INTO meta (key, value) VALUES ('schema_version', '2')")
    db.execute("INSERT INTO meta (key, value) VALUES ('binding', ?)", (binding_for(*BINDING),))
    db.execute("INSERT INTO meta (key, value) VALUES ('last_transaction_id', '77')")
    db.commit()
    db.close()

    res = migrate_database(path, binding=BINDING)
    assert res["migrated"] is True
    assert res["from_version"] == 2
    assert res["to_version"] == SCHEMA_VERSION

    # Idempotent second run.
    res2 = migrate_database(path, binding=BINDING)
    assert res2["migrated"] is False

    store = Store(path, binding=BINDING)
    assert store.checkpoint == 77
    assert store.claim_unprotected_trade("501", "EUR_USD") is True
    assert store.claim_unprotected_trade("501", "EUR_USD") is False
    store.close()


async def test_unmigrated_v2_db_supports_readonly_mcp_tools_and_cli_status(
    tmp_path, monkeypatch, capsys
):
    """P1-2: Before listener restart/migration, read-only MCP listener tools and
    `oanda-listener status` must work cleanly against an unmigrated schema v2 DB
    without mutating its schema version."""
    from oanda_mcp.realtime import cli
    from oanda_mcp.realtime.store import BindingMismatch, StoreError

    path = tmp_path / "unmigrated_v2.sqlite3"
    db = sqlite3.connect(path)
    for stmt in [
        "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)",
        "CREATE TABLE sent (transaction_id INTEGER PRIMARY KEY, sent_at TEXT NOT NULL)",
        """CREATE TABLE subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT, bot TEXT NOT NULL, chat_id TEXT,
            event_kinds TEXT, instruments TEXT, created_at TEXT NOT NULL)""",
        """CREATE TABLE outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT, bot TEXT NOT NULL, chat_id TEXT,
            event_id TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL,
            created_at TEXT NOT NULL, created_ms INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at REAL NOT NULL DEFAULT 0,
            ambiguous INTEGER NOT NULL DEFAULT 0, last_error TEXT,
            priority INTEGER NOT NULL DEFAULT 1, kind TEXT NOT NULL DEFAULT 'tx')""",
        """CREATE TABLE alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT, instrument TEXT NOT NULL,
            direction TEXT NOT NULL, price TEXT NOT NULL, note TEXT, expires_at TEXT,
            expires_ms INTEGER, bot TEXT, chat_id TEXT, status TEXT NOT NULL DEFAULT 'active',
            created_at TEXT NOT NULL, closed_at TEXT, trigger_bid TEXT, trigger_ask TEXT,
            trigger_time TEXT, delayed INTEGER NOT NULL DEFAULT 0)""",
        """CREATE TABLE gaps (
            from_id INTEGER PRIMARY KEY, to_id INTEGER NOT NULL, reason TEXT NOT NULL,
            opened_ms INTEGER NOT NULL, skip_authorized_ms INTEGER, closed_ms INTEGER,
            resolution TEXT)""",
        "CREATE TABLE incidents (condition TEXT PRIMARY KEY, outage_key TEXT NOT NULL)",
    ]:
        db.execute(stmt)
    db.execute("INSERT INTO meta (key, value) VALUES ('schema_version', '2')")
    db.execute("INSERT INTO meta (key, value) VALUES ('binding', ?)", (binding_for(*BINDING),))
    db.execute("INSERT INTO meta (key, value) VALUES ('last_transaction_id', '88')")
    db.execute(
        "INSERT INTO subscriptions (bot, chat_id, created_at) VALUES ('anda', 'c1', '2026-01-01Z')"
    )
    db.execute(
        "INSERT INTO alerts (instrument, direction, price, created_at) "
        "VALUES ('EUR_USD', 'above', '1.1200', '2026-01-01T10:00:00Z')"
    )
    db.commit()
    db.close()

    # Wrong binding is still rejected on v2.
    with pytest.raises(BindingMismatch):
        Store(path, binding=("practice", "wrong-account"))

    # CLI `oanda-listener status` succeeds with exit 0 on unmigrated v2 DB.
    monkeypatch.setenv("OANDA_LISTENER_DB", str(path))
    with pytest.raises(SystemExit) as status_exit:
        cli.main(["status"])
    assert status_exit.value.code == 0
    status_out = json.loads(capsys.readouterr().out)
    assert status_out["last_transaction_id"] == "88"
    assert status_out["active_alerts"] == 1
    assert status_out["subscriptions"] == 1

    # FastMCP tools list_price_alerts, list_event_subscriptions, and listener_status all succeed.
    settings = Settings(api_token="fake-test-token", account_id="test-account")
    app = create_server(settings, store_path=path)
    try:
        alerts = json.loads((await app.call_tool("list_price_alerts", {}))[0].text)
        assert len(alerts["alerts"]) == 1 and alerts["alerts"][0]["instrument"] == "EUR_USD"

        subs = json.loads((await app.call_tool("list_event_subscriptions", {}))[0].text)
        assert len(subs["subscriptions"]) == 1 and subs["subscriptions"][0]["bot"] == "anda"

        health = json.loads((await app.call_tool("listener_status", {}))[0].text)
        assert health["last_transaction_id"] == "88"
    finally:
        async with app.settings.lifespan(app):
            pass

    # Verify v2 DB was NOT mutated by read-only tools, and unprotected_alerts guards cleanly.
    store = Store(path, binding=BINDING)
    try:
        assert store.get_meta("schema_version") == "2"
        with pytest.raises(StoreError, match="unprotected_alerts"):
            store.claim_unprotected_trade("501", "EUR_USD")
    finally:
        store.close()


# ------------------------------------------------------------------ Listener unprotected_trade


async def test_listener_unprotected_trade_startup_and_tx_detection_deduplicated(tmp_path):
    settings = Settings(api_token="fake-test-token", account_id="test-account")
    db_path = tmp_path / "l.sqlite3"
    store = prepare_store(settings, ListenerConfig(db_path=db_path))
    # Default (all events) + explicit unprotected_trade subscriber + excluded subscriber.
    store.add_subscription("onda", event_kinds=["unprotected_trade"])
    store.add_subscription("quietbot", event_kinds=["take_profit"])

    rest = ReadOnlyClient(settings)
    clock = FakeClock()

    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": "100"}}
        )
    )
    # Startup open trades: trade 501 has NO stop; trade 502 has trailing stop (protected!).
    respx.get(BASE + ACCOUNT + "/openTrades").mock(
        return_value=httpx.Response(
            200,
            json={
                "trades": [
                    {
                        "id": "501",
                        "state": "OPEN",
                        "instrument": "EUR_USD",
                        "currentUnits": "1000",
                        "price": "1.10000",
                    },
                    {
                        "id": "502",
                        "state": "OPEN",
                        "instrument": "GBP_USD",
                        "currentUnits": "-500",
                        "price": "1.25000",
                        "trailingStopLossOrder": {"id": "9", "distance": "0.00200"},
                    },
                ]
            },
        )
    )

    try:
        listener = TransactionListener(
            ListenerConfig(db_path=db_path),
            store,
            rest,
            FakeStreamHTTP([]),
            clock=clock,
        )
        await listener.initialize()

        msgs = store.queued_messages()
        # Delivered to default subscriber ("anda") AND "onda", NOT to "quietbot".
        recipients = {m["bot"] for m in msgs}
        assert recipients == {"anda", "onda"}
        assert all("unprotected" in m["subject"].lower() and "501" in m["subject"] for m in msgs)
        assert all("502" not in m["body"] for m in msgs)

        # Second initialize MUST NOT re-send for trade 501 (once per trade persisted in SQLite).
        await listener.initialize()
        assert len(store.queued_messages()) == len(msgs)

        # Live transaction detection: trade 600 opens without a stop -> alerts once on flush!
        respx.get(BASE + ACCOUNT + "/trades/600").mock(
            return_value=httpx.Response(
                200,
                json={
                    "trade": {
                        "id": "600",
                        "state": "OPEN",
                        "instrument": "XAU_USD",
                        "currentUnits": "2",
                        "price": "2650.00",
                    }
                },
            )
        )
        open_tx = fill(
            101,
            reason="MARKET_ORDER",
            trade="600",
            units="2",
            price="2650.00",
            pl="0",
            instrument="XAU_USD",
            opened=True,
        )
        await listener.process(open_tx, delayed=False)
        clock.advance(5)
        await listener.flush_ready()

        unprot_600 = [
            m
            for m in store.queued_messages()
            if "unprotected" in m["subject"].lower() and "600" in m["subject"]
        ]
        assert {m["bot"] for m in unprot_600} == {"anda", "onda"}

        # Subsequent stop cancel on trade 600 MUST NOT duplicate the alert.
        listener.orders.learn(
            {"id": "700", "type": "STOP_LOSS_ORDER", "tradeID": "600", "instrument": "XAU_USD"}
        )
        await listener.process(cancel(102, 700, reason="CLIENT_REQUEST"), delayed=False)
        clock.advance(5)
        await listener.flush_ready()
        unprot_600_after = [
            m
            for m in store.queued_messages()
            if "unprotected" in m["subject"].lower() and "600" in m["subject"]
        ]
        assert len(unprot_600_after) == len(unprot_600)
    finally:
        await rest.close()
        store.close()
