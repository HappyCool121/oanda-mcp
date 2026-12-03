"""Offline tests for bot and strategy client-extension tags across MCP and listener."""

import json
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest
import respx

from oanda_mcp import history
from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.models import OrderIntent
from oanda_mcp.realtime.events import Grouper, OrderBook, body_for, classify, subject_for
from oanda_mcp.safety import SafetyError
from oanda_mcp.server import create_server
from oanda_mcp.service import TradingService

from .conftest import ACCOUNT, BASE
from .realtime_helpers import FakeClock, fill

# ------------------------------------------------------------------ prepare_order & bot precedence


async def test_bot_name_precedence_env_wins_over_arg_and_defaults_unknown(broker, intent_data):
    # 1. Neither OANDA_BOT_NAME nor bot arg -> "unknown"
    prepared_default = await broker.service.orders.prepare(OrderIntent(**intent_data))
    order = prepared_default["order_request"]["order"]
    assert order["clientExtensions"] == {"tag": "bot:unknown"}
    assert order["tradeClientExtensions"] == {"tag": "bot:unknown"}
    assert prepared_default["preview"]["bot"] == "unknown"
    assert prepared_default["preview"]["strategy"] is None

    # 2. Explicit bot arg + strategy (shared launcher case)
    prepared_arg = await broker.service.orders.prepare(
        OrderIntent(**intent_data), strategy="london-breakout", bot="onda"
    )
    order_arg = prepared_arg["order_request"]["order"]
    assert order_arg["clientExtensions"] == {"tag": "bot:onda", "comment": "london-breakout"}
    assert order_arg["tradeClientExtensions"] == {
        "tag": "bot:onda",
        "comment": "london-breakout",
    }
    assert prepared_arg["preview"]["bot"] == "onda"
    assert prepared_arg["preview"]["strategy"] == "london-breakout"
    assert "london-breakout" in prepared_arg["preview_table"]
    assert "onda" in prepared_arg["preview_table"]
    # canonical_intent preserves strategy and bot for one-tap approval re-prepare.
    assert prepared_arg["canonical_intent"]["strategy"] == "london-breakout"
    assert prepared_arg["canonical_intent"]["bot"] == "onda"

    # 3. OANDA_BOT_NAME env var wins over explicit bot arg (cannot spoof!)
    pinned_service = TradingService(
        OANDAClient(
            Settings(api_token="fake-test-token", account_id="test-account", bot_name="Gemma")
        )
    )
    pinned_service.orders.clock = lambda: broker.now
    try:
        prepared_pinned = await pinned_service.orders.prepare(
            OrderIntent(**intent_data), strategy="mean-reversion", bot="spoofed"
        )
        order_pinned = prepared_pinned["order_request"]["order"]
        assert order_pinned["clientExtensions"] == {
            "tag": "bot:Gemma",
            "comment": "mean-reversion",
        }
        assert order_pinned["tradeClientExtensions"] == {
            "tag": "bot:Gemma",
            "comment": "mean-reversion",
        }
        assert prepared_pinned["preview"]["bot"] == "Gemma"
    finally:
        await pinned_service.client.close()


async def test_client_extension_length_boundaries_and_sanitization(broker, intent_data):
    # Exact boundary: bot name 124 chars -> "bot:" + 124 = 128 chars; strategy 128 chars.
    max_bot = "a" * 124
    max_strategy = "s" * 128
    prepared = await broker.service.orders.prepare(
        OrderIntent(**intent_data), bot=max_bot, strategy=max_strategy
    )
    ext = prepared["order_request"]["order"]["clientExtensions"]
    assert len(ext["tag"]) == 128
    assert len(ext["comment"]) == 128

    # Over-limit bot name (125 chars -> 129 with prefix) is rejected cleanly.
    with pytest.raises(SafetyError, match="OANDA tag limit"):
        await broker.service.orders.prepare(OrderIntent(**intent_data), bot="a" * 125)

    # Over-limit strategy (129 chars) is rejected cleanly.
    with pytest.raises(SafetyError, match="clientExtensions.comment limit"):
        await broker.service.orders.prepare(OrderIntent(**intent_data), strategy="s" * 129)

    # Control characters / newlines rejected.
    with pytest.raises(SafetyError, match="control characters"):
        await broker.service.orders.prepare(OrderIntent(**intent_data), strategy="line1\nline2")
    with pytest.raises(SafetyError, match="bot name"):
        await broker.service.orders.prepare(OrderIntent(**intent_data), bot="bad bot!")


async def test_modify_order_preserves_existing_client_extensions(broker):
    original = {
        "id": "1",
        "state": "PENDING",
        "type": "LIMIT",
        "instrument": "EUR_USD",
        "units": "1000",
        "price": "1.08000",
        "timeInForce": "GTC",
        "positionFill": "DEFAULT",
        "clientExtensions": {"id": "orig-id-1", "tag": "bot:onda", "comment": "breakout"},
        "tradeClientExtensions": {"id": "orig-trade-1", "tag": "bot:onda", "comment": "breakout"},
        "stopLossOnFill": {"price": "1.07900", "timeInForce": "GTC"},
        "takeProfitOnFill": {"price": "1.08300", "timeInForce": "GTC"},
    }
    broker.pending = [original]
    respx.get(BASE + ACCOUNT + "/orders/1").respond(200, json={"order": original})
    route = respx.put(BASE + ACCOUNT + "/orders/1").respond(
        201, json={"orderCancelTransaction": {"id": "2"}, "orderCreateTransaction": {"id": "3"}}
    )
    await broker.service.modify_order("1", take_profit=Decimal("1.08400"))
    payload = json.loads(route.calls[0].request.content)["order"]
    assert payload["clientExtensions"] == {
        "id": "orig-id-1",
        "tag": "bot:onda",
        "comment": "breakout",
    }
    assert payload["tradeClientExtensions"] == {
        "id": "orig-trade-1",
        "tag": "bot:onda",
        "comment": "breakout",
    }


# ------------------------------------------------------------------ get_trade_history filtering


async def test_get_trade_history_surfaces_and_filters_by_bot_and_strategy(broker):
    trades_page = [
        {
            "id": "50",
            "instrument": "EUR_USD",
            "initialUnits": "1000",
            "price": "1.10000",
            "averageClosePrice": "1.10500",
            "realizedPL": "5.00",
            "openTime": "2026-01-10T01:00:00Z",
            "closeTime": "2026-01-10T02:00:00Z",
            "clientExtensions": {"tag": "bot:onda", "comment": "london-breakout"},
        },
        {
            "id": "49",
            "instrument": "EUR_USD",
            "initialUnits": "-1000",
            "price": "1.10500",
            "averageClosePrice": "1.10200",
            "realizedPL": "3.00",
            "openTime": "2026-01-10T00:30:00Z",
            "closeTime": "2026-01-10T01:30:00Z",
            "clientExtensions": {"tag": "bot:Gemma", "comment": "range-fade"},
        },
        {
            "id": "48",
            "instrument": "GBP_USD",
            "initialUnits": "500",
            "price": "1.25000",
            "averageClosePrice": "1.25100",
            "realizedPL": "0.50",
            "openTime": "2026-01-09T23:00:00Z",
            "closeTime": "2026-01-10T00:00:00Z",
        },
    ]
    respx.get(BASE + ACCOUNT + "/trades").mock(
        return_value=httpx.Response(200, json={"trades": trades_page})
    )
    all_res = await history.get_trade_history(broker.service.client)
    assert [(t["trade_id"], t["bot"], t["strategy"]) for t in all_res["trades"]] == [
        ("50", "onda", "london-breakout"),
        ("49", "Gemma", "range-fade"),
        ("48", None, None),
    ]

    only_onda = await history.get_trade_history(broker.service.client, bot="onda")
    assert [t["trade_id"] for t in only_onda["trades"]] == ["50"]

    only_strat = await history.get_trade_history(broker.service.client, strategy="range-fade")
    assert [t["trade_id"] for t in only_strat["trades"]] == ["49"]

    both_miss = await history.get_trade_history(
        broker.service.client, bot="onda", strategy="range-fade"
    )
    assert both_miss["trades"] == []


# ------------------------------------------------------------------ get_daily_summary filtering


async def test_get_daily_summary_surfaces_and_filters_bot_and_strategy(broker):
    now = datetime(2026, 1, 14, 6, 0, tzinfo=UTC)
    broker.service.orders.clock = lambda: now
    txs = [
        {
            "id": "101",
            "type": "ORDER_FILL",
            "time": "2026-01-14T01:00:00Z",
            "instrument": "EUR_USD",
            "units": "1000",
            "price": "1.10000",
            "reason": "MARKET_ORDER",
            "orderID": "100",
            "pl": "0.0000",
            "financing": "0.0000",
            "commission": "0.0000",
            "tradeOpened": {
                "tradeID": "10",
                "clientExtensions": {"tag": "bot:onda", "comment": "breakout"},
            },
        },
        {
            "id": "102",
            "type": "ORDER_FILL",
            "time": "2026-01-14T02:00:00Z",
            "instrument": "EUR_USD",
            "units": "-1000",
            "price": "1.10500",
            "reason": "TAKE_PROFIT_ORDER",
            "orderID": "101",
            "pl": "50.0000",
            "financing": "0.0000",
            "commission": "0.0000",
            # Closing fill omits clientExtensions; should inherit from trade 10 opened in window!
            "tradesClosed": [{"tradeID": "10"}],
        },
        {
            "id": "103",
            "type": "ORDER_FILL",
            "time": "2026-01-14T03:00:00Z",
            "instrument": "GBP_USD",
            "units": "-500",
            "price": "1.25000",
            "reason": "STOP_LOSS_ORDER",
            "orderID": "102",
            "pl": "-20.0000",
            "financing": "0.0000",
            "commission": "0.0000",
            "tradesClosed": [
                {
                    "tradeID": "9",
                    "clientExtensions": {"tag": "bot:narwy", "comment": "pullback"},
                }
            ],
        },
    ]
    respx.get(BASE + ACCOUNT + "/transactions").mock(
        return_value=httpx.Response(
            200,
            json={
                "pages": [
                    "https://api-fxpractice.oanda.com/v3/accounts/x/transactions/idrange?from=101&to=103"
                ]
            },
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(200, json={"transactions": txs})
    )

    unfiltered = await broker.service.get_daily_summary()
    assert Decimal(unfiltered["realized"]["net_realized_pl"]) == Decimal("30")
    assert [(f["id"], f["bot"], f["strategy"]) for f in unfiltered["fills"]] == [
        ("101", "onda", "breakout"),
        ("102", "onda", "breakout"),
        ("103", "narwy", "pullback"),
    ]

    onda_only = await broker.service.get_daily_summary(bot="onda")
    assert Decimal(onda_only["realized"]["net_realized_pl"]) == Decimal("50")
    assert onda_only["realized"]["fill_count"] == 2
    assert onda_only["realized"]["winning_closes"] == 1
    assert [f["id"] for f in onda_only["fills"]] == ["101", "102"]

    pullback_only = await broker.service.get_daily_summary(strategy="pullback")
    assert Decimal(pullback_only["realized"]["net_realized_pl"]) == Decimal("-20")
    assert [f["id"] for f in pullback_only["fills"]] == ["103"]


# ------------------------------------------------------------------ Listener fill messages


def test_listener_fill_messages_surface_bot_and_strategy_including_inherited_close():
    orders = OrderBook()
    # Order create teaches OrderBook the bot + strategy on order 100.
    orders.learn(
        {
            "id": "100",
            "type": "MARKET_ORDER",
            "instrument": "EUR_USD",
            "clientExtensions": {"tag": "bot:onda", "comment": "london-breakout"},
            "tradeClientExtensions": {"tag": "bot:onda", "comment": "london-breakout"},
        }
    )
    open_tx = fill(101, reason="MARKET_ORDER", trade="42", units="1000", opened=True, pl="0")
    open_tx["orderID"] = "100"
    open_tx["tradeOpened"]["clientExtensions"] = {
        "tag": "bot:onda",
        "comment": "london-breakout",
    }
    orders.learn(open_tx)
    open_ev = classify(open_tx, orders)
    assert open_ev.bot == "onda" and open_ev.strategy == "london-breakout"

    grouper = Grouper(2.0, FakeClock())
    grouper.add(open_ev)
    (g_open,) = grouper.drain()
    subj_open = subject_for(g_open, "SGD")
    body_open = body_for(g_open, "SGD")
    assert "[bot: onda, strategy: london-breakout]" in subj_open
    assert "Bot: onda" in body_open
    assert "Strategy: london-breakout" in body_open

    # Closing fill (TP hit on trade 42) has no clientExtensions directly -> inherits from trade 42!
    close_tx = fill(110, reason="TAKE_PROFIT_ORDER", trade="42", units="-1000", pl="12.50")
    close_ev = classify(close_tx, orders)
    assert close_ev.bot == "onda" and close_ev.strategy == "london-breakout"
    grouper.add(close_ev)
    (g_close,) = grouper.drain()
    assert "[bot: onda, strategy: london-breakout]" in subject_for(g_close, "SGD")
    assert "Bot: onda" in body_for(g_close, "SGD")


# ------------------------------------------------------------------ FastMCP tool pass-through


async def test_fastmcp_prepare_order_accepts_strategy_and_bot(broker, intent_data):
    app = create_server(broker.service.client.settings)
    try:
        raw = await app.call_tool(
            "prepare_order",
            {"intent": intent_data, "strategy": "ny-open", "bot": "anda"},
        )
        data = json.loads(raw[0].text)
        assert data["order_request"]["order"]["clientExtensions"] == {
            "tag": "bot:anda",
            "comment": "ny-open",
        }
        assert data["order_request"]["order"]["tradeClientExtensions"] == {
            "tag": "bot:anda",
            "comment": "ny-open",
        }
    finally:
        async with app.settings.lifespan(app):
            pass
