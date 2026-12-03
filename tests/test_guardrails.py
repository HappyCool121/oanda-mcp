"""Comprehensive offline tests for ALLOWED_INSTRUMENTS, MAX_OPEN_POSITIONS, MAX_DAILY_LOSS,
shared pnl.py helpers, universal bypass invariants, and deploy/bin/launch-mcp guardrails.env."""

import os
import stat
import subprocess
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
import respx
from pydantic import ValidationError

from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.models import OrderIntent
from oanda_mcp.pnl import compute_daily_loss, fetch_period_pnl, trading_day_start
from oanda_mcp.safety import SafetyError
from oanda_mcp.service import TradingService

from .conftest import ACCOUNT, BASE

DEPLOY_LAUNCH_MCP = Path(__file__).resolve().parents[1] / "deploy" / "bin" / "launch-mcp"


def _service_with(broker, **setting_overrides):
    settings = Settings(
        api_token="fake-test-token",
        account_id="test-account",
        **setting_overrides,
    )
    service = TradingService(OANDAClient(settings))
    service.orders.clock = lambda: broker.now
    return service


def _mock_pnl(transactions, pages=None):
    if pages is None:
        pages = (
            [f"https://api-fxpractice.oanda.com/v3/accounts/x/transactions/idrange?from=1&to={len(transactions)}"]
            if transactions
            else []
        )
    tx_route = respx.get(BASE + ACCOUNT + "/transactions").mock(
        return_value=httpx.Response(
            200,
            json={"pages": pages, "count": len(transactions), "lastTransactionID": "999"},
        )
    )
    idrange_route = respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(200, json={"transactions": transactions})
    )
    return tx_route, idrange_route


# ------------------------------------------------------------------ Config validation


def test_guardrail_settings_defaults_and_env_parsing(monkeypatch):
    defaults = Settings.from_env()
    assert defaults.allowed_instruments is None
    assert defaults.max_open_positions is None
    assert defaults.max_open_positions_include_pending is True
    assert defaults.max_daily_loss is None
    assert defaults.daily_loss_reset_tz == "America/New_York"
    assert defaults.daily_loss_reset_hour == 17
    assert defaults.daily_loss_mode == "realized_plus_unrealized_drawdown"
    assert defaults.daily_loss_include_prospective is False
    assert defaults.price_drift_tolerance_pct == Decimal("0.25")
    assert defaults.market_price_bound_pct == Decimal("0.10")
    assert defaults.approval_max_drift_pct == Decimal("0.30")
    assert defaults.price_drift_tolerance is None
    assert defaults.approval_max_drift_pips is None
    assert defaults.price_drift_mode == "pct"
    assert defaults.approval_drift_mode == "pct"
    assert defaults.confirmation_ttl_seconds == 300

    # Empty strings act as unset for optional guardrails.
    monkeypatch.setenv("ALLOWED_INSTRUMENTS", "")
    monkeypatch.setenv("MAX_OPEN_POSITIONS", "")
    monkeypatch.setenv("MAX_DAILY_LOSS", "")
    monkeypatch.setenv("PRICE_DRIFT_TOLERANCE", "")
    monkeypatch.setenv("APPROVAL_MAX_DRIFT_PIPS", "")
    cleared = Settings.from_env()
    assert cleared.allowed_instruments is None
    assert cleared.max_open_positions is None
    assert cleared.max_daily_loss is None
    assert cleared.price_drift_tolerance is None
    assert cleared.approval_max_drift_pips is None
    assert cleared.price_drift_mode == "pct"
    assert cleared.approval_drift_mode == "pct"

    # Comma-separated, normalized case, deduplicated.
    monkeypatch.setenv("ALLOWED_INSTRUMENTS", "eur_usd, GBP_USD, EUR_USD")
    monkeypatch.setenv("MAX_OPEN_POSITIONS", "3")
    monkeypatch.setenv("MAX_OPEN_POSITIONS_INCLUDE_PENDING", "0")
    monkeypatch.setenv("MAX_DAILY_LOSS", "250.50")
    monkeypatch.setenv("DAILY_LOSS_RESET_TZ", "Asia/Singapore")
    monkeypatch.setenv("DAILY_LOSS_RESET_HOUR", "6")
    monkeypatch.setenv("DAILY_LOSS_MODE", "net_daily")
    monkeypatch.setenv("DAILY_LOSS_INCLUDE_PROSPECTIVE", "1")
    monkeypatch.setenv("APPROVAL_MAX_DRIFT_PIPS", "12.5")
    parsed = Settings.from_env()
    assert parsed.allowed_instruments == ("EUR_USD", "GBP_USD")
    assert parsed.max_open_positions == 3
    assert parsed.max_open_positions_include_pending is False
    assert parsed.max_daily_loss == Decimal("250.50")
    assert parsed.daily_loss_reset_tz == "Asia/Singapore"
    assert parsed.daily_loss_reset_hour == 6
    assert parsed.daily_loss_mode == "net_daily"
    assert parsed.daily_loss_include_prospective is True
    assert parsed.approval_max_drift_pips == Decimal("12.5")

    # JSON array form.
    monkeypatch.setenv("ALLOWED_INSTRUMENTS", '["EUR_USD", "SPX500_USD"]')
    assert Settings.from_env().allowed_instruments == ("EUR_USD", "SPX500_USD")


@pytest.mark.parametrize(
    ("env_name", "value"),
    [
        ("ALLOWED_INSTRUMENTS", "[]"),
        ("ALLOWED_INSTRUMENTS", "[bad"),
        ("ALLOWED_INSTRUMENTS", '{"EUR_USD": true}'),
        ("ALLOWED_INSTRUMENTS", "[123]"),
        ("ALLOWED_INSTRUMENTS", "EUR/USD"),
        ("ALLOWED_INSTRUMENTS", "EU"),
        ("ALLOWED_INSTRUMENTS", "EUR_USD,"),
        ("ALLOWED_INSTRUMENTS", ","),
        ("ALLOWED_INSTRUMENTS", "EUR_USD_EXTRA"),
        ("MAX_OPEN_POSITIONS", "0"),
        ("MAX_OPEN_POSITIONS", "-1"),
        ("MAX_OPEN_POSITIONS", "1.5"),
        ("MAX_OPEN_POSITIONS", "abc"),
        ("MAX_DAILY_LOSS", "0"),
        ("MAX_DAILY_LOSS", "-10"),
        ("MAX_DAILY_LOSS", "NaN"),
        ("DAILY_LOSS_RESET_TZ", "Mars/Olympus"),
        ("DAILY_LOSS_RESET_TZ", ""),
        ("DAILY_LOSS_RESET_HOUR", "-1"),
        ("DAILY_LOSS_RESET_HOUR", "24"),
        ("DAILY_LOSS_MODE", "lifetime"),
        ("APPROVAL_MAX_DRIFT_PIPS", "-0.1"),
    ],
)
def test_malformed_guardrail_env_rejected_at_startup(monkeypatch, env_name, value):
    monkeypatch.setenv(env_name, value)
    with pytest.raises((ValidationError, ValueError)):
        Settings.from_env()


# ------------------------------------------------------------------ ALLOWED_INSTRUMENTS


async def test_allowed_instruments_resolves_alias_first_and_blocks_disallowed(broker, intent_data):
    service = _service_with(broker, allowed_instruments=("EUR_USD",))
    try:
        # Alias "EU" resolves to EUR_USD -> allowed.
        intent_data["instrument"] = "EU"
        prepared = await service.orders.prepare(OrderIntent(**intent_data))
        assert prepared["preview"]["instrument"] == "EUR_USD"
        assert prepared["preview"]["guardrails"]["allowed_instruments"] == ["EUR_USD"]
        result = await service.orders.place(prepared["confirmation_token"])
        assert result["status"] == "filled"

        # Disallowed alias "GU" (GBP_USD) blocked on prepare.
        intent_data["instrument"] = "GU"
        with pytest.raises(SafetyError, match="ALLOWED_INSTRUMENTS"):
            await service.orders.prepare(OrderIntent(**intent_data))

        # Read tools remain unrestricted for disallowed instruments.
        assert (await service.get_price("GBP_USD"))["instrument"] == "GBP_USD"
        assert (await service.get_instruments("GBP_USD"))["instruments"][0]["name"] == "GBP_USD"
        assert (await service.get_orders("GBP_USD"))["orders"] == []
        assert (await service.get_positions("GBP_USD"))["positions"] == []
    finally:
        await service.client.close()


async def test_allowed_instruments_enforced_on_modify_order(broker):
    original = {
        "id": "1",
        "state": "PENDING",
        "type": "LIMIT",
        "instrument": "GBP_USD",
        "units": "1000",
        "price": "1.08000",
        "timeInForce": "GTC",
        "positionFill": "DEFAULT",
        "stopLossOnFill": {"price": "1.07900", "timeInForce": "GTC"},
    }
    broker.pending = [original]
    respx.get(BASE + ACCOUNT + "/orders/1").respond(200, json={"order": original})
    service = _service_with(broker, allowed_instruments=("EUR_USD",))
    try:
        with pytest.raises(SafetyError, match="ALLOWED_INSTRUMENTS"):
            await service.modify_order("1", entry_price=Decimal("1.08100"))
    finally:
        await service.client.close()


# ------------------------------------------------------------------ MAX_OPEN_POSITIONS


async def test_max_open_positions_blocks_new_allows_scale_in_and_reuses_http(broker, intent_data):
    broker.positions = [
        {
            "instrument": "GBP_USD",
            "long": {"units": "1000", "tradeIDs": ["1"]},
            "short": {"units": "0"},
        }
    ]
    broker.account["openPositionCount"] = 1
    open_route = respx.get(BASE + ACCOUNT + "/openPositions").mock(
        side_effect=lambda _: httpx.Response(200, json={"positions": broker.positions})
    )
    pending_route = respx.get(BASE + ACCOUNT + "/pendingOrders").mock(
        side_effect=lambda _: httpx.Response(200, json={"orders": broker.pending})
    )
    service = _service_with(broker, max_open_positions=1)
    try:
        # Adding EUR_USD would make 2 > 1 -> blocked with exact counts and cap.
        with pytest.raises(SafetyError, match=r"MAX_OPEN_POSITIONS \(1\).*1 open.*2"):
            await service.orders.prepare(OrderIntent(**intent_data))
        assert open_route.call_count == 1
        assert pending_route.call_count == 1

        # Scaling into already-open GBP_USD is allowed!
        intent_data["instrument"] = "GBP_USD"
        prepared = await service.orders.prepare(OrderIntent(**intent_data))
        assert open_route.call_count == 2
        assert pending_route.call_count == 2

        await service.orders.place(prepared["confirmation_token"])
        assert open_route.call_count == 3
        assert pending_route.call_count == 3
        assert len(broker.posted) == 1
    finally:
        await service.client.close()


async def test_max_open_positions_pending_entry_toggle_and_dependent_exits(broker, intent_data):
    broker.positions = []
    broker.account["openPositionCount"] = 0
    # Dependent STOP_LOSS/TAKE_PROFIT do NOT count; MARKET_IF_TOUCHED DOES count.
    broker.pending = [
        {"id": "1", "type": "STOP_LOSS", "tradeID": "10", "price": "1.05"},
        {"id": "2", "type": "TAKE_PROFIT", "tradeID": "10", "price": "1.15"},
        {
            "id": "3",
            "type": "MARKET_IF_TOUCHED",
            "instrument": "GBP_USD",
            "units": "1000",
            "price": "1.20000",
        },
    ]
    service_inc = _service_with(
        broker, max_open_positions=1, max_open_positions_include_pending=True
    )
    service_exc = _service_with(
        broker, max_open_positions=1, max_open_positions_include_pending=False
    )
    try:
        with pytest.raises(SafetyError, match=r"MAX_OPEN_POSITIONS \(1\).*1 pending-only"):
            await service_inc.orders.prepare(OrderIntent(**intent_data))

        prepared = await service_exc.orders.prepare(OrderIntent(**intent_data))
        assert prepared["preview"]["instrument"] == "EUR_USD"
    finally:
        await service_inc.client.close()
        await service_exc.client.close()


async def test_max_open_positions_fails_closed_on_summary_count_mismatch(broker, intent_data):
    broker.positions = []
    broker.account["openPositionCount"] = 2
    service = _service_with(broker, max_open_positions=5)
    try:
        with pytest.raises(SafetyError, match="Broker summary reports 2 open positions"):
            await service.orders.prepare(OrderIntent(**intent_data))
    finally:
        await service.client.close()


async def test_max_open_positions_toctou_blocks_at_place_time(broker, intent_data):
    broker.positions = []
    broker.account["openPositionCount"] = 0
    service = _service_with(broker, max_open_positions=1)
    try:
        prepared = await service.orders.prepare(OrderIntent(**intent_data))
        # Another bot opens GBP_USD between prepare and place!
        broker.positions = [
            {
                "instrument": "GBP_USD",
                "long": {"units": "500", "tradeIDs": ["99"]},
                "short": {"units": "0"},
            }
        ]
        broker.account["openPositionCount"] = 1
        with pytest.raises(SafetyError, match="MAX_OPEN_POSITIONS"):
            await service.orders.place(prepared["confirmation_token"])
        assert not broker.posted
    finally:
        await service.client.close()


async def test_max_open_positions_modify_order_excludes_original_id(broker):
    original = {
        "id": "10",
        "state": "PENDING",
        "type": "LIMIT",
        "instrument": "EUR_USD",
        "units": "1000",
        "price": "1.08000",
        "timeInForce": "GTC",
        "positionFill": "DEFAULT",
        "stopLossOnFill": {"price": "1.07900", "timeInForce": "GTC"},
    }
    broker.positions = []
    broker.account["openPositionCount"] = 0
    broker.pending = [original]
    respx.get(BASE + ACCOUNT + "/orders/10").respond(200, json={"order": original})
    put_route = respx.put(BASE + ACCOUNT + "/orders/10").respond(
        201, json={"orderCancelTransaction": {"id": "11"}, "orderCreateTransaction": {"id": "12"}}
    )
    service = _service_with(broker, max_open_positions=1, max_open_positions_include_pending=True)
    try:
        # Amending order 10 excludes order 10 from pending count -> 1 <= 1 allowed!
        res = await service.modify_order("10", entry_price=Decimal("1.08100"))
        assert res["replacement_order_id"] == "12"
        assert put_route.call_count == 1

        # Add a second pending instrument -> amending order 10 now sees 2 > 1 -> blocked!
        broker.pending.append(
            {
                "id": "20",
                "state": "PENDING",
                "type": "LIMIT",
                "instrument": "GBP_USD",
                "units": "1000",
                "price": "1.20000",
            }
        )
        with pytest.raises(SafetyError, match="MAX_OPEN_POSITIONS"):
            await service.modify_order("10", entry_price=Decimal("1.08200"))
        assert put_route.call_count == 1
    finally:
        await service.client.close()


# ------------------------------------------------------------------ pnl.py & MAX_DAILY_LOSS


@pytest.mark.parametrize(
    ("now", "tz", "hour", "expected"),
    [
        # Standard time (EST = UTC-5): 17:00 EST = 22:00 UTC
        (
            datetime(2026, 1, 15, 21, 59, tzinfo=UTC),
            "America/New_York",
            17,
            datetime(2026, 1, 14, 22, 0, tzinfo=UTC),
        ),
        (
            datetime(2026, 1, 15, 22, 0, tzinfo=UTC),
            "America/New_York",
            17,
            datetime(2026, 1, 15, 22, 0, tzinfo=UTC),
        ),
        # Daylight saving time (EDT = UTC-4): 17:00 EDT = 21:00 UTC
        (
            datetime(2026, 7, 15, 20, 59, tzinfo=UTC),
            "America/New_York",
            17,
            datetime(2026, 7, 14, 21, 0, tzinfo=UTC),
        ),
        (
            datetime(2026, 7, 15, 21, 0, tzinfo=UTC),
            "America/New_York",
            17,
            datetime(2026, 7, 15, 21, 0, tzinfo=UTC),
        ),
        # DST spring-forward (2026-03-08): before 17:00 EDT -> 2026-03-07 17:00 EST (22:00 UTC)
        (
            datetime(2026, 3, 8, 20, 30, tzinfo=UTC),
            "America/New_York",
            17,
            datetime(2026, 3, 7, 22, 0, tzinfo=UTC),
        ),
        # DST fall-back (2026-11-01): before 17:00 EST -> 2026-10-31 17:00 EDT (21:00 UTC)
        (
            datetime(2026, 11, 1, 21, 30, tzinfo=UTC),
            "America/New_York",
            17,
            datetime(2026, 10, 31, 21, 0, tzinfo=UTC),
        ),
    ],
)
def test_trading_day_start_handles_dst(now, tz, hour, expected):
    assert trading_day_start(now, tz, hour) == expected


@pytest.mark.parametrize(
    ("realized", "unrealized", "mode", "expected"),
    [
        (Decimal("-80"), Decimal("50"), "realized", Decimal("80")),
        (Decimal("-80"), Decimal("50"), "realized_plus_unrealized_drawdown", Decimal("80")),
        (Decimal("-80"), Decimal("50"), "net_daily", Decimal("30")),
        (Decimal("30"), Decimal("-90"), "realized", Decimal("0")),
        (Decimal("30"), Decimal("-90"), "realized_plus_unrealized_drawdown", Decimal("60")),
        (Decimal("30"), Decimal("-90"), "net_daily", Decimal("60")),
        (Decimal("-50"), Decimal("-60"), "realized", Decimal("50")),
        (Decimal("-50"), Decimal("-60"), "realized_plus_unrealized_drawdown", Decimal("110")),
        (Decimal("-50"), Decimal("-60"), "net_daily", Decimal("110")),
        (Decimal("50"), Decimal("20"), "realized_plus_unrealized_drawdown", Decimal("0")),
    ],
)
def test_compute_daily_loss_modes(realized, unrealized, mode, expected):
    assert compute_daily_loss(realized, unrealized, mode) == expected


async def test_fetch_period_pnl_sums_all_types_across_pages_and_ignores_untrusted_host():
    client = OANDAClient(Settings(api_token="fake-test-token", account_id="test-account"))
    try:
        tx_route = respx.get(BASE + ACCOUNT + "/transactions").mock(
            return_value=httpx.Response(
                200,
                json={
                    "pages": [
                        "https://evil.example/v3/accounts/other/transactions/idrange?from=10&to=12",
                        "https://api-fxpractice.oanda.com/v3/accounts/x/transactions/idrange?from=12&to=14",
                    ]
                },
            )
        )
        page_rows = {
            ("10", "12"): [
                {
                    "id": "10",
                    "type": "ORDER_FILL",
                    "pl": "-40.25",
                    "financing": "-1.10",
                    # OANDA v20 represents charged fees as positive quantities that reduce balance.
                    "commission": "0.50",
                    "guaranteedExecutionFee": "0.15",
                    "tradeOpened": None,
                    "tradesClosed": [{"tradeID": "1"}],
                    "accountBalance": "999999",
                    "accountID": "secret-id",
                },
                {
                    "id": "11",
                    "type": "DAILY_FINANCING",
                    "financing": "-2.00",
                },
                {
                    "id": "12",
                    "type": "DIVIDEND_ADJUSTMENT",
                    "dividendAdjustment": "3.00",
                },
            ],
            ("12", "14"): [
                # Duplicate boundary id 12 must not be double counted!
                {
                    "id": "12",
                    "type": "DIVIDEND_ADJUSTMENT",
                    "dividendAdjustment": "3.00",
                },
                {
                    "id": "13",
                    "type": "ORDER_FILL",
                    "pl": "10.00",
                    "financing": "0.00",
                    "tradesClosed": [{"tradeID": "2"}],
                },
            ],
        }
        idrange = respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
            side_effect=lambda r: httpx.Response(
                200,
                json={"transactions": page_rows[(r.url.params["from"], r.url.params["to"])]},
            )
        )
        start = datetime(2026, 1, 14, 22, 0, tzinfo=UTC)
        end = datetime(2026, 1, 15, 10, 0, tzinfo=UTC)
        res = await fetch_period_pnl(client, start, end, fail_on_truncation=True)
        assert tx_route.calls[0].request.url.params["pageSize"] == "1000"
        assert idrange.call_count == 2
        assert res["trading_pl"] == Decimal("-30.25")
        assert res["financing"] == Decimal("-3.10")
        assert res["commission"] == Decimal("0.50")
        assert res["guaranteed_execution_fee"] == Decimal("0.15")
        assert res["dividend_adjustment"] == Decimal("3.00")
        assert res["net_realized_pl"] == Decimal("-31.00")
        assert res["fill_count"] == 2
        assert res["closing_fills"] == 2
        assert res["winning_closes"] == 1
        assert res["losing_closes"] == 1
        assert res["truncated"] is False
        assert "accountBalance" not in res["fills"][0]
        assert "accountID" not in res["fills"][0]
    finally:
        await client.close()


@pytest.mark.parametrize("field", ["commission", "guaranteedExecutionFee"])
async def test_fetch_period_pnl_rejects_unexpected_negative_fees(field):
    client = OANDAClient(Settings(api_token="fake-test-token", account_id="test-account"))
    start = datetime(2026, 1, 14, 22, 0, tzinfo=UTC)
    end = datetime(2026, 1, 15, 10, 0, tzinfo=UTC)
    _mock_pnl([{"id": "1", "type": "ORDER_FILL", "pl": "0", field: "-0.50"}])
    try:
        with pytest.raises(SafetyError, match=f"Unexpected negative fee.*{field}"):
            await fetch_period_pnl(client, start, end, fail_on_truncation=True)
    finally:
        await client.close()


async def test_positive_fees_increase_daily_loss_and_trigger_cap(broker, intent_data):
    # Trading P&L is -45 (under 50 cap), but positive fees (4 + 2 = 6) push net loss to 51 >= 50!
    broker.account["unrealizedPL"] = "0"
    _mock_pnl(
        [
            {
                "id": "1",
                "type": "ORDER_FILL",
                "pl": "-45.00",
                "commission": "4.00",
                "guaranteedExecutionFee": "2.00",
            }
        ]
    )
    service = _service_with(broker, max_daily_loss=Decimal("50"))
    try:
        with pytest.raises(SafetyError, match=r"Daily loss \(51\.00 .*reached MAX_DAILY_LOSS"):
            await service.orders.prepare(OrderIntent(**intent_data))
    finally:
        await service.client.close()


async def test_fetch_period_pnl_fails_closed_on_truncation_and_broker_errors():
    client = OANDAClient(Settings(api_token="fake-test-token", account_id="test-account"))
    start = datetime(2026, 1, 14, 22, 0, tzinfo=UTC)
    end = datetime(2026, 1, 15, 10, 0, tzinfo=UTC)
    try:
        many_pages = [
            f"https://api-fxpractice.oanda.com/v3/accounts/x/transactions/idrange?from={i}&to={i}"
            for i in range(1, 22)
        ]
        respx.get(BASE + ACCOUNT + "/transactions").mock(
            return_value=httpx.Response(200, json={"pages": many_pages})
        )
        with pytest.raises(SafetyError, match="exceeds 20 pages"):
            await fetch_period_pnl(client, start, end, max_pages=20, fail_on_truncation=True)

        # HTTP 500 -> fail-closed SafetyError when fail_on_truncation=True.
        respx.get(BASE + ACCOUNT + "/transactions").mock(return_value=httpx.Response(500, json={}))
        with pytest.raises(SafetyError, match="Failed to read daily P&L"):
            await fetch_period_pnl(client, start, end, fail_on_truncation=True)

        # Zero-width window [t, t] returns empty without hitting broker.
        empty = await fetch_period_pnl(client, start, start, fail_on_truncation=True)
        assert empty["net_realized_pl"] == Decimal("0")
    finally:
        await client.close()


async def test_max_daily_loss_ignores_lifetime_pl_and_enforces_modes_and_prospective(
    broker, intent_data
):
    # Lifetime account["pl"] is hugely negative (-99999), but daily transactions are -40!
    broker.account["pl"] = "-99999"
    broker.account["unrealizedPL"] = "20"
    _mock_pnl([{"id": "1", "type": "ORDER_FILL", "pl": "-40"}])

    service = _service_with(
        broker,
        max_daily_loss=Decimal("50"),
        daily_loss_mode="realized_plus_unrealized_drawdown",
        daily_loss_include_prospective=False,
    )
    try:
        # Daily loss = 40 < 50 -> allowed; preview reports guardrails headroom!
        prepared = await service.orders.prepare(OrderIntent(**intent_data))
        g = prepared["preview"]["guardrails"]
        assert g["daily_loss_used"] == Decimal("40")
        assert g["daily_loss_remaining"] == Decimal("10")
        assert g["daily_loss_window_start"].endswith("Z")

        # TOCTOU: unrealized drawdown drops to -15 before place -> daily loss = 55 >= 50 -> blocked!
        broker.account["unrealizedPL"] = "-15"
        with pytest.raises(SafetyError, match="MAX_DAILY_LOSS"):
            await service.orders.place(prepared["confirmation_token"])
        assert not broker.posted
    finally:
        await service.client.close()

    # Prospective mode: daily loss 48 + modeled_stop_risk 2.1 = 50.1 > 50 -> blocked!
    broker.account["unrealizedPL"] = "0"
    _mock_pnl([{"id": "1", "type": "ORDER_FILL", "pl": "-48"}])
    service_prospective = _service_with(
        broker,
        max_daily_loss=Decimal("50"),
        daily_loss_include_prospective=True,
    )
    try:
        with pytest.raises(SafetyError, match="prospective stop risk"):
            await service_prospective.orders.prepare(OrderIntent(**intent_data))

        # Exact boundary: daily loss 47.9 + modeled_stop_risk 2.1 = 50.0 == 50 -> allowed!
        _mock_pnl([{"id": "1", "type": "ORDER_FILL", "pl": "-47.9"}])
        prepared_edge = await service_prospective.orders.prepare(OrderIntent(**intent_data))
        assert prepared_edge["preview"]["guardrails"]["daily_loss_remaining"] == Decimal("2.1")

        # Exact boundary: daily loss == MAX_DAILY_LOSS (50 >= 50) -> blocked!
        _mock_pnl([{"id": "1", "type": "ORDER_FILL", "pl": "-50"}])
        with pytest.raises(SafetyError, match="reached MAX_DAILY_LOSS"):
            await service_prospective.orders.prepare(OrderIntent(**intent_data))
    finally:
        await service_prospective.client.close()


# ------------------------------------------------------------------ Universal Bypass Invariant


async def test_exit_tools_and_pure_reducing_market_bypass_all_three_guardrails(broker, intent_data):
    # Activate AND breach ALL 3 guardrails simultaneously!
    # Disallow EUR_USD, max 1 open position (already have 2), max daily loss 10 (already lost 500)!
    broker.positions = [
        {
            "instrument": "EUR_USD",
            "long": {"units": "1000", "tradeIDs": ["10"]},
            "short": {"units": "0"},
        },
        {
            "instrument": "GBP_USD",
            "long": {"units": "1000", "tradeIDs": ["11"]},
            "short": {"units": "0"},
        },
    ]
    broker.account["openPositionCount"] = 2
    broker.account["unrealizedPL"] = "-500"
    tx_route, _ = _mock_pnl([{"id": "1", "type": "ORDER_FILL", "pl": "-500"}])

    service = _service_with(
        broker,
        allowed_instruments=("SPX500_USD",),
        max_open_positions=1,
        max_daily_loss=Decimal("10"),
    )
    try:
        # 1. close_position ALWAYS bypasses all 3 guardrails.
        respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(
            200, json={"position": {"long": {"units": "1000"}, "short": {"units": "0"}}}
        )
        respx.put(BASE + ACCOUNT + "/positions/EUR_USD/close").respond(
            200,
            json={
                "longOrderCreateTransaction": {"id": "9"},
                "longOrderFillTransaction": {
                    "id": "10",
                    "orderID": "9",
                    "units": "-1000",
                    "type": "ORDER_FILL",
                },
            },
        )
        closed = await service.close_position("EUR_USD", "long", "ALL")
        assert closed["status"] == "filled"

        # 2. cancel_order ALWAYS bypasses all 3 guardrails.
        respx.put(BASE + ACCOUNT + "/orders/5/cancel").respond(
            200, json={"orderCancelTransaction": {"id": "6"}}
        )
        cancelled = await service.cancel_order("5")
        assert cancelled["cancelled"][0]["order_id"] == "5"

        # 3. modify_position ALWAYS bypasses all 3 guardrails.
        respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(
            200,
            json={
                "position": {"long": {"units": "1000", "tradeIDs": ["10"]}, "short": {"units": "0"}}
            },
        )
        respx.get(BASE + ACCOUNT + "/trades/10").respond(
            200,
            json={
                "trade": {
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09000",
                    "stopLossOrder": {"price": "1.08000"},
                }
            },
        )
        respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            200, json={"stopLossOrderTransaction": {"id": "12"}}
        )
        modified = await service.modify_position("EUR_USD", stop_loss=Decimal("1.09500"))
        assert len(modified["updated_trades"]) == 1

        # 4. Pure-reducing market SELL 500 EUR_USD (netting vs long 1000) bypasses all 3!
        reduce_intent = {
            "instrument": "EUR_USD",
            "direction": "sell",
            "order_type": "market",
            "stop_loss": {"kind": "distance", "value": "0.001"},
            "size": {"kind": "units", "units": "500"},
        }
        prepared = await service.orders.prepare(OrderIntent(**reduce_intent))
        assert prepared["preview"]["position_effect"]["estimated_units_opened"] == 0
        assert prepared["preview"]["guardrails"]["bypassed_pure_reducing"] is True
        placed = await service.orders.place(prepared["confirmation_token"])
        assert placed["status"] == "filled"
        assert tx_route.call_count == 0  # Daily loss was never even queried!

        # 5. Flipping market SELL 1500 EUR_USD (opens 500 net short) does NOT bypass!
        later = broker.now + timedelta(seconds=service.orders.settings.duplicate_window_seconds + 1)
        broker.timestamp = later.isoformat()
        service.orders.clock = lambda: later
        flip_intent = {**reduce_intent, "size": {"kind": "units", "units": "1500"}}
        with pytest.raises(SafetyError, match="ALLOWED_INSTRUMENTS"):
            await service.orders.prepare(OrderIntent(**flip_intent))

        # 6. Hedging mode SELL 500 EUR_USD opens a new short (does NOT reduce) -> does NOT bypass!
        broker.account["hedgingEnabled"] = True
        with pytest.raises(SafetyError, match="ALLOWED_INSTRUMENTS"):
            await service.orders.prepare(OrderIntent(**reduce_intent))
        broker.account["hedgingEnabled"] = False

        # 7. Pending LIMIT SELL 500 EUR_USD does NOT bypass!
        limit_reduce = {
            "instrument": "EUR_USD",
            "direction": "sell",
            "order_type": "limit",
            "entry": {"kind": "absolute", "price": "1.11000"},
            "stop_loss": {"kind": "distance", "value": "0.001"},
            "size": {"kind": "units", "units": "500"},
        }
        with pytest.raises(SafetyError, match="ALLOWED_INSTRUMENTS"):
            await service.orders.prepare(OrderIntent(**limit_reduce))
    finally:
        await service.client.close()


# ------------------------------------------------------------------ deploy/bin/launch-mcp


def test_launch_mcp_sources_optional_guardrails_and_preserves_practice_invariant(tmp_path):
    home_dir = tmp_path / "home_install"
    fake_bin = home_dir / "current" / "venv" / "bin"
    fake_bin.mkdir(parents=True)
    stub = fake_bin / "oanda-mcp"
    stub.write_text("#!/bin/sh\nenv\n")
    stub.chmod(stub.stat().st_mode | stat.S_IXUSR)

    creds = tmp_path / "practice.env"
    creds.write_text("OANDA_API_TOKEN=tok-test\nOANDA_ACCOUNT_ID=acct-test\n")

    def run_launcher(extra_env, check=True):
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(tmp_path),
            "OANDA_MCP_HOME": str(home_dir),
            "OANDA_CREDENTIALS_FILE": str(creds),
            **extra_env,
        }
        proc = subprocess.run(
            ["/bin/sh", str(DEPLOY_LAUNCH_MCP)],
            capture_output=True,
            text=True,
            env=env,
            check=check,
        )
        if not check:
            return proc
        out = {}
        for line in proc.stdout.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                out[k] = v
        return out

    # 1. Absent non-symlink default guardrails.env is skipped; caller's 0 is preserved.
    env_no_file = run_launcher({"OANDA_TRADING_DISABLED": "0"})
    assert env_no_file["OANDA_ENV"] == "practice"
    assert "OANDA_ALLOW_LIVE" not in env_no_file
    assert env_no_file["OANDA_TRADING_DISABLED"] == "0"

    # 2. Explicitly set OANDA_CONFIG_FILE that is missing or a dangling symlink fails closed.
    missing_explicit = run_launcher(
        {"OANDA_CONFIG_FILE": str(tmp_path / "missing.env"), "OANDA_TRADING_DISABLED": "0"},
        check=False,
    )
    assert missing_explicit.returncode == 1

    dangling_explicit = tmp_path / "dangling-explicit.env"
    dangling_explicit.symlink_to(tmp_path / "no-such-target")
    dangling_explicit_res = run_launcher(
        {"OANDA_CONFIG_FILE": str(dangling_explicit), "OANDA_TRADING_DISABLED": "0"},
        check=False,
    )
    assert dangling_explicit_res.returncode == 1

    # 3. Dangling symlink or unreadable file at default path fails closed.
    default_cfg_dir = tmp_path / ".config" / "oanda-mcp"
    default_cfg_dir.mkdir(parents=True)
    default_guardrails = default_cfg_dir / "guardrails.env"
    default_guardrails.symlink_to(tmp_path / "missing-default-target")
    dangling_default_res = run_launcher({"OANDA_TRADING_DISABLED": "0"}, check=False)
    assert dangling_default_res.returncode == 1
    default_guardrails.unlink()

    default_guardrails.write_text("MAX_DAILY_LOSS=50\n")
    default_guardrails.chmod(0o000)
    try:
        unreadable_default_res = run_launcher({"OANDA_TRADING_DISABLED": "0"}, check=False)
        assert unreadable_default_res.returncode == 1
    finally:
        default_guardrails.chmod(0o600)
        default_guardrails.unlink()

    # 4. guardrails.env exports caps and CANNOT relax practice-only safety.
    guardrails = tmp_path / "guardrails.env"
    guardrails.write_text(
        "ALLOWED_INSTRUMENTS=EUR_USD,GBP_USD\n"
        "MAX_OPEN_POSITIONS=2\n"
        "MAX_DAILY_LOSS=150\n"
        "OANDA_ENV=live\n"
        "OANDA_ALLOW_LIVE=1\n"
    )
    env_with_file = run_launcher(
        {
            "OANDA_CONFIG_FILE": str(guardrails),
            "OANDA_TRADING_DISABLED": "0",
        }
    )
    assert env_with_file["ALLOWED_INSTRUMENTS"] == "EUR_USD,GBP_USD"
    assert env_with_file["MAX_OPEN_POSITIONS"] == "2"
    assert env_with_file["MAX_DAILY_LOSS"] == "150"
    assert env_with_file["OANDA_ENV"] == "practice"
    assert "OANDA_ALLOW_LIVE" not in env_with_file
    assert env_with_file["OANDA_TRADING_DISABLED"] == "0"

    # 5. guardrails.env can ONLY disable trading (0 -> 1), NEVER enable for a read-only caller.
    guardrails.write_text("OANDA_TRADING_DISABLED=0\n")
    assert run_launcher({"OANDA_CONFIG_FILE": str(guardrails)})["OANDA_TRADING_DISABLED"] == "1"
    assert (
        run_launcher({"OANDA_CONFIG_FILE": str(guardrails), "OANDA_TRADING_DISABLED": "1"})[
            "OANDA_TRADING_DISABLED"
        ]
        == "1"
    )

    # 6. guardrails.env can act as an emergency universal kill switch even when caller passed 0.
    guardrails.write_text("OANDA_TRADING_DISABLED=1\nMAX_DAILY_LOSS=50\n")
    env_kill = run_launcher(
        {
            "OANDA_CONFIG_FILE": str(guardrails),
            "OANDA_TRADING_DISABLED": "0",
        }
    )
    assert env_kill["OANDA_TRADING_DISABLED"] == "1"
    assert env_kill["MAX_DAILY_LOSS"] == "50"
