"""Offline tests for get_daily_summary and default FX session window selection."""

import json
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest
import respx

from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.pnl import default_summary_window
from oanda_mcp.safety import SafetyError
from oanda_mcp.server import create_server
from oanda_mcp.service import TradingService

from .conftest import ACCOUNT, BASE


@pytest.mark.parametrize(
    ("now", "expected_start", "expected_end", "expected_kind"),
    [
        # Tue 06:30 SGT = Mon 17:30 EST (< 3h after Mon 17:00 EST rollover) -> Mon completed session
        (
            datetime(2026, 1, 12, 22, 30, tzinfo=UTC),
            datetime(2026, 1, 11, 22, 0, tzinfo=UTC),
            datetime(2026, 1, 12, 22, 0, tzinfo=UTC),
            "completed_session",
        ),
        # Sat 06:30 SGT = Fri 17:30 EST (< 3h after Fri 17:00 EST) -> Fri completed session
        (
            datetime(2026, 1, 16, 22, 30, tzinfo=UTC),
            datetime(2026, 1, 15, 22, 0, tzinfo=UTC),
            datetime(2026, 1, 16, 22, 0, tzinfo=UTC),
            "completed_session",
        ),
        # Sun 06:30 SGT = Sat 17:30 EST -> steps back cleanly to Fri completed session!
        (
            datetime(2026, 1, 17, 22, 30, tzinfo=UTC),
            datetime(2026, 1, 15, 22, 0, tzinfo=UTC),
            datetime(2026, 1, 16, 22, 0, tzinfo=UTC),
            "completed_session",
        ),
        # Mon 06:30 SGT = Sun 17:30 EST -> steps back cleanly to Fri completed session!
        (
            datetime(2026, 1, 18, 22, 30, tzinfo=UTC),
            datetime(2026, 1, 15, 22, 0, tzinfo=UTC),
            datetime(2026, 1, 16, 22, 0, tzinfo=UTC),
            "completed_session",
        ),
        # Mid-day Wed 14:00 SGT = Wed 01:00 EST (>= 3h after Tue 17:00 EST) -> current session
        (
            datetime(2026, 1, 14, 6, 0, tzinfo=UTC),
            datetime(2026, 1, 13, 22, 0, tzinfo=UTC),
            datetime(2026, 1, 14, 6, 0, tzinfo=UTC),
            "current_session",
        ),
        # Summer EDT (UTC-4): Tue 06:30 SGT = Mon 18:30 EDT (< 3h after Mon 17:00 EDT = 21:00 UTC)
        (
            datetime(2026, 7, 13, 22, 30, tzinfo=UTC),
            datetime(2026, 7, 12, 21, 0, tzinfo=UTC),
            datetime(2026, 7, 13, 21, 0, tzinfo=UTC),
            "completed_session",
        ),
    ],
)
def test_default_summary_window_rollover_and_weekend(
    now, expected_start, expected_end, expected_kind
):
    start, end, kind = default_summary_window(now, "America/New_York", 17)
    assert (start, end, kind) == (expected_start, expected_end, expected_kind)


def test_default_summary_window_rejects_naive_datetime():
    with pytest.raises(SafetyError, match="timezone-aware"):
        default_summary_window(datetime(2026, 1, 14, 6, 0), "America/New_York", 17)


async def test_get_daily_summary_full_aggregation_sanitization_and_headroom(broker):
    # Wed 14:00 SGT = 06:00 UTC (current session since Tue 22:00 UTC).
    now = datetime(2026, 1, 14, 6, 0, tzinfo=UTC)
    broker.account.update(
        id="secret-account-id",
        currency="SGD",
        balance="10000.00",
        NAV="9980.00",
        unrealizedPL="-20.00",
        pl="-5000.00",  # lifetime P&L must NOT be used for daily realized or daily loss!
        openPositionCount=1,
        pendingOrderCount=1,
    )
    broker.positions = [
        {
            "instrument": "EUR_USD",
            "unrealizedPL": "-20.00",
            "long": {
                "units": "1000",
                "averagePrice": "1.10000",
                "unrealizedPL": "-20.00",
                "tradeIDs": ["10"],
            },
            "short": {"units": "0"},
        }
    ]
    broker.pending = [
        {
            "id": "20",
            "instrument": "GBP_USD",
            "type": "LIMIT",
            "state": "PENDING",
            "units": "500",
            "price": "1.25000",
        }
    ]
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
            # OANDA v20 represents charged fees as positive quantities that reduce balance.
            "commission": "0.5000",
            "guaranteedExecutionFee": "0.0000",
            "tradeOpened": {"tradeID": "10"},
            "accountBalance": "10000.00",
            "accountID": "secret-account-id",
            "userID": 42,
        },
        {
            "id": "102",
            "type": "ORDER_FILL",
            "time": "2026-01-14T02:00:00Z",
            "instrument": "GBP_USD",
            "units": "-500",
            "price": "1.26000",
            "reason": "TAKE_PROFIT_ORDER",
            "orderID": "101",
            "pl": "25.5000",
            "financing": "-0.5000",
            "commission": "0.0000",
            "guaranteedExecutionFee": "1.0000",
            "tradesClosed": [{"tradeID": "9"}],
            "accountBalance": "10024.00",
            "accountID": "secret-account-id",
        },
        {
            "id": "103",
            "type": "ORDER_FILL",
            "time": "2026-01-14T03:00:00Z",
            "instrument": "EUR_USD",
            "units": "-500",
            "price": "1.09500",
            "reason": "STOP_LOSS_ORDER",
            "orderID": "102",
            "pl": "-40.0000",
            "financing": "0.0000",
            "tradeReduced": {"tradeID": "8"},
        },
        {
            "id": "104",
            "type": "DAILY_FINANCING",
            "financing": "-1.5000",
        },
        {
            "id": "105",
            "type": "DIVIDEND_ADJUSTMENT",
            "dividendAdjustment": "2.0000",
        },
    ]
    respx.get(BASE + ACCOUNT + "/transactions").mock(
        return_value=httpx.Response(
            200,
            json={
                "pages": [
                    "https://api-fxpractice.oanda.com/v3/accounts/x/transactions/idrange?from=101&to=105"
                ]
            },
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(200, json={"transactions": txs})
    )

    settings = Settings(
        api_token="fake-test-token",
        account_id="test-account",
        allowed_instruments=("EUR_USD", "GBP_USD"),
        max_open_positions=3,
        max_daily_loss=Decimal("100"),
    )
    service = TradingService(OANDAClient(settings))
    service.orders.clock = lambda: now
    try:
        summary = await service.get_daily_summary()
        assert summary["window"] == {
            "start": "2026-01-13T22:00:00Z",
            "end": "2026-01-14T06:00:00Z",
            "tz": "America/New_York",
            "reset_hour": 17,
            "kind": "current_session",
        }
        # Account snapshot is sanitized: never leaks account id!
        assert "id" not in summary["account"]
        assert "secret-account-id" not in json.dumps(summary)
        assert summary["account"]["currency"] == "SGD"
        assert summary["account"]["nav"] == "9980.00"

        # Exact Decimal stringified realized totals:
        # trading_pl = 0 + 25.5 - 40.0 = -14.5000
        # financing = -0.5 + -1.5 = -2.0000
        # commission = 0.5000 (positive fee charged)
        # gfee = 1.0000 (positive fee charged)
        # dividend = 2.0000
        # net_realized_pl = -14.5 + -2.0 + 2.0 - 0.5 - 1.0 = -16.0000
        realized = summary["realized"]
        assert Decimal(realized["trading_pl"]) == Decimal("-14.5")
        assert Decimal(realized["financing"]) == Decimal("-2.0")
        assert Decimal(realized["commission"]) == Decimal("0.5")
        assert Decimal(realized["guaranteed_execution_fee"]) == Decimal("1.0")
        assert Decimal(realized["dividend_adjustment"]) == Decimal("2.0")
        assert Decimal(realized["net_realized_pl"]) == Decimal("-16.0")
        assert realized["fill_count"] == 3
        assert realized["opening_fills"] == 1
        assert realized["closing_fills"] == 2
        assert realized["winning_closes"] == 1
        assert realized["losing_closes"] == 1

        # Fills normalized and stripped of balance/account fields.
        assert len(summary["fills"]) == 3
        for fill in summary["fills"]:
            for forbidden in ("accountBalance", "accountID", "userID", "accountNumber"):
                assert forbidden not in fill

        assert len(summary["open_positions"]) == 1
        assert len(summary["pending_orders"]) == 1

        # Guardrails headroom: net_realized (-16) + unrealized (-20) => loss 36, remaining 64.
        g = summary["guardrails"]
        assert g["allowed_instruments"] == ["EUR_USD", "GBP_USD"]
        assert g["max_open_positions"] == 3
        assert g["open_positions_count"] == 1
        assert g["pending_entry_instruments_count"] == 1
        assert Decimal(g["daily_loss_used"]) == Decimal("36")
        assert Decimal(g["daily_loss_remaining"]) == Decimal("64")
        assert summary["truncated"] is False
    finally:
        await service.client.close()


async def test_get_daily_summary_completed_session_fetches_live_daily_loss_headroom(broker):
    # Tue 06:30 SGT = Mon 17:30 EST (< 3h after rollover): summary window is Mon session,
    # while MAX_DAILY_LOSS headroom checks the active post-rollover trading day!
    now = datetime(2026, 1, 12, 22, 30, tzinfo=UTC)
    broker.account["unrealizedPL"] = "0"
    calls = []

    def tx_handler(request):
        calls.append((request.url.params["from"], request.url.params["to"]))
        if request.url.params["from"] == "2026-01-11T22:00:00Z":
            return httpx.Response(
                200,
                json={
                    "pages": [
                        "https://api-fxpractice.oanda.com/v3/accounts/x/transactions/idrange?from=1&to=1"
                    ]
                },
            )
        return httpx.Response(200, json={"pages": []})

    respx.get(BASE + ACCOUNT + "/transactions").mock(side_effect=tx_handler)
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(
            200, json={"transactions": [{"id": "1", "type": "ORDER_FILL", "pl": "-80"}]}
        )
    )
    settings = Settings(
        api_token="fake-test-token",
        account_id="test-account",
        max_daily_loss=Decimal("100"),
    )
    service = TradingService(OANDAClient(settings))
    service.orders.clock = lambda: now
    try:
        summary = await service.get_daily_summary()
        assert summary["window"]["kind"] == "completed_session"
        assert Decimal(summary["realized"]["net_realized_pl"]) == Decimal("-80")
        # Live trading day (22:00 -> 22:30 UTC) has 0 loss, so full 100 headroom remains!
        assert Decimal(summary["guardrails"]["daily_loss_used"]) == Decimal("0")
        assert Decimal(summary["guardrails"]["daily_loss_remaining"]) == Decimal("100")
        assert calls == [
            ("2026-01-11T22:00:00Z", "2026-01-12T22:00:00Z"),
            ("2026-01-12T22:00:00Z", "2026-01-12T22:30:00Z"),
        ]
    finally:
        await service.client.close()


async def test_get_daily_summary_custom_window_truncation_and_validation(broker):
    many_pages = [
        f"https://api-fxpractice.oanda.com/v3/accounts/x/transactions/idrange?from={i}&to={i}"
        for i in range(1, 25)
    ]
    respx.get(BASE + ACCOUNT + "/transactions").mock(
        return_value=httpx.Response(200, json={"pages": many_pages})
    )
    idrange = respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(200, json={"transactions": []})
    )

    summary = await broker.service.get_daily_summary(
        start="2026-01-01T00:00:00Z", end="2026-01-02T00:00:00Z"
    )
    assert summary["window"]["kind"] == "custom"
    assert summary["truncated"] is True
    assert idrange.call_count == 20

    # start only defaults end to clock() now.
    respx.get(BASE + ACCOUNT + "/transactions").mock(
        return_value=httpx.Response(200, json={"pages": []})
    )
    start_only = await broker.service.get_daily_summary(start="2026-01-01T00:00:00Z")
    assert start_only["window"]["kind"] == "custom"
    assert start_only["window"]["start"] == "2026-01-01T00:00:00Z"
    assert start_only["window"]["end"].endswith("Z")

    # Validation errors:
    with pytest.raises(SafetyError, match="end requires start"):
        await broker.service.get_daily_summary(end="2026-01-02T00:00:00Z")
    with pytest.raises(SafetyError, match="before end"):
        await broker.service.get_daily_summary(
            start="2026-01-02T00:00:00Z", end="2026-01-01T00:00:00Z"
        )
    with pytest.raises(SafetyError, match="Invalid start"):
        await broker.service.get_daily_summary(start="not-a-timestamp")


async def test_mcp_get_daily_summary_tool_is_read_only(broker):
    respx.get(BASE + ACCOUNT + "/transactions").mock(
        return_value=httpx.Response(200, json={"pages": []})
    )
    app = create_server(broker.service.client.settings)
    try:
        content = await app.call_tool(
            "get_daily_summary",
            {"start": "2026-01-01T00:00:00Z", "end": "2026-01-02T00:00:00Z"},
        )
        data = json.loads(content[0].text)
        assert set(data.keys()) == {
            "window",
            "account",
            "realized",
            "fills",
            "open_positions",
            "pending_orders",
            "guardrails",
            "truncated",
        }
        assert "id" not in data["account"]
        assert not broker.posted
        assert all(call.request.method == "GET" for call in respx.calls)
    finally:
        async with app.settings.lifespan(app):
            pass
