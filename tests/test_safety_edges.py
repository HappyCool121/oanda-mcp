"""Regression coverage for race windows, precision collapse and fail-closed amendments."""

import asyncio
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
import respx

from oanda_mcp.models import OrderIntent
from oanda_mcp.outcomes import execution_result
from oanda_mcp.safety import SafetyError

from .conftest import ACCOUNT, BASE


async def test_concurrent_same_token_submits_only_once(broker, intent_data):
    prepared = await broker.service.orders.prepare(OrderIntent(**intent_data))
    results = await asyncio.gather(
        broker.service.orders.place(prepared["confirmation_token"]),
        broker.service.orders.place(prepared["confirmation_token"]),
        return_exceptions=True,
    )
    assert sum(isinstance(r, SafetyError) for r in results) == 1
    assert len(broker.posted) == 1


@pytest.mark.parametrize(("seconds", "message"), [(301, "Expired"), (31, "Stale")])
async def test_final_preflight_rechecks_token_and_quote_age(broker, intent_data, seconds, message):
    prepared = await broker.service.orders.prepare(OrderIntent(**intent_data))
    orders = broker.service.orders
    duplicate = orders.duplicate

    async def delayed_duplicate(*args, **kwargs):
        await duplicate(*args, **kwargs)
        orders.clock = lambda: broker.now + timedelta(seconds=seconds)

    orders.duplicate = delayed_duplicate
    with pytest.raises(SafetyError, match=message):
        await orders.place(prepared["confirmation_token"])
    assert not broker.posted


async def test_stop_collapses_to_entry_after_rounding(broker, intent_data):
    intent_data["stop_loss"]["value"] = "0.00000001"
    with pytest.raises(SafetyError, match="protective side"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


@pytest.mark.parametrize(
    "extra",
    [
        {"triggerCondition": "BID"},
        {"stopLossOnFill": {"price": "1.07", "timeInForce": "GTD"}},
        {"guaranteedStopLossOnFill": {"price": "1.07"}},
        {"trailingStopLossOnFill": {"distance": "0.01"}},
    ],
)
async def test_unsupported_pending_amendments_refuse(broker, extra):
    original = {
        "id": "1",
        "state": "PENDING",
        "type": "LIMIT",
        "instrument": "EUR_USD",
        "units": "1000",
        "price": "1.08000",
        "timeInForce": "GTC",
        "stopLossOnFill": {"price": "1.07900", "timeInForce": "GTC"},
        **extra,
    }
    respx.get(BASE + ACCOUNT + "/orders/1").respond(200, json={"order": original})
    with pytest.raises(SafetyError):
        await broker.service.modify_order("1", take_profit="1.09")
    assert all(call.request.method == "GET" for call in respx.calls)


async def test_resolved_yesterday_high_sell_risk_example(broker, intent_data):
    intent_data.update(
        direction="sell",
        order_type="limit",
        entry={"kind": "yesterday_high"},
        stop_loss={"kind": "distance", "value": "0.0020"},
        size={"kind": "risk", "risk_amount": "100", "currency": "USD"},
    )
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    preview = result["preview"]
    assert preview["entry"] == Decimal("1.11000")
    assert preview["quantity"] == 50000
    assert preview["risk_reward"] == 3
    assert result["order_request"]["order"]["units"] == "-50000"


async def test_broker_cancelled_market_is_not_reported_as_filled(broker, intent_data):
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    broker.post_route.respond(
        201,
        json={
            "orderCreateTransaction": {"id": "3"},
            "orderCancelTransaction": {"id": "4", "reason": "BOUNDS_VIOLATION"},
            "relatedTransactionIDs": ["3", "4"],
        },
    )
    execution = await broker.service.orders.place(result["confirmation_token"])
    assert execution["status"] == "cancelled"
    assert execution["order_id"] == "3"
    assert not execution["trade_ids"]


def test_fill_reduced_and_closed_trade_ids():
    result = execution_result(
        {
            "orderFillTransaction": {
                "id": "4",
                "orderID": "1",
                "units": "1000",
                "tradeReduced": {"tradeID": "2"},
                "tradesClosed": [{"tradeID": "3"}],
                "price": "1.1",
            }
        },
        {"type": "MARKET", "units": "1000", "timeInForce": "FOK"},
    )
    assert result["status"] == "filled"
    assert result["trade_ids"] == ["3", "2"]


async def test_untradeable_refuses_even_if_fresh(broker, intent_data):
    respx.get(BASE + ACCOUNT + "/pricing").respond(
        200,
        json={
            "prices": [
                {
                    "instrument": "EUR_USD",
                    "time": broker.now.isoformat(),
                    "tradeable": False,
                    "bids": [{"price": "1.09990"}],
                    "asks": [{"price": "1.10000"}],
                }
            ]
        },
    )
    with pytest.raises(SafetyError, match="not tradeable"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


async def test_malformed_json_never_leaks_broker_content(broker):
    respx.get(BASE + ACCOUNT + "/invalid").mock(return_value=httpx.Response(200, text="secret"))
    from oanda_mcp.client import BrokerError

    with pytest.raises(BrokerError, match="Invalid broker JSON") as error:
        await broker.service.client.get("/invalid")
    assert "secret" not in str(error.value)


async def test_dependent_pending_orders_resolve_trade_instrument_and_direction(broker):
    broker.pending = [
        {"id": "8", "type": "STOP_LOSS", "tradeID": "10", "price": "1.08"},
        {"id": "9", "type": "TAKE_PROFIT", "tradeID": "10", "price": "1.12"},
    ]
    trade = respx.get(BASE + ACCOUNT + "/trades/10").respond(
        200,
        json={
            "trade": {
                "instrument": "EUR_USD",
                "currentUnits": "1000",
                "state": "OPEN",
            }
        },
    )
    result = await broker.service.get_orders("EU")
    assert len(result["orders"]) == 2
    assert result["orders"][0]["instrument"] == "EUR_USD"
    assert result["orders"][0]["direction"] == "sell"
    assert result["orders"][0]["units"] == "-1000"
    assert trade.call_count == 1


async def test_no_completed_candle_reference_refuses(broker, intent_data):
    respx.get(url__regex=BASE + r"/v3/instruments/[^/]+/candles").respond(200, json={"candles": []})
    intent_data.update(order_type="limit", entry={"kind": "previous_candle_low"})
    with pytest.raises(SafetyError, match="No completed candle"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


async def test_fractional_cfd_partial_rounding(broker):
    respx.get(BASE + ACCOUNT + "/positions/SPX500_USD").respond(
        200,
        json={
            "position": {
                "long": {"units": "1.5"},
                "short": {"units": "0"},
            }
        },
    )
    route = respx.put(BASE + ACCOUNT + "/positions/SPX500_USD/close").respond(200, json={})
    result = await broker.service.close_position("SPX", "long", "50%")
    assert result["resolved_close"] == {"longUnits": "0.7"}
    assert route.call_count == 1
