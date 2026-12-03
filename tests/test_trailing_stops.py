"""Offline tests for native trailing stops on new orders and open trades."""

import json
from decimal import Decimal

import httpx
import pytest
import respx
from pydantic import ValidationError

from oanda_mcp.models import OrderIntent
from oanda_mcp.safety import SafetyError
from oanda_mcp.server import create_server

from .conftest import ACCOUNT, BASE, spec


def test_order_intent_requires_at_least_one_stop():
    with pytest.raises(ValidationError, match="stop_loss and/or trailing_stop"):
        OrderIntent(
            instrument="EUR_USD",
            direction="buy",
            order_type="market",
            size={"kind": "units", "units": "1000"},
        )


def test_order_intent_accepts_trailing_stop_without_fixed_stop():
    intent = OrderIntent(
        instrument="EUR_USD",
        direction="buy",
        order_type="market",
        trailing_stop={"distance_pips": "15"},
        size={"kind": "units", "units": "1000"},
    )
    assert intent.stop_loss is None
    assert intent.trailing_stop.distance_pips == Decimal("15")


@pytest.mark.parametrize("bad_pips", ["0", "-5", "NaN", "Infinity"])
def test_trailing_stop_rejects_non_positive_or_non_finite_pips(bad_pips):
    with pytest.raises(ValidationError):
        OrderIntent(
            instrument="EUR_USD",
            direction="buy",
            order_type="market",
            trailing_stop={"distance_pips": bad_pips},
        )


@pytest.mark.parametrize(
    ("direction", "entry_price", "expected_trigger"),
    [
        ("buy", Decimal("1.10000"), Decimal("1.09850")),
        ("sell", Decimal("1.09990"), Decimal("1.10140")),
    ],
)
async def test_prepare_and_place_trailing_stop_only_long_and_short(
    broker, direction, entry_price, expected_trigger
):
    intent = OrderIntent(
        instrument="EUR_USD",
        direction=direction,
        order_type="market",
        trailing_stop={"distance_pips": "15"},
        take_profit={"kind": "risk_reward", "ratio": "2"},
        size={"kind": "units", "units": "1000"},
    )
    prepared = await broker.service.orders.prepare(intent)
    order = prepared["order_request"]["order"]
    assert "stopLossOnFill" not in order
    assert order["trailingStopLossOnFill"] == {"distance": "0.00150", "timeInForce": "GTC"}

    preview = prepared["preview"]
    assert preview["entry"] == entry_price
    assert preview["stop_loss"] is None
    assert preview["trailing_stop_pips"] == Decimal("15")
    assert preview["trailing_stop_distance"] == Decimal("0.00150")
    assert preview["trailing_stop_trigger"] == expected_trigger
    # Risk is modeled from trailing stop distance (0.00150 * 1000 = 1.50 USD).
    assert preview["risk_amount"] == Decimal("1.50000")
    assert preview["modeled_stop_risk"] == Decimal("1.50000")
    assert preview["risk_reward"] == Decimal("2")

    # Preview table surfaces pips, price distance, and starting trigger.
    table = prepared["preview_table"]
    assert "trailing_stop_pips" in table and "15" in table
    assert "trailing_stop_distance" in table and "0.00150" in table
    assert "trailing_stop_trigger" in table and str(expected_trigger) in table

    # Canonical intent preserves trailing_stop and marks repricing_mode relative.
    assert prepared["canonical_intent"]["trailing_stop"] == {"distance_pips": "15"}
    assert prepared["approval_context"]["repricing_mode"] == "relative_exits"

    # Place succeeds and revalidates without fixed stop_loss.
    execution = await broker.service.orders.place(prepared["confirmation_token"])
    assert execution["status"] == "filled"
    assert broker.posted[0]["order"]["trailingStopLossOnFill"] == {
        "distance": "0.00150",
        "timeInForce": "GTC",
    }


@pytest.mark.parametrize(
    ("direction", "fixed_dist", "trail_pips", "expected_risk_at_entry", "expected_adverse_risk"),
    [
        # Buy: entry 1.10000, priceBound 1.10110 (0.10% = 11 pips adverse).
        # Fixed SL 10 pips (21 pips from bound) vs trailing 30 pips -> fixed is nearer.
        ("buy", "0.00100", "30", Decimal("1.00000"), Decimal("2.10000")),
        # Fixed SL 30 pips (41 pips from bound) vs trailing 10 pips -> trailing is nearer.
        ("buy", "0.00300", "10", Decimal("1.00000"), Decimal("1.00000")),
        # Sell: entry 1.09990, priceBound 1.09881 (0.10% = 10.9 pips adverse).
        # Fixed SL 10 pips (20.9 pips from bound) vs trailing 30 pips -> fixed is nearer.
        ("sell", "0.00100", "30", Decimal("1.00000"), Decimal("2.09000")),
        # Fixed SL 30 pips (40.9 pips from bound) vs trailing 10 pips -> trailing is nearer.
        ("sell", "0.00300", "10", Decimal("1.00000"), Decimal("1.00000")),
    ],
)
async def test_risk_modeled_from_nearest_stop_when_both_fixed_and_trailing_present(
    broker, direction, fixed_dist, trail_pips, expected_risk_at_entry, expected_adverse_risk
):
    intent = OrderIntent(
        instrument="EUR_USD",
        direction=direction,
        order_type="market",
        stop_loss={"kind": "distance", "value": fixed_dist},
        trailing_stop={"distance_pips": trail_pips},
        size={"kind": "units", "units": "1000"},
    )
    prepared = await broker.service.orders.prepare(intent)
    order = prepared["order_request"]["order"]
    assert "stopLossOnFill" in order
    assert "trailingStopLossOnFill" in order
    assert prepared["preview"]["risk_amount"] == expected_risk_at_entry
    assert prepared["preview"]["modeled_stop_risk"] == expected_adverse_risk
    execution = await broker.service.orders.place(prepared["confirmation_token"])
    assert execution["status"] == "filled"


async def test_trailing_stop_validates_instrument_min_and_max_bounds(broker):
    # EUR_USD fixture bounds: min 0.00050 (5 pips), max 1.00000 (10000 pips)
    too_tight = OrderIntent(
        instrument="EUR_USD",
        direction="buy",
        order_type="market",
        trailing_stop={"distance_pips": "4.9"},
        size={"kind": "units", "units": "1000"},
    )
    with pytest.raises(SafetyError, match="below instrument minimum"):
        await broker.service.orders.prepare(too_tight)

    too_wide = OrderIntent(
        instrument="EUR_USD",
        direction="buy",
        order_type="market",
        trailing_stop={"distance_pips": "10001"},
        size={"kind": "units", "units": "1000"},
    )
    with pytest.raises(SafetyError, match="exceeds instrument maximum"):
        await broker.service.orders.prepare(too_wide)

    # Exact boundaries succeed.
    at_min = OrderIntent(
        instrument="EUR_USD",
        direction="buy",
        order_type="market",
        trailing_stop={"distance_pips": "5"},
        size={"kind": "units", "units": "1000"},
    )
    prepared = await broker.service.orders.prepare(at_min)
    assert prepared["preview"]["trailing_stop_distance"] == Decimal("0.00050")


async def test_trailing_stop_fails_closed_when_instrument_bounds_missing(broker):
    broker.instruments = [
        spec(
            "EUR_USD",
            minimumTrailingStopDistance=None,
            maximumTrailingStopDistance=None,
        )
    ]
    # Remove keys completely to mimic broker omitting bounds.
    broker.instruments[0].pop("minimumTrailingStopDistance", None)
    broker.instruments[0].pop("maximumTrailingStopDistance", None)
    intent = OrderIntent(
        instrument="EUR_USD",
        direction="buy",
        order_type="market",
        trailing_stop={"distance_pips": "10"},
        size={"kind": "units", "units": "1000"},
    )
    with pytest.raises(SafetyError, match="trailing stop distance bounds unavailable"):
        await broker.service.orders.prepare(intent)


async def test_trailing_stop_pending_limit_order_and_risk_sizing(broker):
    intent = OrderIntent(
        instrument="EUR_USD",
        direction="buy",
        order_type="limit",
        entry={"kind": "absolute", "price": "1.08000"},
        trailing_stop={"distance_pips": "20"},
        size={"kind": "risk", "risk_amount": "50", "currency": "USD"},
    )
    prepared = await broker.service.orders.prepare(intent)
    # 20 pips = 0.00200 per unit -> $50 / 0.00200 = 25000 units.
    assert prepared["preview"]["quantity"] == Decimal("25000")
    assert prepared["preview"]["trailing_stop_trigger"] == Decimal("1.07800")
    assert prepared["order_request"]["order"]["trailingStopLossOnFill"] == {
        "distance": "0.00200",
        "timeInForce": "GTC",
    }
    execution = await broker.service.orders.place(prepared["confirmation_token"])
    assert execution["status"] == "pending"


async def test_get_instruments_exposes_trailing_stop_bounds(broker):
    result = await broker.service.get_instruments("EUR_USD")
    item = result["instruments"][0]
    assert item["minimum_trailing_stop_distance"] == "0.00050"
    assert item["maximum_trailing_stop_distance"] == "1.00000"


# ------------------------------------------------------------------ modify_position trailing stops


def _mock_open_trade(trade: dict):
    side = "long" if Decimal(trade["currentUnits"]) > 0 else "short"
    pos = {"long": {"units": "0", "tradeIDs": []}, "short": {"units": "0", "tradeIDs": []}}
    pos[side] = {"units": trade["currentUnits"], "tradeIDs": [trade["id"]]}
    respx.get(BASE + ACCOUNT + f"/positions/{trade['instrument']}").mock(
        side_effect=lambda _: httpx.Response(200, json={"position": pos})
    )
    respx.get(BASE + ACCOUNT + f"/trades/{trade['id']}").mock(
        side_effect=lambda _: httpx.Response(200, json={"trade": trade})
    )


async def test_modify_position_adds_and_adjusts_trailing_stop(broker):
    trade = {
        "id": "10",
        "state": "OPEN",
        "instrument": "EUR_USD",
        "currentUnits": "1000",
        "price": "1.09500",
        "stopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
    }
    _mock_open_trade(trade)
    route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
        200, json={"trailingStopLossOrderTransaction": {"id": "20"}}
    )
    result = await broker.service.modify_position("EUR_USD", trailing_stop_pips=Decimal("15"))
    assert result["updated_trades"][0]["exits"] == {"trailingStopLoss": "updated"}
    assert json.loads(route.calls[0].request.content) == {
        "trailingStopLoss": {"distance": "0.00150", "timeInForce": "GTC"}
    }

    # Adjust existing trailing stop preserves its timeInForce and clientExtensions.
    trade["trailingStopLossOrder"] = {
        "id": "20",
        "distance": "0.00150",
        "trailingStopValue": "1.09840",
        "timeInForce": "GFD",
        "clientExtensions": {"tag": "keep"},
    }
    result2 = await broker.service.modify_position("EUR_USD", trailing_stop_pips=Decimal("10"))
    assert result2["updated_trades"][0]["exits"] == {"trailingStopLoss": "updated"}
    assert json.loads(route.calls[1].request.content) == {
        "trailingStopLoss": {
            "distance": "0.00100",
            "timeInForce": "GFD",
            "clientExtensions": {"tag": "keep"},
        }
    }


async def test_modify_position_removes_trailing_stop_only_when_fixed_stop_remains(broker):
    # Trade with trailing stop ONLY: removing it MUST be refused.
    trade_trail_only = {
        "id": "10",
        "state": "OPEN",
        "instrument": "EUR_USD",
        "currentUnits": "1000",
        "price": "1.09500",
        "trailingStopLossOrder": {
            "id": "20",
            "distance": "0.00150",
            "trailingStopValue": "1.09840",
            "timeInForce": "GTC",
        },
    }
    _mock_open_trade(trade_trail_only)
    route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
        200, json={"trailingStopLossOrderCancelTransaction": {"id": "21"}}
    )
    with pytest.raises(SafetyError, match="fixed stop-loss remains"):
        await broker.service.modify_position("EUR_USD", remove_trailing_stop=True)
    assert route.call_count == 0

    # Removing trailing stop while simultaneously supplying a fixed stop_loss succeeds.
    route.respond(
        200,
        json={
            "stopLossOrderTransaction": {"id": "22"},
            "trailingStopLossOrderCancelTransaction": {"id": "23"},
        },
    )
    res_swap = await broker.service.modify_position(
        "EUR_USD", stop_loss=Decimal("1.09400"), remove_trailing_stop=True
    )
    assert res_swap["updated_trades"][0]["exits"] == {
        "stopLoss": "updated",
        "trailingStopLoss": "cancelled",
    }
    assert json.loads(route.calls[0].request.content) == {
        "stopLoss": {"price": "1.09400", "timeInForce": "GTC"},
        "trailingStopLoss": None,
    }

    # Trade with BOTH fixed stop and trailing stop: removing trailing stop succeeds.
    trade_both = {
        **trade_trail_only,
        "stopLossOrder": {"id": "11", "price": "1.09400", "timeInForce": "GTC"},
    }
    _mock_open_trade(trade_both)
    route.respond(200, json={"trailingStopLossOrderCancelTransaction": {"id": "24"}})
    res_remove = await broker.service.modify_position("EUR_USD", remove_trailing_stop=True)
    assert res_remove["updated_trades"][0]["exits"] == {"trailingStopLoss": "cancelled"}
    assert json.loads(route.calls[1].request.content) == {"trailingStopLoss": None}


async def test_modify_position_amends_sl_or_tp_while_preserving_existing_trailing_stop(broker):
    # Trade with trailing stop ONLY: updating TP or adding fixed SL keeps trailing stop.
    trade = {
        "id": "10",
        "state": "OPEN",
        "instrument": "EUR_USD",
        "currentUnits": "1000",
        "price": "1.09500",
        "trailingStopLossOrder": {
            "id": "20",
            "distance": "0.00150",
            "trailingStopValue": "1.09840",
            "timeInForce": "GTC",
        },
    }
    _mock_open_trade(trade)
    route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
        200, json={"takeProfitOrderTransaction": {"id": "25"}}
    )
    res_tp = await broker.service.modify_position("EUR_USD", take_profit=Decimal("1.11500"))
    assert res_tp["updated_trades"][0]["exits"] == {"takeProfit": "updated"}
    # Payload omits trailingStopLoss so OANDA preserves it untouched.
    assert json.loads(route.calls[0].request.content) == {
        "takeProfit": {"price": "1.11500", "timeInForce": "GTC"}
    }

    route.respond(200, json={"stopLossOrderTransaction": {"id": "26"}})
    res_sl = await broker.service.modify_position("EUR_USD", stop_loss=Decimal("1.09600"))
    assert res_sl["updated_trades"][0]["exits"] == {"stopLoss": "updated"}
    assert json.loads(route.calls[1].request.content) == {
        "stopLoss": {"price": "1.09600", "timeInForce": "GTC"}
    }


async def test_modify_position_still_refuses_guaranteed_stop_replacement(broker):
    trade = {
        "id": "10",
        "state": "OPEN",
        "instrument": "EUR_USD",
        "currentUnits": "1000",
        "price": "1.09500",
        "guaranteedStopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
    }
    _mock_open_trade(trade)
    with pytest.raises(SafetyError, match="guaranteed stop"):
        await broker.service.modify_position("EUR_USD", stop_loss=Decimal("1.09200"))


async def test_modify_position_rejects_conflicting_or_out_of_bounds_trailing_args(broker):
    with pytest.raises(SafetyError, match="Specify"):
        await broker.service.modify_position("EUR_USD")
    with pytest.raises(SafetyError, match="both"):
        await broker.service.modify_position(
            "EUR_USD", trailing_stop_pips=Decimal("10"), remove_trailing_stop=True
        )
    trade = {
        "id": "10",
        "state": "OPEN",
        "instrument": "EUR_USD",
        "currentUnits": "1000",
        "price": "1.09500",
        "stopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
    }
    _mock_open_trade(trade)
    with pytest.raises(SafetyError, match="below instrument minimum"):
        await broker.service.modify_position("EUR_USD", trailing_stop_pips=Decimal("2"))
    with pytest.raises(SafetyError, match="no trailing stop"):
        await broker.service.modify_position("EUR_USD", remove_trailing_stop=True)


async def test_fastmcp_prepare_and_modify_position_with_trailing_stop(broker):
    trade = {
        "id": "10",
        "state": "OPEN",
        "instrument": "EUR_USD",
        "currentUnits": "1000",
        "price": "1.09500",
        "stopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
    }
    _mock_open_trade(trade)
    respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
        200, json={"trailingStopLossOrderTransaction": {"id": "20"}}
    )
    app = create_server(broker.service.client.settings)
    try:
        prepared_raw = await app.call_tool(
            "prepare_order",
            {
                "intent": {
                    "instrument": "EUR_USD",
                    "direction": "buy",
                    "order_type": "market",
                    "trailing_stop": {"distance_pips": "12"},
                    "size": {"kind": "units", "units": "1000"},
                }
            },
        )
        prepared = json.loads(prepared_raw[0].text)
        assert prepared["preview"]["trailing_stop_pips"] == "12"
        assert prepared["preview"]["trailing_stop_distance"] == "0.00120"

        mod_raw = await app.call_tool(
            "modify_position",
            {"instrument": "EUR_USD", "trailing_stop_pips": "15"},
        )
        mod = json.loads(mod_raw[0].text)
        assert mod["updated_trades"][0]["exits"] == {"trailingStopLoss": "updated"}
    finally:
        async with app.settings.lifespan(app):
            pass


@pytest.mark.parametrize(
    ("bad_min", "bad_max"),
    [
        ("0", "1.00000"),
        ("", "1.00000"),
        ("-0.00050", "1.00000"),
        ("not-a-number", "1.00000"),
        ("NaN", "1.00000"),
        ("0.00050", "0"),
        ("2.00000", "0.50000"),  # inverted min > max
    ],
)
async def test_catalog_normalizes_invalid_trailing_bounds_without_crashing(
    broker, bad_min, bad_max
):
    """P2-2: Missing/zero/negative/unparseable/inverted trailing bounds on one exotic
    instrument must not break Instruments.all() globally, while trailing stops on that
    instrument still fail closed."""
    broker.instruments = [
        spec("EUR_USD"),
        spec(
            "USB10Y_USD",
            minimumTrailingStopDistance=bad_min,
            maximumTrailingStopDistance=bad_max,
        ),
    ]
    catalog = await broker.service.get_instruments()
    names = [item["name"] for item in catalog["instruments"]]
    assert names == ["EUR_USD", "USB10Y_USD"]

    # Normal trailing stop on EUR_USD still works cleanly.
    ok = await broker.service.orders.prepare(
        OrderIntent(
            instrument="EUR_USD",
            direction="buy",
            order_type="market",
            trailing_stop={"distance_pips": "10"},
            size={"kind": "units", "units": "1000"},
        )
    )
    assert ok["preview"]["trailing_stop_distance"] == Decimal("0.00100")

    # Trailing stop on exotic instrument with bad/inverted bounds still fails closed!
    with pytest.raises(SafetyError, match="trailing stop distance bounds unavailable or invalid"):
        await broker.service.orders.prepare(
            OrderIntent(
                instrument="USB10Y_USD",
                direction="buy",
                order_type="market",
                trailing_stop={"distance_pips": "10"},
                size={"kind": "units", "units": "1000"},
            )
        )
