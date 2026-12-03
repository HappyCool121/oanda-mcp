"""Offline coverage for the eight independent review findings."""

import json
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
import respx

from oanda_mcp.client import BrokerError, UnknownMutation
from oanda_mcp.models import OrderIntent
from oanda_mcp.outcomes import close_result, execution_result
from oanda_mcp.safety import SafetyError

from .conftest import ACCOUNT, BASE


@pytest.mark.parametrize(
    ("override", "margin"),
    [(None, "22.022"), ("0.01", "22.022"), ("0.04", "44.044")],
)
async def test_optional_margin_override_preserves_instrument_floor(
    broker, intent_data, override, margin
):
    if override is not None:
        broker.account["marginRate"] = override
    broker.account["marginAvailable"] = margin
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    assert prepared["preview"]["modeled_margin"] == Decimal(margin)
    broker.account["marginAvailable"] = str(Decimal(margin) - Decimal("0.001"))
    with pytest.raises(SafetyError, match="margin"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


@pytest.mark.parametrize("rate", ["NaN", "garbage", "0", "-0.01", "1.01", None])
async def test_supplied_invalid_margin_override_fails_closed(broker, intent_data, rate):
    broker.account["marginRate"] = rate
    with pytest.raises(SafetyError, match="margin rate"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


@pytest.mark.parametrize(
    ("direction", "bound", "notional_price", "qty", "risk", "adverse_risk"),
    [
        ("buy", "1.10110", "1.10110", 47619, Decimal("47.619"), Decimal("99.9999")),
        ("sell", "1.09881", "1.09990", 47846, Decimal("47.846"), Decimal("99.99814")),
    ],
)
async def test_market_size_models_bound_risk_and_higher_notional(
    broker, intent_data, direction, bound, notional_price, qty, risk, adverse_risk
):
    intent_data.update(direction=direction, size={"kind": "risk", "risk_amount": "100"})
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    preview = prepared["preview"]
    assert prepared["order_request"]["order"]["priceBound"] == bound
    assert preview["quantity"] == qty
    assert preview["risk_amount"] == risk
    assert preview["modeled_stop_risk"] == adverse_risk
    assert preview["modeled_notional"] == Decimal(notional_price) * preview["quantity"]
    assert preview["modeled_margin"] == preview["modeled_notional"] * Decimal("0.02")
    await orders.place(prepared["confirmation_token"])
    assert broker.posted == [prepared["order_request"]]


@pytest.mark.parametrize("direction", ["buy", "sell"])
async def test_units_within_quote_risk_but_over_bound_cap_are_refused(
    broker, intent_data, direction
):
    intent_data.update(direction=direction, size={"kind": "units", "units": "80000"})
    with pytest.raises(SafetyError, match="MAX_RISK"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


async def test_confirm_uses_fresh_short_quote_for_notional_and_bound_for_risk(broker, intent_data):
    intent_data["direction"] = "sell"
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    broker.bid = broker.ask = "1.10010"
    broker.account["marginAvailable"] = "22.000"
    with pytest.raises(SafetyError, match="margin"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


async def test_confirm_rechecks_original_requested_budget_at_bound(broker, intent_data):
    broker.account["currency"] = "EUR"
    broker.conversions = [{"currency": "USD", "accountLoss": "1", "positionValue": "1"}]
    intent_data["size"] = {"kind": "risk", "risk_amount": "1"}
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    broker.conversions[0]["accountLoss"] = "1.1"
    with pytest.raises(SafetyError, match="confirmed risk budget"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


async def test_percent_nav_confirmation_keeps_original_intent_snapshot(broker, intent_data):
    intent_data["size"] = {"kind": "percent_nav", "percent": "0.5"}
    intent = OrderIntent(**intent_data)
    orders = broker.service.orders
    prepared = await orders.prepare(intent)
    intent.size.percent = Decimal("100")
    broker.account["NAV"] = "9000"
    with pytest.raises(SafetyError, match="confirmed risk budget"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


@pytest.fixture
def original_stop(broker):
    original = {
        "id": "42",
        "type": "STOP",
        "state": "PENDING",
        "instrument": "EUR_USD",
        "units": "1000",
        "price": "1.10100",
        "priceBound": "1.10150",
        "positionFill": "OPEN_ONLY",
        "triggerCondition": "DEFAULT",
        "timeInForce": "GFD",
        "clientExtensions": {"tag": "entry"},
        "tradeClientExtensions": {"tag": "trade"},
        "stopLossOnFill": {"price": "1.10000", "timeInForce": "GFD"},
    }
    broker.pending = [original]
    respx.get(BASE + ACCOUNT + "/orders/42").mock(
        side_effect=lambda _: httpx.Response(200, json={"order": original})
    )
    return original


@pytest.mark.parametrize("tif", ["GFD", "GTC", "GTD", None])
async def test_replace_retains_bound_tif_and_original_cancel_is_not_result(
    broker, original_stop, tif
):
    expiry = (broker.now + timedelta(hours=3)).isoformat().replace("+00:00", "Z")
    original_stop["timeInForce"] = tif
    if tif == "GTD":
        original_stop["gtdTime"] = expiry
    if tif is None:
        original_stop.pop("timeInForce")  # Legacy order uses broker default.
    route = respx.put(BASE + ACCOUNT + "/orders/42").respond(
        201,
        json={
            "orderCancelTransaction": {"id": "43", "orderID": "42"},
            "orderCreateTransaction": {"id": "44"},
            "orderFillTransaction": None,
        },
    )
    result = await broker.service.modify_order("42", stop_loss=Decimal("1.09900"))
    order = json.loads(route.calls[0].request.content)["order"]
    assert order["timeInForce"] == (tif or "GTC")
    assert order.get("gtdTime") == (expiry if tif == "GTD" else None)
    for key in (
        "priceBound",
        "positionFill",
        "triggerCondition",
        "clientExtensions",
        "tradeClientExtensions",
    ):
        assert order[key] == original_stop[key]
    assert order["stopLossOnFill"] == {"price": "1.09900", "timeInForce": "GFD"}
    assert result["validated_preview"]["modeled_stop_risk"] == Decimal("2.50")
    assert result["amended_order_id"] == "42"
    assert result["replacement_order_id"] == "44"
    assert result["status"] == "pending"


async def test_replace_rejects_entry_past_original_bound(broker, original_stop):
    with pytest.raises(SafetyError, match="price bound"):
        await broker.service.modify_order("42", entry_price=Decimal("1.10200"))
    assert all(call.request.method == "GET" for call in respx.calls)


async def test_replace_result_distinguishes_replacement_cancel(broker, original_stop):
    route = respx.put(BASE + ACCOUNT + "/orders/42").respond(
        201,
        json={
            "orderCancelTransaction": {"id": "43", "orderID": "42"},
            "orderCreateTransaction": {"id": "44"},
            "replacingOrderCancelTransaction": {"id": "45", "orderID": "44"},
        },
    )
    expiry = broker.now + timedelta(hours=1)
    result = await broker.service.modify_order("42", expires_at=expiry)
    order = json.loads(route.calls[0].request.content)["order"]
    assert order["timeInForce"] == "GTD" and order["gtdTime"] == expiry.isoformat()
    assert result["replacement_order_id"] == "44" and result["status"] == "cancelled"


async def test_replace_cancellation_rejection_is_definitive_and_keeps_entry_scope_usable(
    broker, original_stop, intent_data
):
    order_id = original_stop["id"]
    route = respx.put(BASE + ACCOUNT + f"/orders/{order_id}").respond(
        404,
        headers={"RequestID": "request-43"},
        json={
            "orderCancelRejectTransaction": {
                "id": "43",
                "type": "ORDER_CANCEL_REJECT",
                "rejectReason": "ORDER_DOESNT_EXIST",
            },
            "relatedTransactionIDs": ["43"],
            "errorMessage": "The order does not exist",
        },
    )
    rejected = await broker.service.modify_order(order_id, stop_loss="1.09900")
    assert rejected["status"] == "rejected" and rejected["transaction_id"] == "43"
    assert rejected["request_id"] == "request-43"
    assert rejected["amended_order_id"] == "42" and rejected["replacement_order_id"] is None
    assert not rejected["reconciliation_required"]
    assert "Inspect its current state" in rejected["guidance"]
    prepared = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert prepared["preview"]["instrument"] == original_stop["instrument"]
    assert route.call_count == 1


@pytest.mark.parametrize(("direction", "stop"), [("buy", "1.09995"), ("sell", "1.09995")])
async def test_crossed_stop_at_prepare_uses_exit_quote(broker, intent_data, direction, stop):
    intent_data.update(direction=direction, stop_loss={"kind": "absolute", "price": stop})
    with pytest.raises(SafetyError, match="exit-side"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert not broker.post_route.called


@pytest.mark.parametrize("direction", ["buy", "sell"])
async def test_crossed_stop_at_confirm_even_when_entry_quote_is_unchanged(
    broker, intent_data, direction
):
    intent_data.update(direction=direction)
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    stop = str(prepared["preview"]["stop_loss"])
    if direction == "buy":
        broker.bid = stop
    else:
        broker.ask = stop
    with pytest.raises(SafetyError, match="exit-side"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


@pytest.fixture
def existing_trade(broker):
    position = {"long": {"units": "1000", "tradeIDs": ["10"]}, "short": {"units": "0"}}
    trade = {
        "state": "OPEN",
        "instrument": "EUR_USD",
        "currentUnits": "1000",
        "price": "1.09000",
        "stopLossOrder": {"price": "1.08000"},
        "takeProfitOrder": {"price": "1.12000"},
    }
    respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(200, json={"position": position})
    respx.get(BASE + ACCOUNT + "/trades/10").mock(
        side_effect=lambda _: httpx.Response(200, json={"trade": trade})
    )
    return trade


async def test_replace_trade_exits_preserves_gtd_and_gfd(broker, existing_trade):
    gtd = (broker.now + timedelta(hours=1)).isoformat().replace("+00:00", "Z")
    existing_trade["stopLossOrder"].update(
        timeInForce="GTD", gtdTime=gtd, triggerCondition="DEFAULT", clientExtensions={"tag": "stop"}
    )
    existing_trade["takeProfitOrder"].update(timeInForce="GFD")
    route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
        200,
        json={"stopLossOrderTransaction": {"id": "11"}, "takeProfitOrderTransaction": {"id": "12"}},
    )
    result = await broker.service.modify_position("EU", stop_loss="1.09500", take_profit="1.12500")
    assert result["updated_trades"][0]["exits"] == {"stopLoss": "updated", "takeProfit": "updated"}
    assert json.loads(route.calls[0].request.content) == {
        "stopLoss": {
            "price": "1.09500",
            "timeInForce": "GTD",
            "gtdTime": gtd,
            "clientExtensions": {"tag": "stop"},
        },
        "takeProfit": {"price": "1.12500", "timeInForce": "GFD"},
    }


@pytest.mark.parametrize("exit_name", ["stopLossOrder", "takeProfitOrder"])
async def test_protective_custom_trigger_is_refused_before_any_write(
    broker, existing_trade, exit_name
):
    existing_trade[exit_name]["triggerCondition"] = "MID"
    with pytest.raises(SafetyError, match="non-default trigger"):
        await broker.service.modify_position("EU", stop_loss="1.09500", take_profit="1.12500")
    assert all(call.request.method == "GET" for call in respx.calls)


@pytest.mark.parametrize("response", ["503", "bad-json", "unknown-json"])
async def test_ambiguous_write_is_single_attempt_and_reserved_past_window(
    broker, intent_data, response
):
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    headers = {"RequestID": "broker-17"}
    if response == "unknown-json":
        broker.post_route.respond(
            201,
            json={
                "lastTransactionID": "19",
                "relatedTransactionIDs": ["18", "bad\nvalue"],
                "orderCreateTransaction": {"id": "18"},
            },
            headers=headers,
        )
        result = await orders.place(prepared["confirmation_token"])
        assert result["status"] == "unknown" and result["reconciliation_required"]
        assert result["request_id"] == "broker-17" and result["related_transaction_ids"] == ["18"]
    else:
        status = 503 if response == "503" else 201
        broker.post_route.respond(status, text="invalid fake-test-token", headers=headers)
        with pytest.raises(UnknownMutation, match="outcome unknown") as error:
            await orders.place(prepared["confirmation_token"])
        assert error.value.identifiers["request_id"] == "broker-17"
        assert "fake-test-token" not in str(error.value)
    later = broker.now + timedelta(seconds=orders.settings.duplicate_window_seconds + 1)
    broker.timestamp = later.isoformat()
    orders.clock = lambda: later
    intent_data["direction"] = "sell"
    with pytest.raises(SafetyError, match="unresolved"):
        await orders.prepare(OrderIntent(**intent_data))
    assert broker.post_route.call_count == 1


@pytest.mark.parametrize("reissued", [True, False, None])
async def test_partial_fill_classifies_pending_rejected_or_unknown_remainder(
    broker, intent_data, reissued
):
    intent_data.update(order_type="limit", entry={"kind": "absolute", "price": "1.08000"})
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    raw = {
        "orderCreateTransaction": {"id": "50"},
        "orderFillTransaction": {
            "id": "51",
            "orderID": "50",
            "units": "300",
            "tradeOpened": None,
            "tradesClosed": None,
        },
    }
    if reissued is True:
        raw["orderReissueTransaction"] = {"id": "52", "units": "700"}
    elif reissued is False:
        raw["orderReissueRejectTransaction"] = {"id": "52"}
    broker.post_route.respond(201, json=raw)
    result = await orders.place(prepared["confirmation_token"])
    assert result["status"] == "partially_filled" and result["reconciliation_required"]
    assert result["filled_units"] == 300 and result["transaction_id"] == "51"
    assert result["remainder"] == {
        "status": {True: "pending", False: "rejected", None: "unknown"}[reissued],
        "order_id": "52" if reissued else None,
        "units": 700,
    }
    assert broker.post_route.call_count == 1


async def test_documented_http_reject_transaction_is_sanitized(broker, intent_data):
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    broker.post_route.respond(
        400,
        headers={"RequestID": "fake-test-token"},
        json={
            "orderRejectTransaction": {"id": "52"},
            "errorMessage": "fake-test-token",
        },
    )
    result = await orders.place(prepared["confirmation_token"])
    assert result["status"] == "rejected" and result["transaction_id"] == "52"
    assert "fake-test-token" not in str(result)


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, "filled"),
        ({"id": None}, "unknown"),
        ({"orderID": "82"}, "unknown"),
        ({"orderID": None}, "unknown"),
        ({"units": None}, "unknown"),
        ({"units": "NaN"}, "unknown"),
        ({"units": "0"}, "unknown"),
        ({"units": "1000"}, "unknown"),
        ({"units": "-1100"}, "unknown"),
        ({"units": "-1000.00000000000000000000000001"}, "unknown"),
        ({"units": "-700"}, "partially_filled"),
    ],
)
def test_order_fill_requires_linked_transaction_and_signed_settled_amount(changes, expected):
    order = {"type": "LIMIT", "units": "-1000", "timeInForce": "GTC"}
    raw = {
        "orderCreateTransaction": {"id": "80"},
        "orderFillTransaction": {"id": "81", "orderID": "80", "units": "-1000", **changes},
    }
    result = execution_result(raw, order)
    assert result["status"] == expected
    assert result["reconciliation_required"] == (expected != "filled")
    if expected == "filled":
        assert result["transaction_id"] == "81" and result["filled_units"] == 1000
        assert result["fill_price"] is None  # Legacy aggregate price is optional.


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, "filled"),
        ({"id": None}, "unknown"),
        ({"orderID": None}, "unknown"),
        ({"units": None}, "unknown"),
        ({"units": "bogus"}, "unknown"),
        ({"units": "0"}, "unknown"),
        ({"units": "100"}, "unknown"),
        ({"units": "-110"}, "unknown"),
        ({"units": "-75"}, "partially_filled"),
    ],
)
def test_all_close_fill_requires_matching_preflight_size(changes, expected):
    raw = {
        "longOrderCreateTransaction": {"id": "29"},
        "longOrderFillTransaction": {"id": "30", "orderID": "29", "units": "-100", **changes},
    }
    result = close_result(raw, {"longUnits": "ALL"}, {"long": Decimal(100)})
    assert result["status"] == result["sides"]["long"]["status"] == expected
    assert result["reconciliation_required"] == (expected != "filled")


async def test_cancel_all_prechecks_existing_reservations_before_any_write(broker):
    broker.pending = [
        {"id": id_, "type": "LIMIT", "instrument": "EUR_USD"} for id_ in ("10", "11", "12")
    ]
    first = respx.put(BASE + ACCOUNT + "/orders/10/cancel").respond(
        200, json={"orderCancelTransaction": {"id": "20"}}
    )
    reserved = respx.put(BASE + ACCOUNT + "/orders/11/cancel").respond(200, json={})
    original = await broker.service.cancel_order("11")
    assert original["results"][0]["status"] == "unknown"

    with pytest.raises(SafetyError, match="Cancellation blocked for order 11"):
        await broker.service.cancel_order(all_orders=True)
    assert not first.called and reserved.call_count == 1


@pytest.mark.parametrize("http_status", [200, 503])
async def test_cancel_all_preserves_progress_on_new_unsettled_result(broker, http_status):
    broker.pending = [
        {"id": id_, "type": "LIMIT", "instrument": "EUR_USD"} for id_ in ("10", "11", "12")
    ]
    respx.put(BASE + ACCOUNT + "/orders/10/cancel").respond(
        200, json={"orderCancelTransaction": {"id": "20"}}
    )
    respx.put(BASE + ACCOUNT + "/orders/11/cancel").respond(http_status, json={})
    last = respx.put(BASE + ACCOUNT + "/orders/12/cancel").respond(200, json={})
    if http_status == 503:
        with pytest.raises(BrokerError, match=r"previously processed IDs: \['10'\]"):
            await broker.service.cancel_order(all_orders=True)
    else:
        batch = await broker.service.cancel_order(all_orders=True)
        assert [result["order_id"] for result in batch["cancelled"]] == ["10"]
        assert [result["status"] for result in batch["results"]] == ["cancelled", "unknown"]
        assert batch["unattempted_order_ids"] == ["12"]
    assert not last.called


@pytest.mark.parametrize("short_outcome", ["cancelled", "unknown"])
async def test_mixed_closeout_reports_each_side_and_blocks_repeat(broker, short_outcome):
    respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(
        200, json={"position": {"long": {"units": "100"}, "short": {"units": "-50"}}}
    )
    raw = {"longOrderFillTransaction": {"id": "30", "orderID": "29", "units": "-100"}}
    if short_outcome == "cancelled":
        raw["shortOrderCancelTransaction"] = {"id": "31"}
    route = respx.put(BASE + ACCOUNT + "/positions/EUR_USD/close").respond(200, json=raw)
    result = await broker.service.close_position("EU", "both")
    assert result["status"] == "mixed" and result["reconciliation_required"]
    assert result["sides"]["long"] == {
        "status": "filled",
        "filled_units": 100,
        "transaction_id": "30",
    }
    assert result["sides"]["short"]["status"] == short_outcome
    with pytest.raises(SafetyError, match="unresolved"):
        await broker.service.close_position("EU", "short")
    assert route.call_count == 1


@pytest.mark.parametrize("mode", [True, False])
@pytest.mark.parametrize("direction", ["buy", "sell"])
async def test_default_position_effect_reflects_mode_and_opposite_exposure(
    broker, intent_data, mode, direction
):
    intent_data.update(direction=direction)
    broker.account["hedgingEnabled"] = mode
    broker.positions = [
        {
            "instrument": "EUR_USD",
            "long": {"units": "600", "tradeIDs": ["21"]},
            "short": {"units": "-400", "tradeIDs": ["22"]},
        }
    ]
    prepared = await broker.service.orders.prepare(OrderIntent(**intent_data))
    effect = prepared["preview"]["position_effect"]
    reduced = 0 if mode else (400 if direction == "buy" else 600)
    assert effect["hedging_enabled"] == mode
    assert effect["estimated_units_reduced"] == reduced
    assert effect["estimated_units_opened"] == 1000 - reduced
    assert "newly opened trades only" in prepared["preview_table"]
    await broker.service.orders.place(prepared["confirmation_token"])
    assert broker.posted == [prepared["order_request"]]


@pytest.mark.parametrize("change", ["mode", "units", "trades"])
async def test_confirm_refuses_changed_exposure_assumptions(broker, intent_data, change):
    broker.positions = [
        {
            "instrument": "EUR_USD",
            "long": {"units": "0"},
            "short": {"units": "-900", "tradeIDs": ["21"]},
        }
    ]
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    if change == "mode":
        broker.account["hedgingEnabled"] = True
    elif change == "units":
        broker.positions[0]["short"]["units"] = "-200"
    else:
        broker.positions[0]["short"]["tradeIDs"] = ["22"]
    with pytest.raises(SafetyError, match="exposure or hedging mode changed"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


async def test_confirm_refuses_transaction_mismatch_during_position_preflight(broker, intent_data):
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    respx.get(BASE + ACCOUNT + "/summary").respond(
        200, json={"account": broker.account, "lastTransactionID": "19"}
    )
    respx.get(BASE + ACCOUNT + "/openPositions").respond(
        200, json={"positions": [], "lastTransactionID": "20"}
    )
    with pytest.raises(SafetyError, match="Account changed during preflight"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


async def test_legacy_missing_mode_is_safe_until_opposite_exposure_exists(broker, intent_data):
    broker.account.pop("hedgingEnabled")
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))
    assert prepared["preview"]["position_effect"]["effective_position_fill"] is None
    broker.positions = [
        {
            "instrument": "EUR_USD",
            "long": {"units": "0"},
            "short": {"units": "-250"},
        }
    ]
    with pytest.raises(SafetyError, match="mode unavailable"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


async def test_expiry_is_checked_after_last_confirmation_read(broker, intent_data):
    intent_data.update(
        order_type="limit",
        entry={"kind": "absolute", "price": "1.08"},
        expires_at=broker.now + timedelta(seconds=2),
    )
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data))

    def delayed_positions(_):
        orders.clock = lambda: broker.now + timedelta(seconds=2)
        return httpx.Response(200, json={"positions": []})

    respx.get(BASE + ACCOUNT + "/openPositions").mock(side_effect=delayed_positions)
    with pytest.raises(SafetyError, match="Pending order expiry"):
        await orders.place(prepared["confirmation_token"])
    assert not broker.post_route.called


async def test_replacement_refuses_original_expiry_during_final_read(broker, original_stop):
    original_stop.update(timeInForce="GTD", gtdTime=(broker.now + timedelta(seconds=2)).isoformat())

    def delayed_positions(_):
        broker.service.orders.clock = lambda: broker.now + timedelta(seconds=2)
        return httpx.Response(200, json={"positions": []})

    respx.get(BASE + ACCOUNT + "/openPositions").mock(side_effect=delayed_positions)
    with pytest.raises(SafetyError, match="Pending order expiry"):
        await broker.service.modify_order("42", expires_at=broker.now + timedelta(hours=1))
    assert all(call.request.method == "GET" for call in respx.calls)
