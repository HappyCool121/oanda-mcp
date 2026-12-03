"""Offline tests for one-tap Orca approvals: expires_in_seconds, canonical_intent,
approval_context, reference_price drift check, approval_item_id dedup, and instructions."""

import asyncio
import json
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
from pydantic import ValidationError

from oanda_mcp.client import BrokerError, UnknownMutation
from oanda_mcp.models import OrderIntent
from oanda_mcp.safety import SafetyError
from oanda_mcp.server import create_server


def test_expires_in_seconds_validation(broker, intent_data):
    # Market orders cannot use expires_in_seconds.
    with pytest.raises(ValidationError, match="pending"):
        OrderIntent(**{**intent_data, "expires_in_seconds": 600})

    # Mutually exclusive with expires_at.
    pending = {
        **intent_data,
        "order_type": "limit",
        "entry": {"kind": "absolute", "price": "1.08000"},
    }
    with pytest.raises(ValidationError, match="not both"):
        OrderIntent(
            **{
                **pending,
                "expires_at": broker.now + timedelta(seconds=600),
                "expires_in_seconds": 600,
            }
        )

    # Non-positive duration rejected.
    for bad in (0, -10):
        with pytest.raises(ValidationError):
            OrderIntent(**{**pending, "expires_in_seconds": bad})

    # Valid on limit and stop.
    valid = OrderIntent(**{**pending, "expires_in_seconds": 900})
    assert valid.expires_in_seconds == 900


async def test_expires_in_seconds_resolves_fresh_gtd_on_reprepare(broker, intent_data):
    pending = {
        **intent_data,
        "order_type": "limit",
        "entry": {"kind": "absolute", "price": "1.08000"},
        "expires_in_seconds": 900,
    }
    first = await broker.service.orders.prepare(OrderIntent(**pending))
    assert first["order_request"]["order"]["timeInForce"] == "GTD"
    assert first["order_request"]["order"]["gtdTime"] == (
        broker.now + timedelta(seconds=900)
    ).isoformat()
    assert first["canonical_intent"]["expires_in_seconds"] == 900
    assert "expires_at" not in first["canonical_intent"]

    # Advance clock 5 minutes (simulating delayed Approve tap) -> fresh GTD expiry!
    later = broker.now + timedelta(minutes=5)
    broker.timestamp = later.isoformat()
    broker.service.orders.clock = lambda: later
    second = await broker.service.orders.prepare(
        OrderIntent(**first["canonical_intent"]),
        reference_price=first["approval_context"]["reference_price"],
    )
    assert second["order_request"]["order"]["gtdTime"] == (
        later + timedelta(seconds=900)
    ).isoformat()


async def test_canonical_intent_and_approval_context_modes(broker, intent_data):
    # Alias canonicalized, relative exits and risk sizing preserved.
    intent_data.update(
        instrument="EU",
        size={"kind": "risk", "risk_amount": "50", "currency": "USD"},
    )
    res_rel = await broker.service.orders.prepare(OrderIntent(**intent_data))
    canonical = res_rel["canonical_intent"]
    assert canonical["instrument"] == "EUR_USD"
    assert canonical["stop_loss"] == {"kind": "distance", "value": "0.001"}
    assert canonical["take_profit"] == {"kind": "risk_reward", "ratio": "3"}
    assert canonical["size"] == {"kind": "risk", "risk_amount": "50", "currency": "USD"}
    # Round-trips cleanly through OrderIntent validation.
    assert OrderIntent(**canonical).instrument == "EUR_USD"

    ctx = res_rel["approval_context"]
    assert ctx["prepared_at"] == broker.now.isoformat()
    assert ctx["reference_price"] == "1.10000"
    assert ctx["default_max_drift_mode"] == "pct"
    assert ctx["default_max_drift_pct"] == "0.30"
    assert ctx["default_max_drift_pips"] == "33"
    assert ctx["default_max_drift_price"] == "0.0033"
    assert ctx["spot_drift_enforced_on_place"] is True
    assert ctx["confirmation_ttl_seconds"] == 300
    assert ctx["repricing_mode"] == "relative_exits"

    # Fixed exits mode.
    fixed_intent = {
        **intent_data,
        "instrument": None,  # default instrument also gets canonicalized!
        "stop_loss": {"kind": "absolute", "price": "1.09500"},
        "take_profit": {"kind": "absolute", "price": "1.11000"},
    }
    res_fixed = await broker.service.orders.prepare(OrderIntent(**fixed_intent))
    assert res_fixed["canonical_intent"]["instrument"] == "EUR_USD"
    assert res_fixed["approval_context"]["repricing_mode"] == "fixed_exits"

    # Mixed exits mode (absolute SL + risk_reward TP).
    mixed_intent = {
        **intent_data,
        "stop_loss": {"kind": "absolute", "price": "1.09500"},
        "take_profit": {"kind": "risk_reward", "ratio": "2"},
    }
    res_mixed = await broker.service.orders.prepare(OrderIntent(**mixed_intent))
    assert res_mixed["approval_context"]["repricing_mode"] == "mixed"


async def test_reprepare_drift_check_within_and_exceeding_limits(broker, intent_data):
    orders = broker.service.orders
    first = await orders.prepare(OrderIntent(**intent_data))
    ref = first["approval_context"]["reference_price"]
    assert ref == "1.10000"

    # Price moves +10 pips (within default 25 pips) -> succeeds and reprices relative exits!
    broker.bid = "1.10090"
    broker.ask = "1.10100"
    second = await orders.prepare(
        OrderIntent(**first["canonical_intent"]),
        reference_price=ref,
    )
    assert second["preview"]["entry"] == Decimal("1.10100")
    assert second["preview"]["stop_loss"] == Decimal("1.10000")
    assert second["preview"]["take_profit"] == Decimal("1.10400")

    # Tighten max_drift_pips override to 5 -> 10 pips move fails closed and issues NO token!
    tokens_before = len(orders.tokens)
    with pytest.raises(SafetyError, match=r"drifted 10.*1\.10000.*1\.10100.*limit 5"):
        await orders.prepare(
            OrderIntent(**first["canonical_intent"]),
            reference_price=ref,
            max_drift_pips=Decimal("5"),
        )
    assert len(orders.tokens) == tokens_before

    # Price moves +34 pips (0.309%, exceeds default 0.30% = 33 pips) -> fails closed, no token.
    broker.bid = "1.10330"
    broker.ask = "1.10340"
    with pytest.raises(SafetyError, match=r"drifted 34.*1\.10000.*1\.10340.*limit 0\.30%"):
        await orders.prepare(
            OrderIntent(**first["canonical_intent"]),
            reference_price=ref,
        )
    assert len(orders.tokens) == tokens_before

    # Works with pip_location=0 (SPX500_USD: 0.30% of 5975.0 = 17.925 pts; 30 pts move rejected).
    spx_intent = {
        "instrument": "SPX",
        "direction": "buy",
        "order_type": "market",
        "stop_loss": {"kind": "distance", "value": "5"},
        "size": {"kind": "units", "units": "1"},
    }
    with pytest.raises(SafetyError, match=r"drifted 30.*5975.*6005"):
        await orders.prepare(OrderIntent(**spx_intent), reference_price="5975.0")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"reference_price": "0"},
        {"reference_price": "-1.1"},
        {"reference_price": "NaN"},
        {"max_drift_pips": "-1"},
        {"max_drift_pips": "NaN"},
        {"max_drift_pips": "5"},  # requires reference_price
        {"approval_item_id": ""},
        {"approval_item_id": "   "},
        {"approval_item_id": "bad\nitem"},
    ],
)
async def test_prepare_rejects_malformed_approval_arguments(broker, intent_data, kwargs):
    tokens_before = len(broker.service.orders.tokens)
    with pytest.raises(SafetyError):
        await broker.service.orders.prepare(OrderIntent(**intent_data), **kwargs)
    assert len(broker.service.orders.tokens) == tokens_before


async def test_max_drift_pips_without_reference_price_rejected(broker, intent_data):
    with pytest.raises(SafetyError, match="max_drift_pips requires reference_price"):
        await broker.service.orders.prepare(
            OrderIntent(**intent_data), max_drift_pips=Decimal("5")
        )
    assert not broker.service.orders.tokens


async def test_approval_item_id_blocks_duplicate_and_concurrent_execution(broker, intent_data):
    orders = broker.service.orders
    first = await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-42")
    second = await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-42")

    # Concurrent double-tap Approve with two tokens for the same approval_item_id:
    results = await asyncio.gather(
        orders.place(first["confirmation_token"]),
        orders.place(second["confirmation_token"]),
        return_exceptions=True,
    )
    assert sum(isinstance(r, SafetyError) for r in results) == 1
    assert any(isinstance(r, SafetyError) and "orca-item-42" in str(r) for r in results)
    assert len(broker.posted) == 1

    # Re-preparing the same approval_item_id later is also blocked (even past duplicate window).
    later = broker.now + timedelta(seconds=orders.settings.duplicate_window_seconds + 10)
    broker.timestamp = later.isoformat()
    orders.clock = lambda: later
    with pytest.raises(SafetyError, match="orca-item-42"):
        await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-42")


async def test_approval_item_id_still_recorded_on_ambiguous_timeout(broker, intent_data):
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-99")
    broker.post_route.mock(side_effect=httpx.ReadTimeout("timeout"))
    with pytest.raises(UnknownMutation):
        await orders.place(prepared["confirmation_token"])
    assert "orca-item-99" in orders.placed_approval_ids
    with pytest.raises(SafetyError, match="orca-item-99"):
        await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-99")


async def test_approval_item_id_still_recorded_on_cancelled_post(broker, intent_data):
    orders = broker.service.orders
    prepared = await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-100")

    async def cancel_post(*args, **kwargs):
        raise asyncio.CancelledError

    broker.post_route.mock(side_effect=cancel_post)
    with pytest.raises(asyncio.CancelledError):
        await orders.place(prepared["confirmation_token"])
    assert "orca-item-100" in orders.placed_approval_ids
    assert orders.recent
    with pytest.raises(SafetyError, match="orca-item-100"):
        await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-100")


async def test_approval_item_id_not_burned_on_safety_error_or_definite_4xx(
    broker, intent_data, monkeypatch
):
    orders = broker.service.orders

    # (a) Pre-POST SafetyError (kill switch engaged mid-preflight) does NOT burn approval_item_id.
    prep_kill = await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-55")
    orig_duplicate = orders.duplicate

    async def flip_kill_switch(*args, **kwargs):
        res = await orig_duplicate(*args, **kwargs)
        monkeypatch.setenv("OANDA_TRADING_DISABLED", "1")
        return res

    orders.duplicate = flip_kill_switch
    try:
        with pytest.raises(SafetyError, match="disabled"):
            await orders.place(prep_kill["confirmation_token"])
    finally:
        orders.duplicate = orig_duplicate
        monkeypatch.delenv("OANDA_TRADING_DISABLED", raising=False)
    assert "orca-item-55" not in orders.placed_approval_ids
    assert not broker.posted

    # (b) Definite non-ambiguous 4xx BrokerError (HTTP 403) does NOT burn approval_item_id.
    prep_4xx = await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-55")
    orig_side_effect = broker.post_route.side_effect
    broker.post_route.mock(return_value=httpx.Response(403, json={"errorMessage": "forbidden"}))
    with pytest.raises(BrokerError, match="403"):
        await orders.place(prep_4xx["confirmation_token"])
    assert "orca-item-55" not in orders.placed_approval_ids
    assert not orders.recent

    # Retry with the same approval_item_id now succeeds!
    broker.post_route.mock(side_effect=orig_side_effect)
    prep_ok = await orders.prepare(OrderIntent(**intent_data), approval_item_id="orca-item-55")
    placed = await orders.place(prep_ok["confirmation_token"])
    assert placed["status"] == "filled"
    assert "orca-item-55" in orders.placed_approval_ids


async def test_mcp_one_tap_approval_end_to_end_and_instructions(broker, intent_data):
    app = create_server(broker.service.client.settings)
    for phrase in (
        "canonical_intent",
        "reference_price",
        "default_max_drift_pips",
        "max_drift_pips=default_max_drift_pips",
        "needs-you",
        "approval_item_id",
        "place_order",
    ):
        assert phrase in app.instructions

    try:
        # 1. Initial prepare_order (propose trade on Orca Item).
        intent_data["instrument"] = "EU"
        first_raw = await app.call_tool("prepare_order", {"intent": intent_data})
        first = json.loads(first_raw[0].text)
        assert first["canonical_intent"]["instrument"] == "EUR_USD"
        assert first["approval_context"]["reference_price"] == "1.10000"
        assert "orca-item-" in first["confirmation_required"]
        assert "needs-you" in first["confirmation_required"]
        assert "max_drift_pips=default_max_drift_pips" in first["confirmation_required"]
        assert not broker.posted

        # 2. Simulate Approve tap with minor +3 pip move: re-prepare + immediate place_order.
        broker.bid = "1.10020"
        broker.ask = "1.10030"
        reprep_raw = await app.call_tool(
            "prepare_order",
            {
                "intent": first["canonical_intent"],
                "reference_price": first["approval_context"]["reference_price"],
                "max_drift_pips": first["approval_context"]["default_max_drift_pips"],
                "approval_item_id": "orca-item-7",
            },
        )
        reprep = json.loads(reprep_raw[0].text)
        assert reprep["preview"]["entry"] == "1.10030"

        placed_raw = await app.call_tool(
            "place_order", {"confirmation_token": reprep["confirmation_token"]}
        )
        placed = json.loads(placed_raw[0].text)
        assert placed["status"] == "filled"
        assert len(broker.posted) == 1

        # 3. Duplicate Approve tap for same approval_item_id is rejected.
        with pytest.raises(Exception, match="orca-item-7"):
            await app.call_tool(
                "prepare_order",
                {
                    "intent": first["canonical_intent"],
                    "reference_price": first["approval_context"]["reference_price"],
                    "approval_item_id": "orca-item-7",
                },
            )
    finally:
        async with app.settings.lifespan(app):
            pass
