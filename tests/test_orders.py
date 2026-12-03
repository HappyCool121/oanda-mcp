import copy
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
from pydantic import ValidationError

from oanda_mcp.client import BrokerError
from oanda_mcp.models import OrderIntent
from oanda_mcp.safety import SafetyError


@pytest.mark.parametrize(
    ("kind", "entry", "expected_entry", "stop", "take", "bound"),
    [
        ("market", None, None, "1.09900", "1.10300", "1.10110"),
        ("limit", "1.08000", "1.08000", "1.07900", "1.08300", None),
        ("stop", "1.10100", "1.10100", "1.10000", "1.10400", None),
    ],
)
async def test_exact_prepare_confirm_payload(
    broker, intent_data, kind, entry, expected_entry, stop, take, bound
):
    intent_data["order_type"] = kind
    if entry:
        intent_data["entry"] = {"kind": "absolute", "price": entry}
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["status"] == "awaiting confirmation"
    assert not broker.posted
    expected = {
        "order": {
            "type": kind.upper(),
            "instrument": "EUR_USD",
            "units": "1000",
            "positionFill": "DEFAULT",
            "timeInForce": "FOK" if kind == "market" else "GTD",
            "stopLossOnFill": {"price": stop, "timeInForce": "GTC"},
            "takeProfitOnFill": {"price": take, "timeInForce": "GTC"},
            "clientExtensions": {"tag": "bot:unknown"},
            "tradeClientExtensions": {"tag": "bot:unknown"},
        }
    }
    if kind == "market":
        expected["order"]["priceBound"] = bound
    else:
        expected["order"].update(
            price=expected_entry, gtdTime=(broker.now + timedelta(seconds=3600)).isoformat()
        )
    assert result["order_request"] == expected
    execution = await broker.service.orders.place(result["confirmation_token"])
    assert broker.posted == [expected]
    assert execution["order_id"] == "101"
    assert execution["status"] == ("filled" if kind == "market" else "pending")
    assert execution["trade_ids"] == (["102"] if kind == "market" else [])


async def test_returned_payload_is_not_mutable_internal_state(broker, intent_data):
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    original = copy.deepcopy(result["order_request"])
    result["order_request"]["order"]["units"] = "99999999"
    result["preview"]["entry"] = Decimal("999")
    await broker.service.orders.place(result["confirmation_token"])
    assert broker.posted == [original]


async def test_unknown_missing_expired_and_used_tokens(broker, intent_data):
    with pytest.raises(TypeError):
        await broker.service.orders.place()
    with pytest.raises(SafetyError, match="Invalid"):
        await broker.service.orders.place("not-a-token")
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    broker.service.orders.clock = lambda: broker.now + timedelta(seconds=301)
    with pytest.raises(SafetyError, match="Expired"):
        await broker.service.orders.place(result["confirmation_token"])
    assert not broker.posted
    broker.service.orders.clock = lambda: broker.now
    second = await broker.service.orders.prepare(OrderIntent(**intent_data))
    await broker.service.orders.place(second["confirmation_token"])
    with pytest.raises(SafetyError, match="already used"):
        await broker.service.orders.place(second["confirmation_token"])
    assert len(broker.posted) == 1


async def test_duplicate_prepared_tokens_and_recent_guard(broker, intent_data):
    first = await broker.service.orders.prepare(OrderIntent(**intent_data))
    second = await broker.service.orders.prepare(OrderIntent(**intent_data))
    await broker.service.orders.place(first["confirmation_token"])
    with pytest.raises(SafetyError, match="Duplicate"):
        await broker.service.orders.place(second["confirmation_token"])
    with pytest.raises(SafetyError, match="Duplicate"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert len(broker.posted) == 1


async def test_existing_pending_duplicate(broker, intent_data):
    broker.pending = [{"id": "9", "instrument": "EUR_USD", "units": "1000", "price": "1.08000"}]
    intent_data.update(order_type="limit", entry={"kind": "absolute", "price": "1.08000"})
    with pytest.raises(SafetyError, match="Duplicate live"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


async def test_drift_refusal_consumes_token(broker, intent_data):
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    # Default PRICE_DRIFT_TOLERANCE_PCT=0.25% on 1.10000 is 0.00275 (27.5 pips).
    broker.ask = "1.10300"
    with pytest.raises(SafetyError, match="drift"):
        await broker.service.orders.place(result["confirmation_token"])
    with pytest.raises(SafetyError, match="already used"):
        await broker.service.orders.place(result["confirmation_token"])
    assert not broker.posted


async def test_placement_revalidates_staleness_and_margin(broker, intent_data):
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    broker.timestamp = (broker.now - timedelta(seconds=31)).isoformat()
    with pytest.raises(SafetyError, match="Stale"):
        await broker.service.orders.place(result["confirmation_token"])
    broker.timestamp = broker.now.isoformat()
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    broker.account["marginAvailable"] = "0"
    with pytest.raises(SafetyError, match="margin"):
        await broker.service.orders.place(result["confirmation_token"])


@pytest.mark.parametrize(
    ("direction", "stop", "take"),
    [
        ("buy", "1.10100", "1.10300"),
        ("buy", "1.09900", "1.09950"),
        ("sell", "1.09900", "1.09000"),
        ("sell", "1.10100", "1.10300"),
        ("buy", "1.10000", "1.10300"),
    ],
)
async def test_wrong_sides_refused(broker, intent_data, direction, stop, take):
    intent_data.update(
        direction=direction,
        stop_loss={"kind": "absolute", "price": stop},
        take_profit={"kind": "absolute", "price": take},
    )
    with pytest.raises(SafetyError, match="side"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert not broker.posted


@pytest.mark.parametrize(
    ("kind", "direction", "entry"),
    [
        ("limit", "buy", "1.10100"),
        ("limit", "sell", "1.09000"),
        ("stop", "buy", "1.09000"),
        ("stop", "sell", "1.10100"),
    ],
)
async def test_entry_side_refused(broker, intent_data, kind, direction, entry):
    intent_data.update(
        direction=direction, order_type=kind, entry={"kind": "absolute", "price": entry}
    )
    with pytest.raises(SafetyError, match="must be"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


async def test_risk_reward_stop_and_sell_units(broker, intent_data):
    intent_data.update(
        direction="sell",
        stop_loss={"kind": "risk_reward", "ratio": "3"},
        take_profit={"kind": "distance", "value": "0.003"},
    )
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["stop_loss"] == Decimal("1.10090")
    assert result["preview"]["take_profit"] == Decimal("1.09690")
    assert result["preview"]["risk_reward"] == 3
    assert result["order_request"]["order"]["units"] == "-1000"
    assert result["order_request"]["order"]["priceBound"] == "1.09881"


@pytest.mark.parametrize(
    "change",
    [
        {"stop_loss": None},
        {"stop_loss": {"kind": "risk_reward", "ratio": "3"}},
        {"size": {"kind": "units", "units": "NaN"}},
        {"entry": {"kind": "absolute", "price": "1.1"}},
        {"unknown": "ignored?"},
    ],
)
def test_intent_invalid_fields(intent_data, change):
    intent_data.update(change)
    with pytest.raises(ValidationError):
        OrderIntent(**intent_data)


async def test_pending_expiry_refused(broker, intent_data):
    intent_data.update(
        order_type="limit",
        entry={"kind": "absolute", "price": "1.08"},
        expires_at=broker.now - timedelta(seconds=1),
    )
    with pytest.raises(SafetyError, match="expiry"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


async def test_uncertain_submit_never_retried_or_reused(broker, intent_data):
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    broker.post_route.mock(side_effect=httpx.ReadTimeout("secret must not echo"))
    with pytest.raises(BrokerError, match="outcome unknown") as error:
        await broker.service.orders.place(result["confirmation_token"])
    assert "secret" not in str(error.value)
    assert broker.post_route.call_count == 1
    with pytest.raises(SafetyError, match="Duplicate"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))
