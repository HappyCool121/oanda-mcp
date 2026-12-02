import json
from decimal import Decimal

import pytest
import respx

from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.models import OrderIntent
from oanda_mcp.safety import SafetyError
from oanda_mcp.service import TradingService

from .conftest import ACCOUNT, BASE


@pytest.mark.parametrize(
    "method", ["place", "modify_order", "cancel_order", "modify_position", "close_position"]
)
@pytest.mark.parametrize("gate", ["kill", "live"])
async def test_all_mutations_gated(method, gate, monkeypatch):
    if gate == "kill":
        monkeypatch.setenv("OANDA_TRADING_DISABLED", "1")
        settings = Settings()
        message = "disabled"
    else:
        settings = Settings(environment="live")
        message = "OANDA_ALLOW_LIVE"
    service = TradingService(OANDAClient(settings))
    calls = {
        "place": lambda: service.orders.place("no-token"),
        "modify_order": lambda: service.modify_order("1", entry_price=Decimal("1.1")),
        "cancel_order": lambda: service.cancel_order("1"),
        "modify_position": lambda: service.modify_position("EU", stop_loss=Decimal("1.0")),
        "close_position": lambda: service.close_position("EU", "long", "50%"),
    }
    try:
        with pytest.raises(SafetyError, match=message):
            await calls[method]()
        assert not respx.calls
    finally:
        await service.client.close()


async def test_prepare_still_read_only_with_kill_switch(broker, intent_data, monkeypatch):
    monkeypatch.setenv("OANDA_TRADING_DISABLED", "1")
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["confirmation_token"]
    assert not broker.posted


@pytest.mark.parametrize(
    ("side", "available", "percent", "expected"),
    [
        ("long", "101", "50%", "50"),
        ("short", "-101", "50%", "50"),
        ("long", "100", "ALL", "ALL"),
        ("long", "100", "25", "25"),
    ],
)
async def test_close_position_partial_and_all(broker, side, available, percent, expected):
    position = {"long": {"units": "0"}, "short": {"units": "0"}}
    position[side] = {"units": available}
    respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(200, json={"position": position})
    expected_units = abs(Decimal(available)) if expected == "ALL" else Decimal(expected)
    signed_fill = -expected_units if side == "long" else expected_units
    route = respx.put(BASE + ACCOUNT + "/positions/EUR_USD/close").respond(
        200,
        json={
            f"{side}OrderCreateTransaction": {"id": "9"},
            f"{side}OrderFillTransaction": {
                "id": "10",
                "orderID": "9",
                "units": str(signed_fill),
                "type": "ORDER_FILL",
            },
        },
    )
    result = await broker.service.close_position("EU", side, percent)
    assert result["resolved_close"] == {f"{side}Units": expected}
    assert result["status"] == "filled"
    assert json.loads(route.calls[0].request.content) == {f"{side}Units": expected}


@pytest.mark.parametrize("units", ["0%", "101%", "0.1%", "-1", "1000", "NaN", "garbage"])
async def test_close_invalid_quantity(broker, units):
    respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(
        200, json={"position": {"long": {"units": "10"}, "short": {"units": "0"}}}
    )
    with pytest.raises(SafetyError):
        await broker.service.close_position("EU", "long", units)


async def test_cancel_requires_explicit_all(broker):
    with pytest.raises(SafetyError, match="exactly one"):
        await broker.service.cancel_order()
    with pytest.raises(SafetyError, match="exactly one"):
        await broker.service.cancel_order("1", True)
    with pytest.raises(SafetyError, match="digits"):
        await broker.service.cancel_order("../all")
    broker.pending = [
        {"id": "1", "instrument": "EUR_USD", "type": "LIMIT", "units": "1"},
        {"id": "2", "instrument": "GBP_USD", "type": "LIMIT", "units": "1"},
    ]
    route = respx.put(BASE + ACCOUNT + "/orders/1/cancel").respond(
        200, json={"orderCancelTransaction": {"id": "3"}}
    )
    result = await broker.service.cancel_order(all_orders=True, instrument="EU")
    assert [r["order_id"] for r in result["cancelled"]] == ["1"]
    assert route.call_count == 1


async def test_modify_pending_order_validates_and_preserves_protection(broker):
    original = {
        "id": "1",
        "state": "PENDING",
        "type": "LIMIT",
        "instrument": "EUR_USD",
        "units": "1000",
        "price": "1.08000",
        "timeInForce": "GTC",
        "positionFill": "DEFAULT",
        "clientExtensions": {"tag": "keep"},
        "stopLossOnFill": {"price": "1.07900", "timeInForce": "GTC"},
        "takeProfitOnFill": {"price": "1.08300", "timeInForce": "GTC"},
    }
    broker.pending = [original]
    respx.get(BASE + ACCOUNT + "/orders/1").respond(200, json={"order": original})
    route = respx.put(BASE + ACCOUNT + "/orders/1").respond(
        201, json={"orderCancelTransaction": {"id": "2"}, "orderCreateTransaction": {"id": "3"}}
    )
    await broker.service.modify_order("1", take_profit=Decimal("1.08400"))
    payload = json.loads(route.calls[0].request.content)
    assert payload["order"]["takeProfitOnFill"]["price"] == "1.08400"
    assert payload["order"]["stopLossOnFill"]["price"] == "1.07900"
    assert payload["order"]["clientExtensions"] == {"tag": "keep"}
    assert payload["order"]["timeInForce"] == "GTC"
    assert "gtdTime" not in payload["order"]
    with pytest.raises(SafetyError, match="protective side"):
        await broker.service.modify_order("1", stop_loss=Decimal("1.08500"))
    assert route.call_count == 1


async def test_modify_position_trade_level_exits(broker):
    respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(
        200,
        json={"position": {"long": {"units": "1000", "tradeIDs": ["10"]}, "short": {"units": "0"}}},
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
                "takeProfitOrder": {"price": "1.12000"},
            }
        },
    )
    route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
        200, json={"stopLossOrderTransaction": {"id": "11"}}
    )
    # A profitable stop may be above the original entry but must remain below bid.
    result = await broker.service.modify_position("EU", stop_loss=Decimal("1.09900"))
    assert result["risk_amount"] == 0
    assert json.loads(route.calls[0].request.content) == {
        "stopLoss": {"price": "1.09900", "timeInForce": "GTC"}
    }
    with pytest.raises(SafetyError, match="wrong side"):
        await broker.service.modify_position("EU", stop_loss=Decimal("1.10100"))
    assert route.call_count == 1
