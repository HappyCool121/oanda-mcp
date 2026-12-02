from decimal import Decimal

import pytest

from oanda_mcp.models import OrderIntent
from oanda_mcp.safety import SafetyError


async def test_risk_sizing_math_and_rr(broker, intent_data):
    intent_data["size"] = {"kind": "risk", "risk_amount": "100", "currency": "USD"}
    intent_data["stop_loss"]["value"] = "0.002"
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["quantity"] == Decimal("43478")
    assert result["preview"]["risk_amount"] == Decimal("86.95600")
    assert result["preview"]["modeled_stop_risk"] == Decimal("99.99940")
    assert result["preview"]["risk_reward"] == Decimal("3")


async def test_non_account_quote_conversion_and_rounding(broker, intent_data):
    broker.account["currency"] = "EUR"
    broker.conversions = [{"currency": "USD", "accountLoss": "0.9", "positionValue": "0.91"}]
    intent_data["size"] = {"kind": "risk", "risk_amount": "1", "currency": "EUR"}
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["quantity"] == Decimal("854")
    assert result["preview"]["modeled_stop_risk"] == Decimal("0.99918")


async def test_missing_conversion_fails_closed(broker, intent_data):
    broker.account["currency"] = "EUR"
    with pytest.raises(SafetyError, match="conversion"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


async def test_currency_mismatch_refused(broker, intent_data):
    intent_data["size"] = {"kind": "risk", "risk_amount": "10", "currency": "GBP"}
    with pytest.raises(SafetyError, match="account currency"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


async def test_percent_nav_risk_and_default_risk(broker, intent_data):
    intent_data["size"] = {"kind": "percent_nav", "percent": "0.25"}
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["modeled_stop_risk"] == Decimal("24.999")
    intent_data["size"] = {"kind": "risk"}
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["modeled_stop_risk"] == Decimal("24.999")


async def test_default_units(broker, intent_data):
    intent_data.pop("size")
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["quantity"] == 1


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"marginAvailable": "1"}, "margin"),
        ({"positionValue": "99999"}, "MAX_EXPOSURE"),
    ],
)
async def test_account_limits(broker, intent_data, change, message):
    broker.account.update(change)
    with pytest.raises(SafetyError, match=message):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


@pytest.mark.parametrize(
    ("units", "stop", "message"),
    [
        ("100001", "0.001", "MAX_UNITS"),
        ("100000", "0.002", "MAX_RISK"),
        ("0.1", "0.001", "minimum"),
    ],
)
async def test_unit_and_risk_limits(broker, intent_data, units, stop, message):
    intent_data["size"] = {"kind": "units", "units": units}
    intent_data["stop_loss"]["value"] = stop
    with pytest.raises(SafetyError, match=message):
        await broker.service.orders.prepare(OrderIntent(**intent_data))
