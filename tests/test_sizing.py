from decimal import Decimal

import pytest

from oanda_mcp.models import InstrumentSpec, OrderIntent
from oanda_mcp.safety import SafetyError
from oanda_mcp.sizing import conversion


async def test_risk_sizing_math_and_rr(broker, intent_data):
    intent_data["size"] = {"kind": "risk", "risk_amount": "100", "currency": "USD"}
    intent_data["stop_loss"]["value"] = "0.002"
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["quantity"] == Decimal("32258")
    assert result["preview"]["risk_amount"] == Decimal("64.51600")
    assert result["preview"]["modeled_stop_risk"] == Decimal("99.99980")
    assert result["preview"]["risk_reward"] == Decimal("3")


async def test_non_account_quote_conversion_and_rounding(broker, intent_data):
    broker.account["currency"] = "EUR"
    broker.conversions = [
        {"currency": None, "accountLoss": "99", "positionValue": "99"},
        {"currency": "USD", "accountLoss": "0.9", "positionValue": "0.91"},
    ]
    intent_data["size"] = {"kind": "risk", "risk_amount": "1", "currency": "EUR"}
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["quantity"] == Decimal("529")
    assert result["preview"]["modeled_stop_risk"] == Decimal("0.99981")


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
    assert result["preview"]["modeled_stop_risk"] == Decimal("24.99840")
    intent_data["size"] = {"kind": "risk"}
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["modeled_stop_risk"] == Decimal("24.99840")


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


@pytest.mark.parametrize("currency", ["sgd", " sgd ", "SGD"])
async def test_currency_case_normalized(broker, intent_data, currency):
    broker.account["currency"] = "SGD"
    broker.conversions = [{"currency": "USD", "accountLoss": "1.35", "positionValue": "1.35"}]
    intent_data["size"] = {"kind": "risk", "risk_amount": "50", "currency": currency}
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["currency"] == "SGD"
    assert result["preview"]["risk_budget"] == Decimal("50")


@pytest.mark.parametrize("nav", ["0", "-50", None])
async def test_percent_nav_rejects_non_positive_nav(broker, intent_data, nav):
    if nav is None:
        broker.account.pop("NAV")
    else:
        broker.account["NAV"] = nav
    intent_data["size"] = {"kind": "percent_nav", "percent": "1"}
    with pytest.raises(SafetyError, match="Account NAV must be positive for percent_nav sizing"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))


@pytest.mark.parametrize("bad_name", ["EURUSD", "EUR_"])
def test_conversion_guards_missing_underscore(bad_name):
    bad_spec = InstrumentSpec(
        name=bad_name,
        display_name=bad_name,
        pip_location=-4,
        display_precision=5,
        margin_rate=Decimal("0.02"),
        trade_units_precision=0,
        minimum_trade_size=Decimal("1"),
        maximum_order_units=Decimal("100000"),
    )
    with pytest.raises(SafetyError, match="quote currency"):
        conversion({"home_conversions": []}, bad_spec, {"currency": "USD"}, "accountLoss")


async def test_cap_errors_include_actual_vs_limit_without_leaking_balance_or_id(
    broker, intent_data
):
    broker.account.update(id="secret-acct-999", balance="98765.43", marginAvailable="54321.11")

    intent_data["size"] = {"kind": "units", "units": "100001"}
    with pytest.raises(SafetyError) as err:
        await broker.service.orders.prepare(OrderIntent(**intent_data))
    text = str(err.value)
    assert "100001" in text and "100000" in text
    assert "secret-acct-999" not in text and "98765.43" not in text and "54321.11" not in text

    intent_data["size"] = {"kind": "units", "units": "100000"}
    intent_data["stop_loss"]["value"] = "0.002"
    with pytest.raises(SafetyError) as err:
        await broker.service.orders.prepare(OrderIntent(**intent_data))
    text = str(err.value)
    assert "310" in text and "100" in text
    assert "secret-acct-999" not in text and "98765.43" not in text

    intent_data["size"] = {"kind": "units", "units": "1000"}
    intent_data["stop_loss"]["value"] = "0.001"
    broker.account["positionValue"] = "99500"
    with pytest.raises(SafetyError) as err:
        await broker.service.orders.prepare(OrderIntent(**intent_data))
    text = str(err.value)
    assert "100601.1" in text and "100000" in text
    assert "secret-acct-999" not in text and "98765.43" not in text

    broker.account["positionValue"] = "0"
    broker.account["marginAvailable"] = "1"
    with pytest.raises(SafetyError) as err:
        await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert "1" not in str(err.value) and "secret-acct-999" not in str(err.value)


async def test_preview_and_table_include_risk_pct_nav_and_budget(broker, intent_data):
    intent_data["size"] = {"kind": "risk", "risk_amount": "100", "currency": "USD"}
    intent_data["stop_loss"]["value"] = "0.002"
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["risk_budget"] == Decimal("100")
    assert result["preview"]["modeled_risk_pct_nav"] == Decimal("1.00")
    table = result["preview_table"]
    assert "| risk_budget | 100 |" in table
    assert "| modeled_risk_pct_nav | 1.00 |" in table

    # Units sizing with non-positive NAV leaves modeled_risk_pct_nav as None cleanly.
    broker.account["NAV"] = "0"
    intent_data["size"] = {"kind": "units", "units": "1000"}
    intent_data["stop_loss"]["value"] = "0.001"
    result_zero = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result_zero["preview"]["modeled_risk_pct_nav"] is None
    assert "| modeled_risk_pct_nav | none |" in result_zero["preview_table"]
