from datetime import timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from oanda_mcp.models import CandleQuery, OrderIntent
from oanda_mcp.pricing import round_price
from oanda_mcp.safety import SafetyError


async def test_previous_15m_low_precision_and_completed_only(broker, intent_data):
    intent_data.update(
        instrument="SPX",
        order_type="limit",
        entry={"kind": "previous_candle_low", "granularity": "M15"},
        stop_loss={"kind": "distance", "value": "10"},
        take_profit={"kind": "distance", "value": "20"},
        size={"kind": "units", "units": "1"},
    )
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    preview = result["preview"]
    assert preview["entry"] == Decimal("6000.1")
    assert preview["take_profit"] == Decimal("6020.1")
    assert preview["stop_loss"] == Decimal("5990.1")
    assert preview["risk_reward"] == 2
    assert preview["reference_used"]["granularity"] == "M15"
    assert preview["reference_used"]["candle_time"] == "2026-01-01T09:45:00Z"
    assert preview["alias_note"] == "Alias SPX resolved exactly to SPX500_USD"
    assert not broker.posted


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("previous_candle_high", "1.10501"),
        ("last_completed_close", "1.10001"),
        ("yesterday_high", "1.11000"),
        ("yesterday_low", "1.07000"),
    ],
)
async def test_relative_reference_variants(broker, kind, expected, intent_data):
    intent_data.update(
        order_type="stop" if "high" in kind or "close" in kind else "limit", entry={"kind": kind}
    )
    result = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert result["preview"]["entry"] == Decimal(expected)
    if kind.startswith("yesterday"):
        assert result["preview"]["reference_used"]["granularity"] == "D"


async def test_candle_helpers_exclude_forming(broker):
    result = await broker.service.get_candles(CandleQuery(count=3, previous_n=2))
    assert len(result["candles"]) == 2
    assert result["incomplete_dropped"] == 1
    assert result["last_completed"]["close"] == Decimal("1.100005")
    assert result["previous_n_high"] == Decimal("1.11")
    assert result["previous_n_low"] == Decimal("1.07")
    flagged = await broker.service.get_candles(CandleQuery(count=3, include_incomplete=True))
    assert len(flagged["candles"]) == 3
    assert flagged["candles"][-1]["complete"] is False
    assert flagged["last_completed"] == result["last_completed"]


async def test_bid_candles_and_from_to(broker):
    query = CandleQuery.model_validate(
        {"from": "2026-01-01T09:00:00Z", "to": "2026-01-01T11:00:00Z", "price": "B"}
    )
    result = await broker.service.get_candles(query)
    assert result["price"] == "B"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"count": 1, "from": "2026-01-01T00:00:00Z", "to": "2026-01-02T00:00:00Z"},
        {"from": "2026-01-01T00:00:00Z"},
        {"granularity": "M7"},
        {"from": "2026-01-01T00:00:00", "to": "2026-01-02T00:00:00"},
        {"from": "2026-01-02T00:00:00Z", "to": "2026-01-01T00:00:00Z"},
    ],
)
def test_candle_query_validation(kwargs):
    with pytest.raises(ValidationError):
        CandleQuery.model_validate(kwargs)


async def test_stale_marked_and_prepare_refused(broker, intent_data):
    broker.timestamp = (broker.now - timedelta(seconds=60)).isoformat()
    assert (await broker.service.get_price())["stale"] is True
    with pytest.raises(SafetyError, match="Stale"):
        await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert not broker.posted


async def test_alias_is_exact_and_real_name_wins(broker):
    with pytest.raises(SafetyError, match="Unknown"):
        await broker.service.get_price("eur_usd")
    with pytest.raises(SafetyError, match="Unknown"):
        await broker.service.get_price("EUR/USD")
    broker.service.client.settings = broker.service.client.settings.model_copy(
        update={"instrument_aliases": {"EUR_USD": "GBP_USD"}}
    )
    result = await broker.service.get_price("EUR_USD")
    assert result["instrument"] == "EUR_USD"
    assert "preferred" in result["alias_note"]


def test_half_up_price_rounding():
    assert round_price(Decimal("1.234565"), 5) == Decimal("1.23457")
