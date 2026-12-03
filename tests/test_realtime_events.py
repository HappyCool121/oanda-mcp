import pytest

from oanda_mcp.realtime.events import (
    Grouper,
    OrderBook,
    body_for,
    classify,
    is_late,
    subject_for,
)

from .realtime_helpers import FakeClock, cancel, fill, stop_loss_order


@pytest.mark.parametrize(
    "reason,kind",
    [
        ("TAKE_PROFIT_ORDER", "take_profit"),
        ("STOP_LOSS_ORDER", "stop_loss"),
        ("GUARANTEED_STOP_LOSS_ORDER", "stop_loss"),
        ("TRAILING_STOP_LOSS_ORDER", "trailing_stop"),
        ("MARKET_ORDER", "market"),
        ("MARKET_ORDER_TRADE_CLOSE", "market"),
        ("LIMIT_ORDER", "limit"),
        ("STOP_ORDER", "stop_entry"),
        ("MARKET_ORDER_MARGIN_CLOSEOUT", "margin_closeout"),
        ("SOMETHING_NEW", "fill_other"),
    ],
)
def test_fill_reasons_map_to_kinds(reason, kind):
    event = classify(fill(10, reason=reason))
    assert event.kinds == {"fill", kind}
    assert event.trade_ids == {"42"}


@pytest.mark.parametrize(
    "type_",
    [
        "HEARTBEAT",
        "DAILY_FINANCING",
        "CLIENT_CONFIGURE",
        "CLIENT_CONFIGURE_REJECT",
        "TRANSFER_FUNDS",
        "STOP_LOSS_ORDER",
        "MARKET_ORDER",
        "ORDER_CANCEL_REJECT",
        "DIVIDEND_ADJUSTMENT",
    ],
)
def test_noise_is_dropped(type_):
    assert classify({"id": "5", "type": type_}) is None


@pytest.mark.parametrize("type_", ["MARGIN_CALL_ENTER", "MARGIN_CALL_EXTEND", "MARGIN_CALL_EXIT"])
def test_margin_calls_forwarded(type_):
    event = classify({"id": "5", "type": type_, "extensionNumber": 2, "batchID": "5"})
    assert event.kinds == {"margin_call"} and event.instrument is None


def test_take_profit_plus_linked_cancel_is_one_message():
    clock = FakeClock()
    orders = OrderBook()
    orders.learn(stop_loss_order(90, trade="42"))
    grouper = Grouper(2.0, clock)
    grouper.add(classify(fill(101, batch=101), orders))
    grouper.add(classify(cancel(102, 90, batch=101), orders))
    clock.advance(1.0)
    assert grouper.due() == []
    clock.advance(1.0)
    (group,) = grouper.due()
    assert group.ids == [101, 102]
    subject = subject_for(group, "SGD")
    assert subject == (
        "EUR/USD take-profit filled: 1 unit closed at 1.09009, +0.0040 SGD (+1 related)"
    )
    body = body_for(group, "SGD")
    assert "stop-loss order 90 for trade 42 cancelled (LINKED_TRADE_CLOSED)" in body
    assert "Transaction IDs: 101, 102" in body
    assert "Delivery: live" in body


def test_same_trade_different_batches_within_window_fold():
    clock = FakeClock()
    orders = OrderBook()
    orders.learn(stop_loss_order(90, trade="42"))
    grouper = Grouper(2.0, clock)
    grouper.add(classify(fill(101, batch=101), orders))
    clock.advance(1.5)
    grouper.add(classify(cancel(105, 90, batch=105), orders))
    clock.advance(0.5)
    assert len(grouper.due()) == 1


def test_different_trades_stay_separate_and_window_expires():
    clock = FakeClock()
    grouper = Grouper(2.0, clock)
    grouper.add(classify(fill(101, trade="1")))
    grouper.add(classify(fill(102, trade="2")))
    clock.advance(2)
    assert len(grouper.due()) == 2
    grouper.add(classify(fill(103, trade="1")))
    assert grouper.pending_ids() == {103}


def test_subject_and_body_never_contain_secrets_or_balance():
    clock = FakeClock()
    grouper = Grouper(2.0, clock)
    grouper.add(classify(fill(101), delayed=True))
    (group,) = grouper.drain()
    text = subject_for(group, "SGD") + body_for(group, "SGD")
    assert "99999" not in text and "SECRET" not in text and "777" not in text
    assert subject_for(group, "SGD").startswith("[delayed] ")
    assert "DELAYED" in body_for(group, "SGD")
    for field in ("Instrument: EUR_USD", "Units: -1", "Price: 1.09009", "Realized P&L: +0.0040"):
        assert field in text
    assert "Trade IDs: 42" in text and "Event time: 2026-01-01T10:00:00.123456789Z" in text


def test_opening_fill_and_loss_subjects():
    group = Grouper(2.0, FakeClock())
    group.add(classify(fill(5, reason="MARKET_ORDER", units="1000", opened=True, pl="0")))
    assert subject_for(group.drain()[0], "USD") == (
        "EUR/USD market order filled: buy 1000 units at 1.09009"
    )
    group.add(classify(fill(6, reason="STOP_LOSS_ORDER", pl="-1.25")))
    assert subject_for(group.drain()[0], "USD").endswith("closed at 1.09009, -1.25 USD")


def test_standalone_cancel_subject():
    grouper = Grouper(2.0, FakeClock())
    orders = OrderBook()
    orders.learn({"id": "50", "type": "LIMIT_ORDER", "instrument": "GBP_USD"})
    grouper.add(classify(cancel(51, 50, reason="TIME_IN_FORCE_EXPIRED"), orders))
    assert subject_for(grouper.drain()[0], "USD") == (
        "GBP/USD limit order 50 cancelled (TIME_IN_FORCE_EXPIRED)"
    )


def test_is_late_handles_nanoseconds():
    assert is_late("2020-01-01T00:00:00.123456789Z", 60)
    assert not is_late(None, 60)
