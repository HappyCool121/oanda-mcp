"""Offline tests for listener exit_changed folding, suppression, and 3s burst coalescing."""

import httpx
import respx

from oanda_mcp.config import Settings
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.events import Grouper, OrderBook, body_for, classify, subject_for
from oanda_mcp.realtime.listener import TransactionListener, prepare_store
from oanda_mcp.realtime.streaming import ReadOnlyClient

from .conftest import ACCOUNT, BASE
from .realtime_helpers import FakeClock, FakeStreamHTTP, cancel, fill

SETTINGS = Settings(api_token="fake-test-token", account_id="test-account")


def _exit_tx(
    id_,
    type_="STOP_LOSS_ORDER",
    *,
    trade="27",
    batch=None,
    price=None,
    distance=None,
    reason="REPLACEMENT",
    replaces=None,
    instrument=None,
    time="2026-01-01T10:00:00.5Z",
):
    tx = {
        "id": str(id_),
        "type": type_,
        "time": time,
        "batchID": str(batch or id_),
        "tradeID": str(trade),
        "reason": reason,
    }
    if price is not None:
        tx["price"] = str(price)
    if distance is not None:
        tx["distance"] = str(distance)
    if replaces is not None:
        tx["replacesOrderID"] = str(replaces)
    if instrument is not None:
        tx["instrument"] = instrument
    return tx


def _replace_cancel(id_, order_id, *, replaced_by, batch, time="2026-01-01T10:00:00.5Z"):
    return {
        "id": str(id_),
        "type": "ORDER_CANCEL",
        "time": time,
        "batchID": str(batch),
        "orderID": str(order_id),
        "reason": "CLIENT_REQUEST_REPLACED",
        "replacedByOrderID": str(replaced_by),
    }


# ------------------------------------------------------------------ Single folding cases


def test_stop_loss_cancel_and_replace_folds_into_single_line():
    clock = FakeClock()
    orders = OrderBook()
    # Learn trade 27 instrument from its opening fill and original SL order 10.
    orders.learn(fill(1, reason="MARKET_ORDER", trade="27", instrument="XAG_USD", opened=True))
    orders.learn(
        _exit_tx(10, "STOP_LOSS_ORDER", trade="27", batch=1, price="44.218", reason="ON_FILL")
    )

    grouper = Grouper(window=2.0, clock=clock, exit_change_window=3.0)
    c_tx = _replace_cancel(20, 10, replaced_by=21, batch=20)
    r_tx = _exit_tx(21, "STOP_LOSS_ORDER", trade="27", batch=20, price="44.944", replaces=10)
    ev_c = classify(c_tx, orders)
    orders.learn(c_tx)
    ev_r = classify(r_tx, orders)
    orders.learn(r_tx)
    assert ev_c is not None and ev_r is not None
    assert ev_c.kinds == {"exit_changed"}
    assert ev_r.kinds == {"exit_changed"}

    grouper.add(ev_c)
    grouper.add(ev_r)
    clock.advance(2.9)
    assert grouper.due() == []
    clock.advance(0.1)
    (group,) = grouper.due()
    assert group.kinds == {"exit_changed"}

    subj = subject_for(group, "SGD")
    body = body_for(group, "SGD")
    assert subj == "XAG/USD stop-loss moved 44.218 → 44.944 (trade 27)"
    assert "XAG/USD stop-loss moved 44.218 → 44.944 (trade 27)" in body
    assert "cancelled" not in subj.lower()
    assert "order cancelled" not in body.lower()


def test_take_profit_and_trailing_stop_replacements_fold_cleanly():
    clock = FakeClock()
    orders = OrderBook()
    orders.learn(fill(1, reason="MARKET_ORDER", trade="31", instrument="EUR_USD", opened=True))
    orders.learn(
        _exit_tx(11, "TAKE_PROFIT_ORDER", trade="31", batch=1, price="1.12000", reason="ON_FILL")
    )
    orders.learn(
        _exit_tx(
            12,
            "TRAILING_STOP_LOSS_ORDER",
            trade="31",
            batch=1,
            distance="0.00200",
            reason="ON_FILL",
        )
    )

    grouper = Grouper(window=2.0, clock=clock, exit_change_window=3.0)
    # Move take-profit
    grouper.add(classify(_replace_cancel(30, 11, replaced_by=31, batch=30), orders))
    grouper.add(
        classify(
            _exit_tx(31, "TAKE_PROFIT_ORDER", trade="31", batch=30, price="1.13500", replaces=11),
            orders,
        )
    )
    clock.advance(3.0)
    (g_tp,) = grouper.due()
    assert subject_for(g_tp, "SGD") == "EUR/USD take-profit moved 1.12000 → 1.13500 (trade 31)"

    # Tighten trailing stop distance
    grouper.add(classify(_replace_cancel(40, 12, replaced_by=41, batch=40), orders))
    grouper.add(
        classify(
            _exit_tx(
                41,
                "TRAILING_STOP_LOSS_ORDER",
                trade="31",
                batch=40,
                distance="0.00120",
                replaces=12,
            ),
            orders,
        )
    )
    clock.advance(3.0)
    (g_tr,) = grouper.due()
    assert (
        subject_for(g_tr, "SGD")
        == "EUR/USD trailing stop distance moved 0.00200 → 0.00120 (trade 31)"
    )


def test_fill_time_exit_orders_stay_quiet():
    orders = OrderBook()
    fill_tx = fill(100, reason="MARKET_ORDER", trade="50", batch=100, opened=True)
    orders.learn(fill_tx)
    # Explicit ON_FILL exits stay quiet.
    sl_on_fill = _exit_tx(
        101, "STOP_LOSS_ORDER", trade="50", batch=100, price="1.08", reason="ON_FILL"
    )
    tp_on_fill = _exit_tx(
        102, "TAKE_PROFIT_ORDER", trade="50", batch=100, price="1.12", reason="ON_FILL"
    )
    tr_on_fill = _exit_tx(
        103, "TRAILING_STOP_LOSS_ORDER", trade="50", batch=100, distance="0.001", reason="ON_FILL"
    )
    # Even if reason is omitted, sharing batchID with ORDER_FILL suppresses it!
    sl_same_batch = {
        "id": "104",
        "type": "STOP_LOSS_ORDER",
        "batchID": "100",
        "tradeID": "50",
        "price": "1.08",
    }
    for tx in (sl_on_fill, tp_on_fill, tr_on_fill, sl_same_batch):
        assert classify(tx, orders) is None


def test_standalone_exit_added_and_removed_after_fill():
    clock = FakeClock()
    orders = OrderBook()
    orders.learn(fill(1, reason="MARKET_ORDER", trade="60", instrument="GBP_USD", opened=True))

    grouper = Grouper(window=2.0, clock=clock, exit_change_window=3.0)
    add_tx = _exit_tx(
        20,
        "TRAILING_STOP_LOSS_ORDER",
        trade="60",
        batch=20,
        distance="0.00150",
        reason="CLIENT_ORDER",
    )
    ev_add = classify(add_tx, orders)
    orders.learn(add_tx)
    grouper.add(ev_add)
    clock.advance(3.0)
    (g_add,) = grouper.due()
    assert g_add.kinds == {"exit_changed"}
    assert subject_for(g_add, "SGD") == "GBP/USD trailing stop added (distance 0.00150) (trade 60)"

    rem_tx = cancel(30, 20, reason="CLIENT_REQUEST", batch=30)
    ev_rem = classify(rem_tx, orders)
    grouper.add(ev_rem)
    clock.advance(3.0)
    (g_rem,) = grouper.due()
    assert g_rem.kinds == {"exit_changed"}
    assert subject_for(g_rem, "SGD") == (
        "GBP/USD trailing stop removed (was distance 0.00150) (trade 60)"
    )


# ------------------------------------------------------------------ 5-trade burst regression test


async def test_burst_of_five_stop_loss_cancel_replace_pairs_collapses_into_one_message(tmp_path):
    """Regression test: 5 stop-loss cancel-and-replace pairs within 3s collapse into
    EXACTLY 1 `exit_changed` message with 5 trade lines and 0 raw 'order cancelled' messages."""
    db_path = tmp_path / "burst.sqlite3"
    store = prepare_store(SETTINGS, ListenerConfig(db_path=db_path))
    # Add an explicit exit_changed subscriber and an unrelated subscriber to verify routing.
    store.add_subscription("onda", event_kinds=["exit_changed"])
    store.add_subscription("fills_only", event_kinds=["fill"])

    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()
    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": "100"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/openTrades").mock(
        return_value=httpx.Response(200, json={"trades": []})
    )

    try:
        listener = TransactionListener(
            ListenerConfig(db_path=db_path, exit_change_window=3.0),
            store,
            rest,
            FakeStreamHTTP([]),
            clock=clock,
        )
        await listener.initialize()

        # Seed OrderBook with 5 existing trades & their original stop-losses.
        trades_spec = [
            ("27", "XAG_USD", "10", "44.218", "44.944"),
            ("28", "XAG_USD", "11", "44.300", "44.950"),
            ("29", "EUR_USD", "12", "1.08000", "1.08500"),
            ("30", "GBP_USD", "13", "1.25000", "1.25600"),
            ("31", "USD_JPY", "14", "150.500", "149.900"),
        ]
        for tid, instr, old_oid, old_px, _ in trades_spec:
            listener.orders.learn(
                fill(
                    int(old_oid) - 5,
                    reason="MARKET_ORDER",
                    trade=tid,
                    instrument=instr,
                    opened=True,
                )
            )
            listener.orders.learn(
                _exit_tx(
                    old_oid,
                    "STOP_LOSS_ORDER",
                    trade=tid,
                    batch=int(old_oid),
                    price=old_px,
                    reason="ON_FILL",
                )
            )

        # Stream 5 cancel-and-replace pairs within 2 seconds (inside the 3s burst window).
        tx_id = 101
        for idx, (tid, _instr, old_oid, _old_px, new_px) in enumerate(trades_spec):
            t_str = f"2999-01-01T10:00:0{idx // 2}.{idx * 2}00000Z"
            c_id = tx_id
            r_id = tx_id + 1
            tx_id += 2
            await listener.process(
                _replace_cancel(c_id, old_oid, replaced_by=r_id, batch=c_id, time=t_str),
                delayed=False,
            )
            await listener.process(
                _exit_tx(
                    r_id,
                    "STOP_LOSS_ORDER",
                    trade=tid,
                    batch=c_id,
                    price=new_px,
                    replaces=old_oid,
                    time=t_str,
                ),
                delayed=False,
            )
            clock.advance(0.4)

        # Before 3s window elapses, nothing has flushed yet.
        assert store.queued_count() == 0

        # Advance past 3s window and flush.
        clock.advance(2.0)
        await listener.flush_ready()

        all_msgs = store.queued_messages()
        # Delivered to default subscriber ("anda") + explicit exit_changed subscriber ("onda");
        # NOT to "fills_only".
        by_bot = {m["bot"]: [x for x in all_msgs if x["bot"] == m["bot"]] for m in all_msgs}
        assert set(by_bot.keys()) == {"anda", "onda"}
        # EXACTLY 1 message per recipient (0 raw 'order cancelled' messages)!
        assert len(by_bot["anda"]) == 1
        assert len(by_bot["onda"]) == 1

        msg = by_bot["onda"][0]
        assert msg["subject"] == "Stop-losses moved on 5 trades"
        assert "cancelled" not in msg["subject"].lower()
        assert "order cancelled" not in msg["body"].lower()
        expected_lines = [
            "XAG/USD stop-loss moved 44.218 → 44.944 (trade 27)",
            "XAG/USD stop-loss moved 44.300 → 44.950 (trade 28)",
            "EUR/USD stop-loss moved 1.08000 → 1.08500 (trade 29)",
            "GBP/USD stop-loss moved 1.25000 → 1.25600 (trade 30)",
            "USD/JPY stop-loss moved 150.500 → 149.900 (trade 31)",
        ]
        for line in expected_lines:
            assert line in msg["body"]
        assert store.checkpoint == 110
    finally:
        await rest.close()
        store.close()


async def test_unknown_preexisting_stop_loss_cancel_replace_resolves_via_rest(tmp_path):
    """Even if the original SL was created before listener started (not in OrderBook),
    the listener resolves it read-only and still folds cancel+replace into exit_changed."""
    db_path = tmp_path / "resolve.sqlite3"
    store = prepare_store(SETTINGS, ListenerConfig(db_path=db_path))
    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": "100"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/openTrades").mock(
        return_value=httpx.Response(200, json={"trades": []})
    )
    respx.get(BASE + ACCOUNT + "/orders/55").mock(
        return_value=httpx.Response(
            200,
            json={
                "order": {
                    "id": "55",
                    "type": "STOP_LOSS",
                    "tradeID": "27",
                    "price": "44.218",
                }
            },
        )
    )
    respx.get(BASE + ACCOUNT + "/trades/27").mock(
        return_value=httpx.Response(
            200,
            json={
                "trade": {
                    "id": "27",
                    "state": "OPEN",
                    "instrument": "XAG_USD",
                    "stopLossOrder": {"id": "102", "price": "44.944"},
                }
            },
        )
    )
    try:
        listener = TransactionListener(
            ListenerConfig(db_path=db_path, exit_change_window=3.0),
            store,
            rest,
            FakeStreamHTTP([]),
            clock=clock,
        )
        await listener.initialize()
        await listener.process(
            _replace_cancel(101, 55, replaced_by=102, batch=101, time="2999-01-01T10:00:00Z"),
            delayed=False,
        )
        await listener.process(
            _exit_tx(
                102,
                "STOP_LOSS_ORDER",
                trade="27",
                batch=101,
                price="44.944",
                replaces=55,
                time="2999-01-01T10:00:00Z",
            ),
            delayed=False,
        )
        clock.advance(4.0)
        await listener.flush_ready()
        msgs = store.queued_messages()
        assert len(msgs) == 1
        assert msgs[0]["subject"] == "XAG/USD stop-loss moved 44.218 → 44.944 (trade 27)"
    finally:
        await rest.close()
        store.close()


def test_single_trade_multiple_exit_changes_uses_singular_trade_noun():
    """P3-2: Two exit changes on the same single trade must say '1 trade', not '1 trades'."""
    clock = FakeClock()
    orders = OrderBook()
    orders.learn(fill(1, reason="MARKET_ORDER", trade="27", instrument="XAG_USD", opened=True))
    orders.learn(
        _exit_tx(10, "STOP_LOSS_ORDER", trade="27", batch=1, price="44.218", reason="ON_FILL")
    )
    orders.learn(
        _exit_tx(11, "TAKE_PROFIT_ORDER", trade="27", batch=1, price="46.000", reason="ON_FILL")
    )
    grouper = Grouper(window=2.0, clock=clock, exit_change_window=3.0)
    grouper.add(classify(_replace_cancel(20, 10, replaced_by=21, batch=20), orders))
    grouper.add(
        classify(
            _exit_tx(21, "STOP_LOSS_ORDER", trade="27", batch=20, price="44.944", replaces=10),
            orders,
        )
    )
    grouper.add(classify(_replace_cancel(22, 11, replaced_by=23, batch=22), orders))
    grouper.add(
        classify(
            _exit_tx(23, "TAKE_PROFIT_ORDER", trade="27", batch=22, price="47.000", replaces=11),
            orders,
        )
    )
    clock.advance(3.0)
    (group,) = grouper.due()
    assert subject_for(group, "SGD") == "Exit changes on 1 trade"
