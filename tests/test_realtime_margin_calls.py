"""Tests for Item 8: Margin-call bug fixes (8A, 8B, 8C), realistic OANDA v20 fixtures,
and full end-to-end run_listener verification with Priority 0 preemption & zero leakage."""

import asyncio
import json

import httpx
import pytest
import respx

from oanda_mcp.config import Settings
from oanda_mcp.realtime import listener as listener_module
from oanda_mcp.realtime.config import DEFAULT_CHAT, ListenerConfig
from oanda_mcp.realtime.delivery import DeliveryResult
from oanda_mcp.realtime.events import (
    Group,
    Grouper,
    OrderBook,
    body_for,
    classify,
    primary,
    subject_for,
)
from oanda_mcp.realtime.listener import TransactionListener
from oanda_mcp.realtime.store import PRIORITY_CRITICAL
from oanda_mcp.realtime.streaming import ReadOnlyClient, StreamError

from .conftest import ACCOUNT, BASE
from .realtime_helpers import FakeClock, FakeResponse, FakeStreamHTTP, heartbeat, store_at

SETTINGS = Settings(api_token="fake-secret-token-xyz", account_id="test-account")
SECRET_ACCOUNT_ID = "101-003-99999999-001"
SECRET_USER_ID = 987654321
SECRET_BALANCE = "42123.4567"
SECRET_REQUEST_ID = "req-secret-999888"
LIVE_TIME = "2999-01-01T10:00:00.123456789Z"


def mc_enter(id_, *, batch=None, time=LIVE_TIME):
    return {
        "id": str(id_),
        "type": "MARGIN_CALL_ENTER",
        "time": time,
        "userID": SECRET_USER_ID,
        "accountID": SECRET_ACCOUNT_ID,
        "batchID": str(batch or id_),
        "requestID": SECRET_REQUEST_ID,
        "accountBalance": SECRET_BALANCE,
    }


def mc_extend(id_, *, extension=1, batch=None, time=LIVE_TIME):
    tx = {
        "id": str(id_),
        "type": "MARGIN_CALL_EXTEND",
        "time": time,
        "userID": SECRET_USER_ID,
        "accountID": SECRET_ACCOUNT_ID,
        "batchID": str(batch or id_),
        "requestID": SECRET_REQUEST_ID,
        "accountBalance": SECRET_BALANCE,
    }
    if extension is not None:
        tx["extensionNumber"] = extension
    return tx


def mc_exit(id_, *, batch=None, time=LIVE_TIME):
    return {
        "id": str(id_),
        "type": "MARGIN_CALL_EXIT",
        "time": time,
        "userID": SECRET_USER_ID,
        "accountID": SECRET_ACCOUNT_ID,
        "batchID": str(batch or id_),
        "requestID": SECRET_REQUEST_ID,
        "accountBalance": SECRET_BALANCE,
    }


def closeout_market_order(id_, *, batch=None, instrument="EUR_USD", time=LIVE_TIME):
    return {
        "id": str(id_),
        "type": "MARKET_ORDER",
        "time": time,
        "userID": SECRET_USER_ID,
        "accountID": SECRET_ACCOUNT_ID,
        "batchID": str(batch or id_),
        "requestID": SECRET_REQUEST_ID,
        "instrument": instrument,
        "units": "-10000",
        "reason": "MARGIN_CLOSEOUT",
    }


def closeout_fill(id_, order_id, *, batch=None, trade="501", instrument="EUR_USD", time=LIVE_TIME):
    return {
        "id": str(id_),
        "type": "ORDER_FILL",
        "time": time,
        "userID": SECRET_USER_ID,
        "accountID": SECRET_ACCOUNT_ID,
        "batchID": str(batch or id_),
        "requestID": SECRET_REQUEST_ID,
        "orderID": str(order_id),
        "instrument": instrument,
        "units": "-10000",
        "price": "1.08500",
        "reason": "MARKET_ORDER_MARGIN_CLOSEOUT",
        "pl": "-150.25",
        "financing": "-1.20",
        "accountBalance": SECRET_BALANCE,
        "tradesClosed": [
            {"tradeID": trade, "units": "-10000", "realizedPL": "-150.25", "price": "1.08500"}
        ],
    }


def linked_cancel(id_, order_id, *, batch=None, time=LIVE_TIME):
    return {
        "id": str(id_),
        "type": "ORDER_CANCEL",
        "time": time,
        "userID": SECRET_USER_ID,
        "accountID": SECRET_ACCOUNT_ID,
        "batchID": str(batch or id_),
        "requestID": SECRET_REQUEST_ID,
        "orderID": str(order_id),
        "reason": "LINKED_TRADE_CLOSED",
    }


def assert_no_private_leakage(text: str):
    for secret in (
        SECRET_ACCOUNT_ID,
        str(SECRET_USER_ID),
        SECRET_BALANCE,
        SECRET_REQUEST_ID,
        "fake-secret-token-xyz",
    ):
        assert secret not in text, f"leaked private value {secret!r}"


# ------------------------------------------------------------------ Bug 8A: never fold margin calls
def test_bug_8a_same_batch_fill_and_margin_call_exit_never_fold():
    clock = FakeClock()
    grouper = Grouper(window=2.0, clock=clock)
    fill_ev = classify(closeout_fill(202, 201, batch=200))
    exit_ev = classify(mc_exit(203, batch=200))

    # Even without passing separate=True, Group.matches() forbids folding in BOTH orders.
    grouper.add(fill_ev)
    grouper.add(exit_ev)
    assert len(grouper.groups) == 2

    grouper2 = Grouper(window=2.0, clock=clock)
    grouper2.add(exit_ev)
    grouper2.add(fill_ev)
    assert len(grouper2.groups) == 2

    # Defense-in-depth: primary() prioritizes MARGIN_CALL_* ahead of ORDER_FILL.
    forced = Group(opened_at=0.0, events=[fill_ev, exit_ev])
    assert primary(forced).type == "MARGIN_CALL_EXIT"


async def test_bug_8a_instrument_filtered_subscriber_receives_same_batch_margin_call_exit(tmp_path):
    store = store_at(tmp_path / "mc8a.sqlite3")
    # Subscriber only watches GBP_USD (not EUR_USD); account-wide margin calls must still reach it!
    store.add_subscription("gbp_bot", instruments=["GBP_USD"])
    store.advance_checkpoint(199)
    store.set_meta("account_currency", "USD")

    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "USD", "lastTransactionID": "202"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(
            200,
            json={
                "transactions": [
                    closeout_market_order(200, batch=200, instrument="EUR_USD"),
                    closeout_fill(201, 200, batch=200, instrument="EUR_USD"),
                    mc_exit(202, batch=200),
                ]
            },
        )
    )

    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "mc8a.sqlite3", group_window=2.0),
        store,
        rest,
        FakeStreamHTTP([FakeResponse([])]),
        clock=clock,
        sleep=noop_sleep,
    )
    with pytest.raises(StreamError):
        await listener.connect_once()

    # Bug 8B: MARGIN_CALL_EXIT flushed IMMEDIATELY (0.0s window) without advancing clock!
    msgs = store.queued_messages()
    assert len(msgs) == 1
    assert msgs[0]["bot"] == "gbp_bot"
    assert msgs[0]["subject"] == "[delayed] Margin call exited"
    assert msgs[0]["priority"] == PRIORITY_CRITICAL
    assert msgs[0]["kind"] == "margin_call"
    assert_no_private_leakage(msgs[0]["subject"] + "\n" + msgs[0]["body"])

    # Advance clock past group_window so EUR_USD closeout fill flushes (filtered out for gbp_bot).
    clock.advance(2.5)
    await listener.flush_ready()
    assert store.checkpoint == 202
    assert store.queued_count() == 1  # gbp_bot didn't get EUR_USD fill, DID get MARGIN_CALL_EXIT
    await rest.close()
    store.close()


# ------------------------------------------------------------------ Bug 8B & 8C: immediate flush,
# priority 0, enriched wording, closeout burst
def test_bug_8b_margin_call_flushes_at_zero_window_while_fills_wait():
    clock = FakeClock()
    grouper = Grouper(window=2.0, clock=clock)
    grouper.add(classify(closeout_fill(101, 100)))
    grouper.add(classify(mc_enter(102)))

    ready_now = grouper.ready()
    assert [g.ids for g in ready_now] == [[102]]
    grouper.remove(ready_now[0])
    assert grouper.ready() == []

    clock.advance(2.0)
    assert [g.ids for g in grouper.ready()] == [[101]]


@pytest.mark.parametrize(
    "tx,expected_subject,expected_phrase",
    [
        (mc_enter(10), "Margin call entered", "entered a margin call"),
        (mc_extend(11, extension=1), "Margin call extended (#1)", "extended (#1)"),
        (mc_extend(12, extension=2), "Margin call extended (#2)", "extended (#2)"),
        (
            mc_extend(13, extension=None),
            "Margin call extended (#?)",
            "extension number unavailable",
        ),
        (mc_exit(14), "Margin call exited", "exited margin call"),
    ],
)
def test_bug_8c_margin_call_enriched_wording_and_zero_privacy_leakage(
    tx, expected_subject, expected_phrase
):
    grouper = Grouper(window=2.0, clock=FakeClock())
    grouper.add(classify(tx))
    (group,) = grouper.due()  # immediately due at 0s
    subj = subject_for(group, "USD")
    body = body_for(group, "USD")
    assert subj == expected_subject
    assert expected_phrase in body
    assert "Status:" in body and "Action:" in body
    assert_no_private_leakage(subj + "\n" + body)


async def test_full_margin_closeout_burst_grouping_priority_and_critical_reserve(tmp_path):
    store = store_at(tmp_path / "burst.sqlite3")
    store.seed_default_subscription("anda", DEFAULT_CHAT)
    store.set_capacity(max_outbox=2, max_alert_outbox=200)
    # Fill normal transaction outbox to capacity=2 so outbox_room()==0 when flushing.
    store.commit_group([1], [("anda", DEFAULT_CHAT)], "prior-fill-1", "b", 1, "oanda-tx-1")
    store.advance_checkpoint(299)
    store.set_meta("account_currency", "USD")

    orders = OrderBook()
    orders.learn(
        {"id": "250", "type": "STOP_LOSS_ORDER", "tradeID": "501", "instrument": "EUR_USD"}
    )

    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "burst.sqlite3", group_window=2.0, max_outbox=2),
        store,
        rest,
        FakeStreamHTTP([]),
        clock=clock,
        sleep=noop_sleep,
    )
    listener.orders = orders

    # Process realistic closeout burst in order (room=1 initially, then critical reserve applies).
    burst = [
        mc_enter(300, batch=300),
        closeout_market_order(301, batch=301),
        closeout_fill(302, 301, batch=301, trade="501"),
        linked_cancel(303, 250, batch=301),
        mc_exit(304, batch=301),  # same batchID as closeout!
    ]
    for tx in burst:
        await listener.process(tx, delayed=False)

    # Immediately (0s): MARGIN_CALL_ENTER and MARGIN_CALL_EXIT flush at Priority 0!
    await listener.flush_ready()
    # Fill 2nd normal slot so outbox_room() hits 0 BEFORE closeout group window expires!
    store.commit_group([2], [("anda", DEFAULT_CHAT)], "prior-fill-2", "b", None, "oanda-tx-2")
    assert store.outbox_room() <= 0

    # Advance 2s: closeout_fill + linked_cancel (Priority 0 margin_closeout) STILL flushes
    # using the critical reserve even though outbox_room() <= 0!
    clock.advance(2.0)
    await listener.flush_ready()
    assert store.checkpoint == 304

    msgs = [m for m in store.queued_messages() if not m["subject"].startswith("prior-fill")]
    assert len(msgs) == 3
    by_subj = {m["subject"]: m for m in msgs}
    assert "Margin call entered" in by_subj
    assert "Margin call exited" in by_subj
    closeout_msg = next(m for m in msgs if "margin closeout filled" in m["subject"])
    assert "(+1 related)" in closeout_msg["subject"]
    assert by_subj["Margin call entered"]["priority"] == 0
    assert by_subj["Margin call entered"]["kind"] == "margin_call"
    assert by_subj["Margin call exited"]["priority"] == 0
    assert by_subj["Margin call exited"]["kind"] == "margin_call"
    assert closeout_msg["priority"] == 0
    assert closeout_msg["kind"] == "margin_closeout"
    for m in msgs:
        assert_no_private_leakage(m["subject"] + "\n" + m["body"])
    await rest.close()
    store.close()


# ------------------------------------------------------------------ Full run_listener E2E test
async def test_run_listener_e2e_margin_call_preempts_50_alerts_and_reconnect_replays(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "e2e_mc.sqlite3"
    # Pre-seed DB with 50 backlogged Priority-2 price alert messages.
    seed = store_at(db_path)
    seed.seed_default_subscription("anda", DEFAULT_CHAT)
    seed.advance_checkpoint(400)
    seed.set_meta("account_currency", "USD")
    for i in range(50):
        a = seed.add_alert("EUR_USD", "above", "1.1000")
        assert seed.trigger_alert(
            a["id"],
            "1.1005",
            "1.1007",
            "2026-01-01T09:00:00Z",
            [("anda", DEFAULT_CHAT)],
            f"backlogged-alert-{i}",
            "alert body",
        )
    import time as timelib

    assert seed.queued_alert_count() == 50
    # Brief backoff so all 50 alerts are due at the t=1s delivery tick after stream 1 connects.
    seed.db.execute("UPDATE outbox SET next_attempt_at = ?", (timelib.time() + 0.25,))
    seed.close()

    delivered = []

    class FakeDelivery:
        def __init__(self, config):
            self.config = config

        async def send(self, bot, chat, subject, body):
            delivered.append((bot, chat, subject, body))
            return DeliveryResult(True, message_id=f"m-{len(delivered)}")

    monkeypatch.setattr(listener_module, "OrcaDelivery", FakeDelivery)

    # Transaction 401 arrives live on stream 1 (with a duplicate 401 to verify dedupe);
    # stream 1 then closes. Transactions 402 (extend) + 403 (closeout) + 404 (exit)
    # happen while disconnected and are replayed ([delayed]) on stream 2!
    tx401 = mc_enter(401, batch=401, time=LIVE_TIME)
    tx402 = mc_extend(402, extension=1, batch=402, time="2026-01-01T10:01:00Z")
    tx403 = closeout_fill(403, 400, batch=403, trade="99", time="2026-01-01T10:02:00Z")
    tx404 = mc_exit(404, batch=403, time="2026-01-01T10:02:00Z")
    history_rows = []
    stream_calls = {"n": 0}
    summary_calls = {"n": 0}

    def summary_handler(request):
        summary_calls["n"] += 1
        if summary_calls["n"] <= 2:
            # initialize() and first connect's replay see 400 so tx401 arrives live on stream 1.
            last = 400
        else:
            last = max([400, *(int(r["id"]) for r in history_rows)])
        return httpx.Response(
            200, json={"account": {"currency": "USD", "lastTransactionID": str(last)}}
        )

    def idrange_handler(request):
        lo, hi = int(request.url.params["from"]), int(request.url.params["to"])
        rows = [r for r in history_rows if lo <= int(r["id"]) <= hi]
        return httpx.Response(200, json={"transactions": rows})

    def stream_handler(request):
        stream_calls["n"] += 1
        if stream_calls["n"] == 1:
            # First connection: live tx 401 (sent twice -> deduped), then stream ends
            # and disconnected events 402..404 appear in OANDA history for reconnect replay.
            lines = [heartbeat(400), tx401, tx401, heartbeat(401)]
            history_rows.extend([tx401, tx402, tx403, tx404])
            return httpx.Response(
                200, content="\n".join(json.dumps(x) for x in lines).encode() + b"\n"
            )
        # Subsequent connections: heartbeat at 404.
        lines = [heartbeat(404)]
        return httpx.Response(200, content="\n".join(json.dumps(x) for x in lines).encode() + b"\n")

    respx.get(BASE + ACCOUNT + "/summary").mock(side_effect=summary_handler)
    respx.get(BASE + ACCOUNT + "/openTrades").mock(
        return_value=httpx.Response(200, json={"trades": []})
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(side_effect=idrange_handler)
    respx.get(
        "https://stream-fxpractice.oanda.com/v3/accounts/test-account/transactions/stream"
    ).mock(side_effect=stream_handler)

    config = ListenerConfig(db_path=db_path, group_window=0.05)
    stop = asyncio.Event()
    task = asyncio.create_task(listener_module.run_listener(SETTINGS, config, stop))
    for _ in range(120):
        # Wait until all 4 critical messages (401, 402, 403, 404) are delivered and checkpoint==404.
        subjects_so_far = [d[2] for d in delivered]
        if (
            any("Margin call entered" in s for s in subjects_so_far)
            and any("[delayed] Margin call extended (#1)" in s for s in subjects_so_far)
            and any("margin closeout filled" in s for s in subjects_so_far)
            and any("[delayed] Margin call exited" in s for s in subjects_so_far)
        ):
            break
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, 5)

    subjects = [d[2] for d in delivered]
    # Live margin call arrived first and preempted all 50 backlogged price alerts!
    enter_idx = subjects.index("Margin call entered")
    first_alert_idx = next(
        (i for i, s in enumerate(subjects) if s.startswith("backlogged-alert-")), len(subjects)
    )
    assert enter_idx < first_alert_idx, f"expected P0 before alerts, got {subjects[:10]}"

    # Dedupe: tx 401 was delivered exactly once despite arriving twice on stream + history.
    assert subjects.count("Margin call entered") == 1
    assert any(s == "[delayed] Margin call extended (#1)" for s in subjects)
    assert any(s == "[delayed] Margin call exited" for s in subjects)
    assert any(s.startswith("[delayed] EUR/USD margin closeout filled:") for s in subjects)

    # Strict privacy assertion on EVERY delivered message.
    for _bot, _chat, subj, body in delivered:
        assert_no_private_leakage(subj + "\n" + body)

    # Verify durable checkpoint & strictly read-only GET traffic.
    check = store_at(db_path)
    assert check.checkpoint == 404
    check.close()
    assert all(call.request.method == "GET" for call in respx.calls)


async def test_margin_call_arriving_when_tx_outbox_is_full_drains_and_delivers_via_critical_reserve(
    tmp_path,
):
    """Finding 4 regression: when normal transaction outbox is at max_outbox (outbox_room <= 0),
    a newly arriving MARGIN_CALL_ENTER on the stream must STILL drain into the grouper, flush
    via critical_outbox_room, and deliver ahead of queued normal fills while Priority 1 fills
    remain paused without loss."""
    from oanda_mcp.realtime.delivery import deliver_due

    from .realtime_helpers import fill as normal_fill

    store = store_at(tmp_path / "full_mc.sqlite3")
    store.seed_default_subscription("anda", DEFAULT_CHAT)
    store.set_capacity(max_outbox=2, max_alert_outbox=200)
    store.commit_group([1], [("anda", DEFAULT_CHAT)], "prior-fill-1", "b", 1, "oanda-tx-1")
    store.commit_group([2], [("anda", DEFAULT_CHAT)], "prior-fill-2", "b", 2, "oanda-tx-2")
    store.advance_checkpoint(100)
    store.set_meta("account_currency", "USD")
    assert store.outbox_room() == 0
    assert store.critical_outbox_room() > 0

    stream = FakeResponse(
        [
            heartbeat(100),  # triggers backpressure paused=True
            {"id": "101", "type": "DAILY_FINANCING", "time": LIVE_TIME},  # non-forwarded
            mc_enter(102, batch=102, time=LIVE_TIME),  # Priority 0 emergency!
            normal_fill(103, trade="90", time=LIVE_TIME),  # Priority 1: must stay paused!
        ]
    )
    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "full_mc.sqlite3", group_window=2.0, max_outbox=2),
        store,
        rest,
        FakeStreamHTTP([stream]),
        clock=clock,
        sleep=noop_sleep,
    )
    with pytest.raises(StreamError):
        await listener.connect_once()

    # 101 (ignored) and 102 (MARGIN_CALL_ENTER) drained and flushed via critical reserve!
    # 103 (Priority 1 fill) remained paused without loss.
    assert store.checkpoint == 102
    assert listener.highest_seen == 102
    assert store.get_meta("backpressure_since") is not None
    assert store.queued_tx_count() == 3  # 2 normal fills + 1 P0 margin call in reserve!
    mc_rows = [m for m in store.queued_messages() if m["kind"] == "margin_call"]
    assert len(mc_rows) == 1
    assert mc_rows[0]["subject"] == "Margin call entered"
    assert mc_rows[0]["priority"] == PRIORITY_CRITICAL

    # Delivery sends the P0 margin call FIRST, ahead of the 2 older Priority 1 fills!
    delivered_order = []

    class FakeDeliv:
        async def send(self, bot, chat, subject, body):
            delivered_order.append(subject)
            return DeliveryResult(True, message_id="m")

    await deliver_due(store, FakeDeliv(), now=1000.0)
    assert delivered_order == ["Margin call entered", "prior-fill-1", "prior-fill-2"]
    assert store.queued_count() == 0

    # Once outbox drains, Priority 1 fill 103 is replayed/processed cleanly!
    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "USD", "lastTransactionID": "103"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(
            200, json={"transactions": [normal_fill(103, trade="90", time=LIVE_TIME)]}
        )
    )
    await listener.step()
    clock.advance(2.5)
    await listener.flush_ready()
    assert store.checkpoint == 103
    assert store.get_meta("backpressure_since") is None
    (fill_msg,) = store.queued_messages()
    assert "Transaction IDs: 103" in fill_msg["body"]

    await rest.close()
    store.close()
