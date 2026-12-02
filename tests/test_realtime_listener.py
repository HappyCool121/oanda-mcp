import asyncio

import httpx
import pytest
import respx

from oanda_mcp.config import Settings
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.listener import TransactionListener
from oanda_mcp.realtime.store import Store
from oanda_mcp.realtime.streaming import (
    Backoff,
    ReadOnlyClient,
    StaleStream,
    StreamClosed,
    stream_messages,
)
from oanda_mcp.safety import SafetyError

from .conftest import ACCOUNT, BASE
from .realtime_helpers import (
    FakeClock,
    FakeResponse,
    FakeStreamHTTP,
    cancel,
    fill,
    heartbeat,
    stop_loss_order,
)

SETTINGS = Settings(api_token="fake-test-token", account_id="test-account")


async def lines(*items):
    for item in items:
        yield item


async def collect(gen):
    return [message async for message in gen]


# ------------------------------------------------------------------ stream parsing
async def test_stream_parsing_skips_blank_and_garbage():
    source = lines('{"type":"HEARTBEAT"}', "", "not json", "[1]", '{"id":"5","type":"ORDER_FILL"}')
    with pytest.raises(StreamClosed):
        await collect(stream_messages(source, 15))
    got = []
    with pytest.raises(StreamClosed):
        async for message in stream_messages(
            lines('{"type":"HEARTBEAT"}', "garbage", '{"id":"5"}'), 15
        ):
            got.append(message)
    assert got == [{"type": "HEARTBEAT"}, {"id": "5"}]


async def test_watchdog_raises_when_heartbeats_stop():
    async def hanging():
        yield '{"type":"HEARTBEAT"}'
        await asyncio.sleep(3600)

    with pytest.raises(StaleStream):
        await asyncio.wait_for(collect(stream_messages(hanging(), 0.05)), 2)


async def test_watchdog_counts_heartbeats_not_transactions():
    clock = FakeClock()

    async def busy():
        yield '{"type":"HEARTBEAT"}'
        for i in range(5):
            clock.advance(5)  # transactions keep arriving but no heartbeat for 25s
            yield f'{{"id":"{i}","type":"ORDER_FILL"}}'

    with pytest.raises(StaleStream):
        await collect(stream_messages(busy(), 15, clock))


def test_backoff_doubles_caps_and_resets():
    backoff = Backoff(1, 8)
    assert [backoff.next() for _ in range(5)] == [1, 2, 4, 8, 8]
    backoff.reset()
    assert backoff.next() == 1


async def test_read_only_client_refuses_writes():
    client = ReadOnlyClient(SETTINGS)
    try:
        with pytest.raises(SafetyError):
            await client.mutate("POST", "/orders", {})
        with pytest.raises(SafetyError):
            await client.request("PUT", ACCOUNT + "/trades/1/close")
    finally:
        await client.close()


# ------------------------------------------------------------------ listener
@pytest.fixture
async def harness(tmp_path):
    store = Store(tmp_path / "l.sqlite3")
    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()
    state = {"sleeps": [], "sinceid": []}

    def make(responses, checkpoint=100):
        if checkpoint is not None:
            store.advance_checkpoint(checkpoint)
        store.set_meta("account_currency", "SGD")
        http = FakeStreamHTTP(responses)

        async def sleep(seconds):
            state["sleeps"].append(seconds)

        listener = TransactionListener(
            ListenerConfig(db_path=tmp_path / "l.sqlite3"),
            store,
            rest,
            http,
            clock=clock,
            sleep=sleep,
        )
        state["http"] = http
        return listener

    state.update(store=store, clock=clock, make=make)
    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": "100"}}
        )
    )
    yield state
    await rest.close()
    store.close()


def mock_sinceid(state, transactions, page_size=2, last="auto"):
    def handler(request):
        cursor = int(request.url.params["id"])
        state["sinceid"].append(cursor)
        newer = [tx for tx in transactions if int(tx["id"]) > cursor][:page_size]
        last_id = last if last != "auto" else max([cursor] + [int(t["id"]) for t in transactions])
        return httpx.Response(200, json={"transactions": newer, "lastTransactionID": str(last_id)})

    return respx.get(BASE + ACCOUNT + "/transactions/sinceid").mock(side_effect=handler)


def subjects(store):
    return [row["subject"] for row in store.queued_messages()]


async def test_first_run_starts_from_now_without_backfilling_history(harness):
    listener = harness["make"]([], checkpoint=None)
    await listener.initialize()
    assert listener.highest_seen == 100 and harness["store"].checkpoint == 100
    assert listener.currency == "SGD"


async def test_backfill_pages_sinceid_and_marks_delayed(harness):
    history = [
        stop_loss_order(101, trade="42"),
        {"id": "102", "type": "DAILY_FINANCING"},
        fill(103, batch=103),
        cancel(104, 101, batch=103),
        fill(105, trade="43", reason="STOP_LOSS_ORDER", pl="-0.5"),
    ]
    mock_sinceid(harness, history, page_size=2)
    listener = harness["make"]([FakeResponse([heartbeat(105)])])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    assert harness["sinceid"][:3] == [100, 102, 104]
    store = harness["store"]
    assert subjects(store) == [
        "[delayed] EUR/USD take-profit filled: 1 unit closed at 1.09009, +0.0040 SGD (+1 related)",
        "[delayed] EUR/USD stop-loss filled: 1 unit closed at 1.09009, -0.5 SGD",
    ]
    assert store.checkpoint == 105
    assert store.get_meta("connection_state") == "connected"
    assert store.get_meta("last_heartbeat_at")
    assert all(call.request.method == "GET" for call in respx.calls)


async def test_stream_repeats_and_backfilled_ids_are_skipped(harness):
    mock_sinceid(harness, [fill(101)])
    stream = FakeResponse([fill(101), fill(101), heartbeat(101)])
    listener = harness["make"]([stream])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    assert len(harness["store"].queued_messages()) == 1


async def test_sent_ids_survive_a_restart(harness, tmp_path):
    store = harness["store"]
    store.commit_group([101], [("anda", "c")], "already", "b", None)  # crashed before checkpoint
    mock_sinceid(harness, [fill(101), fill(102, trade="7")])
    listener = harness["make"]([FakeResponse([])])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    assert len(subjects(store)) == 2  # "already" plus 102; 101 not sent twice
    assert store.checkpoint == 102


async def test_live_events_group_then_flush_after_window(harness):
    mock_sinceid(harness, [])
    clock = harness["clock"]

    async def tick():
        clock.advance(1)

    stream = FakeResponse(
        [
            heartbeat(100),
            stop_loss_order(101),
            fill(102, batch=102, time="2999-01-01T00:00:00Z"),
            tick,
            cancel(103, 101, batch=102, time="2999-01-01T00:00:00Z"),
            {"id": "104", "type": "DAILY_FINANCING"},
        ]
    )
    listener = harness["make"]([stream])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    store = harness["store"]
    assert store.queued_count() == 0
    assert store.checkpoint == 101  # held below the pending group
    clock.advance(1)
    await listener.flush_due()
    (subject,) = subjects(store)
    assert not subject.startswith("[delayed]") and subject.endswith("(+1 related)")
    assert store.checkpoint == 104


async def test_gap_in_stream_triggers_backfill(harness):
    history = []
    mock_sinceid(harness, history)

    def arrive():
        history.extend([fill(101, trade="1"), fill(102, trade="2")])

    stream = FakeResponse([arrive, fill(102, trade="2")])
    listener = harness["make"]([stream])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    assert harness["sinceid"] == [100, 100]  # connect, then gap at 102
    harness["clock"].advance(5)
    await listener.flush_due()
    assert len(subjects(harness["store"])) == 2


async def test_heartbeat_ahead_of_us_triggers_backfill(harness):
    sinceid = mock_sinceid(harness, [])
    listener = harness["make"]([FakeResponse([heartbeat(100), heartbeat(103)])])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    assert sinceid.call_count == 2


async def test_reconnect_with_backoff_after_stale_or_errors(harness):
    mock_sinceid(harness, [])
    stop = asyncio.Event()

    async def stop_now():
        stop.set()

    responses = [
        FakeResponse([heartbeat(100)], hang=True),  # heartbeats stop -> stale
        httpx.ConnectError("down"),
        FakeResponse([], status_code=503),
        FakeResponse([heartbeat(100), stop_now]),
    ]
    listener = harness["make"](responses)
    listener.config = ListenerConfig(heartbeat_timeout=0.05)
    listener.clock = __import__("time").monotonic
    await asyncio.wait_for(listener.run(stop), 5)
    assert harness["sleeps"] == [1.0, 2.0, 4.0, 1.0]
    assert harness["store"].get_meta("connection_state") == "reconnecting"
    assert harness["store"].get_meta("connection_error") == "StreamClosed"
    headers = harness["http"].headers
    assert all(h["Authorization"] == "Bearer fake-test-token" for h in headers if h)
    url = harness["http"].urls[0][0]
    assert url == "https://stream-fxpractice.oanda.com/v3/accounts/test-account/transactions/stream"


async def test_unknown_cancel_is_described_with_read_only_lookups(harness):
    mock_sinceid(harness, [])
    respx.get(BASE + ACCOUNT + "/orders/77").mock(
        return_value=httpx.Response(
            200, json={"order": {"id": "77", "type": "STOP_LOSS_ORDER", "tradeID": "9"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/trades/9").mock(
        return_value=httpx.Response(200, json={"trade": {"id": "9", "instrument": "USD_JPY"}})
    )
    listener = harness["make"]([FakeResponse([cancel(101, 77, reason="CLIENT_REQUEST")])])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    await listener.flush(listener.grouper.drain())
    (subject,) = subjects(harness["store"])
    assert "USD/JPY stop-loss order 77 for trade 9 cancelled (CLIENT_REQUEST)" in subject
    assert all(call.request.method == "GET" for call in respx.calls)


async def test_event_kind_filter_routes_only_matching(harness):
    store = harness["store"]
    store.remove_subscription(store.list_subscriptions()[0]["id"])
    store.add_subscription("narwy", event_kinds=["stop_loss"])
    mock_sinceid(harness, [fill(101, trade="1"), fill(102, trade="2", reason="STOP_LOSS_ORDER")])
    listener = harness["make"]([FakeResponse([])])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    rows = store.queued_messages()
    assert [(row["bot"], "stop-loss" in row["subject"]) for row in rows] == [("narwy", True)]
    assert store.already_sent([101, 102]) == {101, 102}


async def test_failed_commit_keeps_group_pending_and_checkpoint_below(harness):
    mock_sinceid(harness, [])
    listener = harness["make"]([FakeResponse([fill(101, time="2999-01-01T00:00:00Z")])])
    with pytest.raises(StreamClosed):
        await listener.connect_once()
    store = harness["store"]
    original = store.commit_group

    def broken(*args, **kwargs):
        raise RuntimeError("database is locked")

    store.commit_group = broken
    harness["clock"].advance(5)
    with pytest.raises(RuntimeError):
        await listener.flush_due()
    assert listener.grouper.pending_ids() == {101}
    await listener.process({"id": "102", "type": "DAILY_FINANCING"}, delayed=False)
    assert store.checkpoint == 100
    store.commit_group = original
    await listener.flush_due()
    assert store.queued_count() == 1 and store.checkpoint == 102


async def test_run_listener_end_to_end_delivers_and_stops(tmp_path, monkeypatch):
    import json as jsonlib

    from oanda_mcp.realtime import listener as listener_module

    sent = []

    class FakeDelivery:
        def __init__(self, config):
            pass

        async def send(self, bot, chat, subject, body):
            sent.append((bot, chat, subject))
            return True, None

    monkeypatch.setattr(listener_module, "OrcaDelivery", FakeDelivery)
    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": "100"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/sinceid").mock(
        return_value=httpx.Response(200, json={"transactions": [], "lastTransactionID": "100"})
    )
    lines = [heartbeat(100), fill(101, time="2999-01-01T00:00:00Z"), heartbeat(101)]
    respx.get(
        "https://stream-fxpractice.oanda.com/v3/accounts/test-account/transactions/stream"
    ).mock(
        return_value=httpx.Response(
            200, content="\n".join(jsonlib.dumps(line) for line in lines).encode() + b"\n"
        )
    )
    config = ListenerConfig(db_path=tmp_path / "e2e.sqlite3", group_window=0.05)
    stop = asyncio.Event()
    task = asyncio.create_task(listener_module.run_listener(SETTINGS, config, stop))
    for _ in range(100):
        if sent:
            break
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert sent == [
        (
            "anda",
            "01b34d60-1ebe-4729-ad44-daea7f136783",
            "EUR/USD take-profit filled: 1 unit closed at 1.09009, +0.0040 SGD",
        )
    ]
    store = Store(config.db_path)
    assert store.checkpoint == 101 and store.queued_count() == 0
    assert store.get_meta("connection_state") == "stopped"
    store.close()
    assert all(call.request.method == "GET" for call in respx.calls)
