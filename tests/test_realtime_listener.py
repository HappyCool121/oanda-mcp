import asyncio

import httpx
import pytest
import respx

from oanda_mcp.config import Settings
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.listener import TransactionListener
from oanda_mcp.realtime.streaming import (
    Backoff,
    ReadOnlyClient,
    StaleStream,
    StreamClosed,
    StreamError,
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
    store_at,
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
DEFAULT_CHAT = "01b34d60-1ebe-4729-ad44-daea7f136783"


@pytest.fixture
async def harness(tmp_path):
    store = store_at(tmp_path / "l.sqlite3")
    store.seed_default_subscription("anda", DEFAULT_CHAT)
    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()
    state = {"sleeps": [], "replays": [], "pages": []}

    def make(responses, checkpoint=100, **config):
        if checkpoint is not None:
            store.advance_checkpoint(checkpoint)
        store.set_meta("account_currency", "SGD")
        http = FakeStreamHTTP(responses)

        async def sleep(seconds):
            state["sleeps"].append(seconds)

        listener = TransactionListener(
            ListenerConfig(db_path=tmp_path / "l.sqlite3", **config),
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
    respx.get(BASE + ACCOUNT + "/openTrades").mock(
        return_value=httpx.Response(200, json={"trades": []})
    )
    yield state
    await rest.close()
    store.close()


def mock_sinceid(state, transactions, page_size=None, last="auto"):
    """OANDA history as the listener reads it: /summary for the watermark, bounded
    /transactions/idrange pages, and per-ID lookups (404 when absent)."""

    def summary(request):
        state["replays"].append(len(state["pages"]))
        ids = [int(t["id"]) for t in transactions] or [0]
        last_id = last if last != "auto" else max([100, *ids])
        return httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": str(last_id)}}
        )

    def idrange(request):
        lo, hi = int(request.url.params["from"]), int(request.url.params["to"])
        state["pages"].append((lo, hi))
        rows = [t for t in transactions if lo <= int(t["id"]) <= hi]
        return httpx.Response(200, json={"transactions": rows})

    def one(request):
        tx_id = request.url.path.rsplit("/", 1)[-1]
        for tx in transactions:
            if tx["id"] == tx_id:
                return httpx.Response(200, json={"transaction": tx})
        return httpx.Response(404, json={})

    respx.get(BASE + ACCOUNT + "/summary").mock(side_effect=summary)
    respx.get(BASE + ACCOUNT + "/openTrades").mock(
        return_value=httpx.Response(200, json={"trades": []})
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(side_effect=idrange)
    respx.get(url__regex=BASE + ACCOUNT + r"/transactions/\d+$").mock(side_effect=one)
    return state["replays"]


def subjects(store):
    return [row["subject"] for row in store.queued_messages()]


async def run_until_closed(listener):
    with pytest.raises(StreamError):
        await listener.connect_once()


async def settle(harness, listener, seconds=5):
    harness["clock"].advance(seconds)
    await listener.flush_ready()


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
    mock_sinceid(harness, history)
    listener = harness["make"]([FakeResponse([heartbeat(105)])], replay_page=2)
    await run_until_closed(listener)
    assert harness["pages"][:3] == [(101, 102), (103, 104), (105, 105)]
    store = harness["store"]
    assert store.checkpoint == 102  # held below the groups still inside their window
    await settle(harness, listener)
    assert subjects(store) == [
        "[delayed] EUR/USD take-profit filled: 1 unit closed at 1.09009, +0.0040 SGD (+1 related)",
        "[delayed] EUR/USD stop-loss filled: 1 unit closed at 1.09009, -0.5 SGD",
    ]
    assert store.checkpoint == 105
    assert store.get_meta("connection_state") == "connected"
    assert store.get_meta("last_heartbeat_at") == "2026-01-01T10:00Z"  # OANDA's own time
    assert all(call.request.method == "GET" for call in respx.calls)


async def test_stream_repeats_and_backfilled_ids_are_skipped(harness):
    mock_sinceid(harness, [fill(101)])
    stream = FakeResponse([fill(101), fill(101), heartbeat(101)])
    listener = harness["make"]([stream])
    await run_until_closed(listener)
    await settle(harness, listener)
    assert len(harness["store"].queued_messages()) == 1


async def test_sent_ids_survive_a_restart(harness):
    store = harness["store"]
    store.commit_group(
        [101], [("anda", "c")], "already", "b", None, "evt"
    )  # crashed before checkpoint
    mock_sinceid(harness, [fill(101), fill(102, trade="7")])
    listener = harness["make"]([FakeResponse([])])
    await run_until_closed(listener)
    await settle(harness, listener)
    assert len(subjects(store)) == 2  # "already" plus 102; 101 not sent twice
    assert store.checkpoint == 102


async def test_live_events_group_then_flush_after_window(harness):
    mock_sinceid(harness, [])
    clock = harness["clock"]

    async def tick():
        clock.advance(1)

    t = "2999-01-01T00:00:00Z"
    stream = FakeResponse(
        [
            heartbeat(100),
            stop_loss_order(101),
            fill(102, batch=102, time=t),
            tick,
            cancel(103, 101, batch=102, time=t),
            {"id": "104", "type": "DAILY_FINANCING"},
        ]
    )
    listener = harness["make"]([stream])
    await run_until_closed(listener)
    store = harness["store"]
    assert store.queued_count() == 0
    assert store.checkpoint == 101  # held below the pending group
    await settle(harness, listener, 2)
    (subject,) = subjects(store)
    assert not subject.startswith("[delayed]") and subject.endswith("(+1 related)")
    assert store.checkpoint == 104


async def test_gap_in_stream_triggers_replay(harness):
    history = []
    mock_sinceid(harness, history)

    async def arrive():
        # Rows reach OANDA's history only after the connect-time replay ran.
        while not harness["replays"]:
            await asyncio.sleep(0.001)
        history.extend([fill(101, trade="1"), fill(102, trade="2")])

    stream = FakeResponse([arrive, fill(102, trade="2")])
    listener = harness["make"]([stream])
    await run_until_closed(listener)
    assert len(harness["replays"]) >= 2  # connect, then again for the gap at 102
    await settle(harness, listener)
    assert len(subjects(harness["store"])) == 2


async def test_heartbeat_ahead_of_us_triggers_replay(harness):
    replays = mock_sinceid(harness, [])
    listener = harness["make"]([FakeResponse([heartbeat(100), heartbeat(103)])])
    await run_until_closed(listener)
    assert len(replays) == 2
    assert harness["store"].open_gap()["from_id"] == 101  # OANDA served nothing: held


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
    listener = harness["make"](responses, heartbeat_timeout=0.05)
    listener.clock = __import__("time").monotonic
    await asyncio.wait_for(listener.run(stop), 5)
    assert harness["sleeps"] == [1.0, 2.0, 4.0, 1.0]
    assert harness["store"].get_meta("connection_state") == "reconnecting"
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
    await run_until_closed(listener)
    await settle(harness, listener)
    (subject,) = subjects(harness["store"])
    assert "USD/JPY stop-loss order 77 for trade 9 cancelled (CLIENT_REQUEST)" in subject
    assert all(call.request.method == "GET" for call in respx.calls)


async def test_event_kind_filter_routes_only_matching(harness):
    store = harness["store"]
    store.remove_subscription(store.list_subscriptions()[0]["id"])
    store.add_subscription("narwy", event_kinds=["stop_loss"])
    mock_sinceid(harness, [fill(101, trade="1"), fill(102, trade="2", reason="STOP_LOSS_ORDER")])
    listener = harness["make"]([FakeResponse([])])
    await run_until_closed(listener)
    await settle(harness, listener)
    rows = store.queued_messages()
    assert [(row["bot"], "stop-loss" in row["subject"]) for row in rows] == [("narwy", True)]
    assert store.checkpoint == 102


async def test_run_listener_end_to_end_delivers_and_stops(tmp_path, monkeypatch):
    import json as jsonlib

    from oanda_mcp.realtime import listener as listener_module

    sent = []

    class FakeDelivery:
        def __init__(self, config):
            pass

        async def send(self, bot, chat, subject, body):
            from oanda_mcp.realtime.delivery import DeliveryResult

            sent.append((bot, chat, subject))
            return DeliveryResult(True, message_id="m1")

    monkeypatch.setattr(listener_module, "OrcaDelivery", FakeDelivery)
    live_fill = fill(101, time="2999-01-01T00:00:00Z")
    state = {"replays": [], "pages": []}
    # Startup sees 100; afterwards OANDA's history also serves 101 (as it really would).
    mock_sinceid(state, [live_fill])
    respx.get(BASE + ACCOUNT + "/summary").mock(
        side_effect=[
            httpx.Response(200, json={"account": {"currency": "SGD", "lastTransactionID": "100"}})
            for _ in range(2)  # initialize, then the first replay pass
        ]
        + [
            *[
                httpx.Response(
                    200, json={"account": {"currency": "SGD", "lastTransactionID": "101"}}
                )
                for _ in range(50)
            ],
        ]
    )
    lines = [heartbeat(100), live_fill, heartbeat(101)]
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
            DEFAULT_CHAT,
            "EUR/USD take-profit filled: 1 unit closed at 1.09009, +0.0040 SGD",
        )
    ]
    store = store_at(config.db_path)
    assert store.checkpoint == 101 and store.queued_count() == 0
    assert store.get_meta("connection_state") == "stopped"
    assert store.binding and store.binding.startswith("practice:")
    store.close()
    assert all(call.request.method == "GET" for call in respx.calls)
