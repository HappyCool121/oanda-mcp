"""One reproduction per finding in REVIEW-realtime.md (review of 6cb87a9).

Each test encodes the reviewer's failing scenario; see REPORT-realtime.md for which
failed on 6cb87a9 and how.
"""

import asyncio
import json
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import respx

from oanda_mcp import history
from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.realtime import cli
from oanda_mcp.realtime.alerts import PriceAlertWatcher
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.delivery import (
    DeliveryResult,
    OrcaDelivery,
    deliver_due,
    retry_delay,
)
from oanda_mcp.realtime.events import Grouper, classify
from oanda_mcp.realtime.health import check_stale, fx_market_open, listener_status
from oanda_mcp.realtime.listener import (
    ListenerLocked,
    TransactionListener,
    acquire_lock,
    prepare_store,
)
from oanda_mcp.realtime.store import BindingMismatch
from oanda_mcp.realtime.streaming import ReadOnlyClient, StaleStream, StreamError
from oanda_mcp.server import create_server

from .conftest import ACCOUNT, BASE
from .realtime_helpers import (
    FakeClock,
    FakeResponse,
    FakeStreamHTTP,
    cancel,
    fill,
    heartbeat,
    store_at,
)

SETTINGS = Settings(api_token="fake-test-token", account_id="test-account")
CHAT = "01b34d60-1ebe-4729-ad44-daea7f136783"
ROOT = Path(__file__).resolve().parents[1]
LIVE_TIME = "2999-01-01T00:00:00Z"


@pytest.fixture
async def env(tmp_path):
    store = store_at(tmp_path / "f.sqlite3")
    store.seed_default_subscription("anda", CHAT)
    store.set_meta("account_currency", "SGD")
    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()
    state = {"store": store, "rest": rest, "clock": clock, "pages": [], "tmp": tmp_path}

    def make(responses, checkpoint=100, **config):
        store.advance_checkpoint(checkpoint)

        async def sleep(seconds):
            await asyncio.sleep(0)

        listener = TransactionListener(
            ListenerConfig(db_path=tmp_path / "f.sqlite3", **config),
            store,
            rest,
            FakeStreamHTTP(responses),
            clock=clock,
            sleep=sleep,
        )
        listener.highest_seen = store.checkpoint
        return listener

    state["make"] = make
    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": "100"}}
        )
    )
    yield state
    await rest.close()
    store.close()


def history_from(state, rows, last=None):
    """OANDA history as the listener reads it: /summary (watermark), bounded idrange
    pages, and per-ID lookups (404 when absent). `rows` may be changed later."""

    def summary(request):
        ids = [int(r["id"]) for r in rows]
        top = last if last is not None else max([100, *ids])
        return httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": str(top)}}
        )

    def idrange(request):
        lo, hi = int(request.url.params["from"]), int(request.url.params["to"])
        state["pages"].append((lo, hi))
        page = [r for r in rows if lo <= int(r["id"]) <= hi]
        return httpx.Response(200, json={"transactions": page})

    def one(request):
        tx_id = request.url.path.rsplit("/", 1)[-1]
        for row in rows:
            if row["id"] == tx_id:
                return httpx.Response(200, json={"transaction": row})
        return httpx.Response(404, json={})

    respx.get(BASE + ACCOUNT + "/summary").mock(side_effect=summary)
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(side_effect=idrange)
    respx.get(url__regex=BASE + ACCOUNT + r"/transactions/\d+$").mock(side_effect=one)


async def closed(listener):
    with pytest.raises(StreamError):
        await listener.connect_once()


# ------------------------------------------------------------------------------- P1-1
async def test_p1_1_crash_during_cancel_lookup_never_loses_the_cancel(env):
    """A lone cancel waits on a broker lookup while a later ignored transaction arrives.
    The checkpoint must not pass the cancel; a crash there must replay it."""
    store = env["store"]
    lookup_started = asyncio.Event()
    release = asyncio.Event()

    async def slow_lookup(request):
        lookup_started.set()
        await release.wait()
        return httpx.Response(200, json={"order": {"id": "77", "type": "LIMIT_ORDER"}})

    respx.get(BASE + ACCOUNT + "/orders/77").mock(side_effect=slow_lookup)
    history_from(env, [], last=100)
    stream = FakeResponse(
        [
            cancel(101, 77, reason="CLIENT_REQUEST", time=LIVE_TIME),
            heartbeat(101),
            {"id": "102", "type": "DAILY_FINANCING", "time": LIVE_TIME},
            heartbeat(102),
        ],
        hang=True,
    )
    listener = env["make"]([stream], group_window=0.0)
    task = asyncio.create_task(listener.connect_once())
    await asyncio.wait_for(lookup_started.wait(), 2)
    for _ in range(20):
        await asyncio.sleep(0)  # give any other task every chance to move the checkpoint
    assert store.checkpoint == 100, "checkpoint moved past an unrecorded cancel"
    task.cancel()  # crash while the lookup is in flight
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.checkpoint == 100 and store.queued_count() == 0

    # Restart: replay from the checkpoint delivers the cancel.
    release.set()
    respx.get(BASE + ACCOUNT + "/orders/77").mock(
        return_value=httpx.Response(200, json={"order": {"id": "77", "type": "LIMIT_ORDER"}})
    )
    rows = [cancel(101, 77, reason="CLIENT_REQUEST"), {"id": "102", "type": "DAILY_FINANCING"}]
    history_from(env, rows)
    restarted = env["make"]([FakeResponse([])], group_window=0.0)
    await closed(restarted)
    await restarted.flush_ready()
    (message,) = store.queued_messages()
    assert "order 77 cancelled (CLIENT_REQUEST)" in message["subject"]
    assert store.checkpoint == 102


# ------------------------------------------------------------------------------- P1-2
async def test_p1_2_unresolved_gap_is_never_skipped(env):
    """Stream delivers 102 first; sinceid lags (empty page, lastTransactionID=102).
    102 must wait, and 101 must still be processed when it shows up."""
    store = env["store"]
    history_from(env, [], last=100)  # OANDA's history lags the stream
    stream = FakeResponse(
        [fill(102, trade="2", time=LIVE_TIME), heartbeat(102), fill(101, trade="1", time=LIVE_TIME)]
    )
    listener = env["make"]([stream])
    await closed(listener)
    assert listener.highest_seen == 102
    env["clock"].advance(5)
    await listener.flush_ready()
    subjects = [m["subject"] for m in store.queued_messages()]
    fills = [s for s in subjects if "filled" in s]
    assert len(fills) == 2  # both 101 and 102 were forwarded, in order
    assert any("missing" in s for s in subjects)  # the temporary gap was reported
    assert store.checkpoint == 102


async def test_p1_2_gap_is_held_while_oanda_serves_nothing(env):
    """Round 2 replaced automatic skipping: see tests/test_review_findings_2.py."""
    store = env["store"]
    history_from(env, [], last=102)
    listener = env["make"]([FakeResponse([fill(102, trade="2", time=LIVE_TIME), heartbeat(102)])])
    await closed(listener)
    assert listener.highest_seen == 100 and store.checkpoint == 100
    assert 102 in listener.buffer
    assert store.open_gap()["from_id"] == 101


# ------------------------------------------------------------------------------- P1-3
async def test_p1_3_blocked_recipient_cannot_starve_a_healthy_one(tmp_path):
    store = store_at(tmp_path / "q.sqlite3")
    for i in range(200):
        store.commit_group([], [("broken", None)], f"b{i}", "b", None, "evt")
    store.commit_group([], [("healthy", None)], "h", "b", None, "evt")
    attempts = []

    class Fake:
        async def send(self, bot, chat, subject, body):
            attempts.append(bot)
            if bot == "healthy":
                return DeliveryResult(True, message_id="m")
            return DeliveryResult(False, "down")

    await deliver_due(store, Fake(), now=1000)
    assert attempts.count("healthy") == 1 and attempts.count("broken") == 1
    assert store.queued_count() == 200
    store.close()


async def test_p1_3_full_outbox_stops_the_checkpoint_and_replays_later(env):
    store = env["store"]
    store.set_capacity(2)
    store.commit_group([], [("other", None)], "x1", "b", None, "evt")
    store.commit_group([], [("other", None)], "x2", "b", None, "evt")
    rows = [fill(101, trade="1"), fill(102, trade="2")]
    history_from(env, rows)
    listener = env["make"]([FakeResponse([heartbeat(102)])])
    await closed(listener)
    assert store.checkpoint == 100 and listener.highest_seen == 100
    status = listener_status(store)
    assert status["backpressure_since"] and status["queued_messages"] == 2
    assert status["backlog_by_recipient"][0]["bot"] == "other"

    for message in store.queued_messages():  # delivery catches up
        store.delivered(message["id"])
    store.set_capacity(10)
    resumed = env["make"]([FakeResponse([])])
    await closed(resumed)
    env["clock"].advance(5)
    await resumed.flush_ready()
    assert store.queued_count() == 2 and store.checkpoint == 102
    assert listener_status(store)["backpressure_since"] is None


def test_p1_3_dedupe_table_is_bounded(tmp_path):
    store = store_at(tmp_path / "d.sqlite3")
    for i in range(1, 1001):
        store.commit_group([i], [], "s", "b", i, "evt")
    assert store.sent_count() == 0
    store.close()


async def test_p1_3_price_alert_is_stored_even_when_the_outbox_is_full(tmp_path):
    store = store_at(tmp_path / "a.sqlite3")
    store.seed_default_subscription("anda", CHAT)
    store.set_capacity(1)
    store.commit_group([], [("anda", CHAT)], "filler", "b", None, "evt")
    store.add_alert("EUR_USD", "above", "1.1")
    watcher = PriceAlertWatcher(ListenerConfig(), store, None, None)
    watcher.refresh()
    fired = watcher.on_price(
        {"instrument": "EUR_USD", "bids": [{"price": "1.2"}], "asks": [{"price": "1.2"}]}
    )
    assert len(fired) == 1 and store.queued_count() == 2  # over capacity, never lost
    store.close()


# ------------------------------------------------------------------------------- P2-1
@pytest.mark.parametrize(
    "code,out,ambiguous",
    [
        (0, "", True),  # blank output used to count as success
        (0, "not json", True),
        (0, json.dumps({"ok": True}), True),  # no message id
        (0, json.dumps({"ok": True, "result": {}}), True),
        (124, "", True),  # timeout: Orca may have accepted it
        (1, json.dumps({"ok": False, "error": {"code": "runtime_unavailable"}}), False),
    ],
)
async def test_p2_1_only_a_valid_receipt_counts_as_delivered(code, out, ambiguous):
    async def runner(command):
        return code, out, ""

    result = await OrcaDelivery(ListenerConfig(), runner).send("anda", None, "s", "b")
    assert result.ok is False and result.ambiguous is ambiguous


async def test_p2_1_ambiguous_outcome_is_kept_counted_and_messages_carry_event_ids(tmp_path):
    store = store_at(tmp_path / "r.sqlite3")
    store.commit_group([101], [("anda", None)], "s", "b", None, "oanda-tx-101")

    class Fake:
        async def send(self, *args):
            return DeliveryResult(False, "timed out", ambiguous=True)

    result = await deliver_due(store, Fake(), now=1)
    assert result["ambiguous"] == 1
    (row,) = store.queued_messages()
    assert row["ambiguous"] == 1 and row["event_id"] == "oanda-tx-101"
    assert store.backlog()[0]["ambiguous"] == 1
    assert row["body"].startswith("event-id: oanda-tx-101\n")
    store.close()
    grouper = Grouper(2.0, FakeClock())
    grouper.add(classify(fill(101)))
    assert grouper.drain()[0].event_id == "oanda-tx-101"


# ------------------------------------------------------------------------------- P2-2
def test_p2_2_backoff_never_overflows():
    assert retry_delay(1025) == 300
    assert retry_delay(10**9) == 300


async def test_p2_2_retry_is_scheduled_from_the_failure_time(tmp_path):
    store = store_at(tmp_path / "t.sqlite3")
    store.commit_group([], [("anda", None)], "s", "b", None, "evt")
    clock = FakeClock(start=1000)

    class Slow:
        async def send(self, *args):
            clock.advance(30)  # a 30-second failed send
            return DeliveryResult(False, "timeout", ambiguous=True)

    await deliver_due(store, Slow(), clock=clock)
    assert store.queued_messages()[0]["next_attempt_at"] == 1035
    store.close()


# ------------------------------------------------------------------------------- P2-3
def test_p2_3_shared_batch_with_disjoint_trades_stays_separate():
    grouper = Grouper(2.0, FakeClock())
    grouper.add(classify(fill(101, trade="1", batch=100)))
    grouper.add(classify(fill(102, trade="2", batch=100)))
    assert len(grouper.groups) == 2


def test_p2_3_same_trade_far_apart_in_broker_time_stays_separate():
    grouper = Grouper(2.0, FakeClock())  # replay: processed in the same local instant
    grouper.add(classify(fill(101, trade="1", time="2026-01-01T10:00:00Z")))
    grouper.add(classify(fill(150, trade="1", batch=150, time="2026-01-01T11:00:00Z")))
    assert len(grouper.groups) == 2


async def test_p2_3_replayed_fill_and_streamed_linked_cancel_are_one_message(env):
    store = env["store"]
    history_from(env, [fill(101, batch=101)], last=101)
    from .realtime_helpers import stop_loss_order

    listener = env["make"]([FakeResponse([cancel(102, 90, batch=101), heartbeat(102)])])
    listener.orders.learn(stop_loss_order(90, trade="42"))
    await closed(listener)
    env["clock"].advance(5)
    await listener.flush_ready()
    (message,) = store.queued_messages()
    assert "(+1 related)" in message["subject"]


# ------------------------------------------------------------------------------- P2-4
async def test_p2_4_watchdog_fires_even_while_replay_is_stuck(env):
    hang = asyncio.Event()

    async def stuck(request):
        await hang.wait()
        return httpx.Response(200, json={"account": {"lastTransactionID": "100"}})

    respx.get(BASE + ACCOUNT + "/summary").mock(side_effect=stuck)
    listener = env["make"]([FakeResponse([heartbeat(100)], hang=True)], heartbeat_timeout=0.1)
    listener.clock = __import__("time").monotonic
    with pytest.raises(StaleStream):
        await asyncio.wait_for(listener.connect_once(), 2)
    hang.set()


async def test_p2_4_heartbeat_freshness_uses_oanda_time(env):
    store = env["store"]
    history_from(env, [], last=100)
    old = {"type": "HEARTBEAT", "lastTransactionID": "100", "time": "2026-01-01T09:00:00Z"}
    listener = env["make"]([FakeResponse([old])])
    await closed(listener)
    assert store.get_meta("last_heartbeat_at") == "2026-01-01T09:00:00Z"
    now = datetime(2026, 1, 7, 15, 0, tzinfo=UTC)
    assert listener_status(store, now)["needs_attention"] is True


# ------------------------------------------------------------------------------- P2-5
def test_p2_5_expired_alert_cannot_fire_from_a_stale_cache(tmp_path):
    store = store_at(tmp_path / "e.sqlite3")
    store.seed_default_subscription("anda", CHAT)
    alert = store.add_alert(
        "EUR_USD", "above", "1.1", expires_at=datetime.now(UTC) + timedelta(hours=1)
    )
    watcher = PriceAlertWatcher(ListenerConfig(), store, None, None)
    watcher.refresh()  # cached while still active
    past_ms = int((datetime.now(UTC) - timedelta(seconds=1)).timestamp() * 1000)
    store.db.execute("UPDATE alerts SET expires_ms = ? WHERE id = ?", (past_ms, alert["id"]))
    fired = watcher.on_price(
        {"instrument": "EUR_USD", "bids": [{"price": "1.2"}], "asks": [{"price": "1.2"}]}
    )
    assert fired == [] and store.queued_count() == 0
    store.close()


# ------------------------------------------------------------------------------- P2-6
@pytest.mark.parametrize("note", ["bad\x00note", "esc\x1b[31mred", "bell\x07"])
def test_p2_6_control_characters_in_notes_are_rejected(tmp_path, note):
    store = store_at(tmp_path / "n.sqlite3")
    with pytest.raises(ValueError, match="control characters"):
        store.add_alert("EUR_USD", "above", "1.1", note=note)
    store.close()


async def test_p2_6_note_never_reaches_argv_and_bad_rows_do_not_block_others(tmp_path):
    store = store_at(tmp_path / "m.sqlite3")
    store.commit_group([], [("broken", None)], "nul\x00subject", "b", None, "evt")
    store.commit_group([], [("healthy", None)], "fine", "b", None, "evt")

    class Fake:
        async def send(self, bot, chat, subject, body):
            if bot == "broken":
                raise ValueError("embedded null byte")
            return DeliveryResult(True, message_id="m")

    result = await deliver_due(store, Fake(), now=1)
    assert result["sent"] == 1 and result["failed"] == 1
    assert [row["bot"] for row in store.queued_messages()] == ["broken"]
    # The real sender strips control characters from the subject before exec.
    config = ListenerConfig(orca_cli="/nonexistent/orca-for-tests")
    outcome = await OrcaDelivery(config).send("anda", None, "nul\x00subject", "b")
    assert outcome.ok is False and "cannot run orca CLI" in outcome.error
    store.close()


# ------------------------------------------------------------------------------- P2-7
def test_p2_7_database_is_bound_to_environment_and_account(tmp_path):
    path = tmp_path / "b.sqlite3"
    store = store_at(path, binding=("practice", "account-a"))
    assert "account-a" not in store.binding  # only a hash is stored
    store.close()
    store_at(path, binding=("practice", "account-a")).close()  # same binding is fine
    with pytest.raises(BindingMismatch):
        store_at(path, binding=("practice", "account-b"))
    with pytest.raises(BindingMismatch):
        store_at(path, binding=("live", "account-a"))


def test_p2_7_only_one_listener_per_database(tmp_path):
    path = tmp_path / "one.sqlite3"
    first = acquire_lock(path)
    with pytest.raises(ListenerLocked):
        acquire_lock(path)
    first.close()
    acquire_lock(path).close()


async def test_p2_7_mcp_alert_creation_rejects_another_account_or_live(broker, tmp_path):
    path = tmp_path / "bind.sqlite3"
    store_at(path, binding=("practice", "another-account")).close()
    app = create_server(broker.service.client.settings, store_path=path)
    args = {"instrument": "EUR_USD", "direction": "above", "price": "1.2"}
    with pytest.raises(Exception, match="different OANDA environment or account"):
        await app.call_tool("set_price_alert", args)
    live = Settings(api_token="fake-test-token", account_id="test-account", environment="live")
    live_app = create_server(live, store_path=tmp_path / "live.sqlite3")
    with pytest.raises(Exception, match="practice-only"):
        await live_app.call_tool("set_price_alert", args)


# ------------------------------------------------------------------------------- P2-8
def test_p2_8_status_first_does_not_seed_the_hardcoded_chat(tmp_path, monkeypatch, capsys):
    path = tmp_path / "s.sqlite3"
    monkeypatch.setenv("OANDA_LISTENER_DB", str(path))
    with pytest.raises(SystemExit):
        cli.main(["status"])
    capsys.readouterr()
    assert not path.exists()  # readers never create (or seed) a database
    config = ListenerConfig(db_path=path, default_bot="narwy", default_chat="chat-123")
    store = prepare_store(SETTINGS, config)
    assert [(s["bot"], s["chat_id"]) for s in store.list_subscriptions()] == [("narwy", "chat-123")]
    store.close()


# ------------------------------------------------------------------------------- P3-1
@pytest.mark.parametrize(
    "when,expected",
    [
        (datetime(2026, 1, 11, 22, 2, tzinfo=UTC), False),  # Sun 17:02 NY: not yet open
        (datetime(2026, 1, 9, 21, 59, 30, tzinfo=UTC), False),  # Fri 16:59:30 NY: closed
        (datetime(2026, 1, 6, 22, 1, tzinfo=UTC), False),  # Tue 17:01 NY: daily break
    ],
)
def test_p3_1_exact_oanda_hours(when, expected):
    assert fx_market_open(when) is expected


def test_p3_1_two_concurrent_checks_report_an_outage_once(tmp_path):
    path = tmp_path / "c.sqlite3"
    first, second = store_at(path), store_at(path)
    stamp = "2026-01-07T14:00:00Z"
    first.set_meta("last_heartbeat_at", stamp)
    now = datetime(2026, 1, 7, 15, 0, tzinfo=UTC)
    codes = [check_stale(first, now)[0], check_stale(second, now)[0]]
    assert sorted(codes) == [0, 1]
    assert first.claim_incident("heartbeat", stamp) is False
    assert second.claim_incident("heartbeat", stamp) is False
    first.close()
    second.close()


# ------------------------------------------------------------------------------- P3-2
@pytest.mark.parametrize(
    "destination",
    [
        "/tmp/oanda-elsewhere",
        "{home}/.config/oanda-mcp",
        "{home}/.local/share/../x",
        "{home}/.local/share/",
    ],
)
def test_p3_2_install_destination_is_limited(tmp_path, destination):
    sha = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    target = destination.format(home=tmp_path)
    result = subprocess.run(
        ["/bin/sh", str(ROOT / "deploy" / "install.sh"), sha],
        capture_output=True,
        text=True,
        env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin", "OANDA_MCP_HOME": target},
    )
    assert result.returncode == 64, result.stderr
    assert not Path(target.replace("..", "_")).exists() or target.endswith("share/")


def test_p3_2_caches_stay_inside_and_go_live_creates_launchagents():
    script = (ROOT / "deploy" / "install.sh").read_text()
    for variable in ("UV_CACHE_DIR", "PIP_CACHE_DIR", "UV_PYTHON_INSTALL_DIR"):
        assert f'export {variable}="$home_dir/' in script
    report = (ROOT / "REPORT-realtime.md").read_text()
    assert "mkdir -p ~/Library/LaunchAgents" in report


# ------------------------------------------------------------------------------- P3-3
async def test_p3_3_limited_history_returns_a_safe_cursor():
    client = OANDAClient(SETTINGS)
    rows = [{"id": str(i), "type": "ORDER_FILL"} for i in range(5, 10)]
    respx.get(BASE + ACCOUNT + "/transactions/sinceid").mock(
        return_value=httpx.Response(200, json={"transactions": rows, "lastTransactionID": "9"})
    )
    result = await history.get_transactions(client, since_id="4", limit=2)
    assert [row["id"] for row in result["transactions"]] == ["5", "6"]
    assert result["next_since_id"] == "6"  # continuing from "9" would skip 7-9
    assert result["broker_last_transaction_id"] == "9"
    assert "last_transaction_id" not in result
    await client.close()
