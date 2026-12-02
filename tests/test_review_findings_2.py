"""Reproductions for REVIEW-realtime-2.md (second review of 6cb87a9..8a290f7).

Imports of new API live inside each test, so every test fails on its own on the
pre-fix code (8a290f7) instead of the whole module failing to import.
"""

import asyncio
import json
import sqlite3
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import respx

from oanda_mcp.config import Settings

from .conftest import ACCOUNT, BASE
from .realtime_helpers import FakeClock, FakeResponse, FakeStreamHTTP, cancel, fill

SETTINGS = Settings(api_token="fake-test-token", account_id="test-account")
BINDING = ("practice", "test-account")
CHAT = "01b34d60-1ebe-4729-ad44-daea7f136783"
ROOT = Path(__file__).resolve().parents[1]
LIVE = "2999-01-01T00:00:00Z"


def new_store(path, **kwargs):
    from oanda_mcp.realtime.store import Store

    return Store(path, binding=BINDING, create=True, **kwargs)


@pytest.fixture
async def env(tmp_path):
    from oanda_mcp.realtime.config import ListenerConfig
    from oanda_mcp.realtime.listener import TransactionListener
    from oanda_mcp.realtime.streaming import ReadOnlyClient

    store = new_store(tmp_path / "r2.sqlite3")
    store.seed_default_subscription("anda", CHAT)
    store.set_meta("account_currency", "SGD")
    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    def make(responses, checkpoint=100, **config):
        store.advance_checkpoint(checkpoint)

        async def sleep(seconds):
            await asyncio.sleep(0)

        return TransactionListener(
            ListenerConfig(db_path=tmp_path / "r2.sqlite3", **config),
            store,
            rest,
            FakeStreamHTTP(responses),
            clock=clock,
            sleep=sleep,
        )

    yield {"store": store, "clock": clock, "make": make, "tmp": tmp_path}
    await rest.close()
    store.close()


def summary(last):
    return respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "SGD", "lastTransactionID": str(last)}}
        )
    )


def idrange_from(rows, fail=None):
    """Serve rows by id range; `fail(from, to)` may return an error response."""
    calls = []

    def handler(request):
        lo, hi = int(request.url.params["from"]), int(request.url.params["to"])
        calls.append((lo, hi))
        if fail and (response := fail(lo, hi)) is not None:
            return response
        page = [r for r in rows if lo <= int(r["id"]) <= hi]
        return httpx.Response(200, json={"transactions": page})

    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(side_effect=handler)
    return calls


def per_id(rows):
    def handler(request):
        tx_id = request.url.path.rsplit("/", 1)[-1]
        for row in rows:
            if row["id"] == tx_id:
                return httpx.Response(200, json={"transaction": row})
        return httpx.Response(404, json={})

    respx.get(url__regex=BASE + ACCOUNT + r"/transactions/\d+$").mock(side_effect=handler)


async def run_closed(listener):
    from oanda_mcp.realtime.streaming import StreamError

    with pytest.raises(StreamError):
        await listener.connect_once()


# --------------------------------------------------- new P1-1: failed replay page
async def test_new_p1_1_failed_replay_page_keeps_good_pages_and_holds_the_rest(env):
    store = env["store"]
    store.remove_subscription(store.list_subscriptions()[0]["id"])
    store.add_subscription("filler", event_kinds=["fill"])  # filtered: no "listener" kind
    summary(103)
    calls = idrange_from(
        [fill(101, trade="1"), fill(103, trade="3")],
        fail=lambda lo, hi: httpx.Response(416) if lo == 102 else None,
    )
    per_id([])
    listener = env["make"]([FakeResponse([fill(103, trade="3", time=LIVE)])], replay_page=1)
    await run_closed(listener)
    env["clock"].advance(5)
    await listener.flush_ready()
    assert store.checkpoint == 101, "checkpoint must hold before the failed subrange"
    gap = store.open_gap()
    assert (gap["from_id"], gap["to_id"]) == (102, 102)
    subjects = [m["subject"] for m in store.queued_messages()]
    assert any("take-profit" in s for s in subjects)  # page 101 was committed
    assert any("gap" in s.lower() for s in subjects), "incident must reach filtered subscribers"
    assert (102, 102) in calls


# ------------------------------------------------ gap judgment / original P1-2
async def test_gap_is_never_skipped_automatically(env):
    store = env["store"]
    summary(102)
    idrange_from([fill(102, trade="2")])  # 101 never served
    per_id([])  # and a per-ID lookup says 404
    listener = env["make"]([FakeResponse([]) for _ in range(5)])
    for _ in range(5):
        env["clock"].advance(600)
        await run_closed(listener)
    assert store.checkpoint == 100
    assert store.open_gap()["from_id"] == 101


async def test_operator_skip_gap_command_moves_past_it(env, monkeypatch, capsys):
    from oanda_mcp.realtime import cli

    store = env["store"]
    summary(102)
    idrange_from([fill(102, trade="2")])
    per_id([])
    listener = env["make"]([FakeResponse([]), FakeResponse([])])
    await run_closed(listener)
    assert store.open_gap()["from_id"] == 101
    monkeypatch.setenv("OANDA_LISTENER_DB", str(env["tmp"] / "r2.sqlite3"))
    with pytest.raises(SystemExit) as code:
        cli.main(["skip-gap", "--from", "101", "--to", "101"])
    assert code.value.code == 0
    await run_closed(listener)
    env["clock"].advance(5)
    await listener.flush_ready()
    assert store.checkpoint == 102 and store.open_gap() is None
    assert store.get_meta("last_skipped_range").startswith("101-101")


async def test_per_id_lookup_recovers_a_row_missing_from_idrange(env):
    store = env["store"]
    summary(102)
    idrange_from([fill(102, trade="2")])
    per_id([fill(101, trade="1")])
    listener = env["make"]([FakeResponse([])])
    await run_closed(listener)
    env["clock"].advance(5)
    await listener.flush_ready()
    assert store.checkpoint == 102 and store.open_gap() is None


# ------------------------------------------------ new P1-2: fan-out vs capacity
def test_new_p1_2_subscription_beyond_capacity_is_refused(tmp_path):
    from oanda_mcp.realtime.store import CapacityError

    store = new_store(tmp_path / "c.sqlite3")
    store.set_capacity(10)
    for i in range(10):
        store.add_subscription(f"bot{i}")
    with pytest.raises(CapacityError):
        store.add_subscription("bot10")
    store.close()


def test_new_p1_2_listener_refuses_cap_below_subscriptions(tmp_path):
    from oanda_mcp.realtime.config import ListenerConfig
    from oanda_mcp.realtime.listener import prepare_store
    from oanda_mcp.realtime.store import CapacityError

    path = tmp_path / "cap.sqlite3"
    store = new_store(path)
    for i in range(12):
        store.add_subscription(f"bot{i}")
    store.close()
    with pytest.raises(CapacityError):
        prepare_store(SETTINGS, ListenerConfig(db_path=path, max_outbox=10)).close()


def test_p1_3_active_price_alerts_are_admission_limited(tmp_path):
    from oanda_mcp.realtime.store import MAX_ACTIVE_ALERTS, CapacityError

    store = new_store(tmp_path / "al.sqlite3")
    for _ in range(MAX_ACTIVE_ALERTS):
        store.add_alert("EUR_USD", "above", "2")
    with pytest.raises(CapacityError):
        store.add_alert("EUR_USD", "above", "2")
    store.close()


# ------------------------------------------------ new P2-1: bounded staging
async def test_new_p2_1_stream_staging_overflow_reconnects_from_cursor(env):
    from oanda_mcp.realtime.streaming import StreamOverflow

    store = env["store"]
    summary(100)
    idrange_from([])
    hang = asyncio.Event()

    async def slow_summary(request):
        await hang.wait()
        return httpx.Response(200, json={"account": {"lastTransactionID": "100"}})

    respx.get(BASE + ACCOUNT + "/summary").mock(side_effect=slow_summary)
    rows = [fill(i, trade=str(i), time=LIVE) for i in range(101, 140)]
    listener = env["make"]([FakeResponse(rows, hang=True)], staging_limit=10)
    with pytest.raises(StreamOverflow):
        await asyncio.wait_for(listener.connect_once(), 2)
    hang.set()
    assert store.checkpoint == 100


async def test_new_p2_1_replay_uses_bounded_pages_below_a_fixed_watermark(env):
    summary(130)
    calls = idrange_from([{"id": str(i), "type": "DAILY_FINANCING"} for i in range(101, 131)])
    listener = env["make"]([FakeResponse([])], replay_page=10)
    await run_closed(listener)
    assert calls[:3] == [(101, 110), (111, 120), (121, 130)]
    assert env["store"].checkpoint == 130


# ------------------------------------------------ new P2-2: precheck covers stalls
def test_new_p2_2_check_stale_raises_each_stall_once(tmp_path):
    from oanda_mcp.realtime.health import check_stale

    store = new_store(tmp_path / "h.sqlite3")
    now = datetime(2026, 1, 7, 15, 0, tzinfo=UTC)  # Wednesday, market open
    store.set_meta("last_heartbeat_at", (now - timedelta(seconds=5)).isoformat())
    assert check_stale(store, now)[0] == 1  # healthy

    store.open_gap_range(101, 105, "missing")
    code, message = check_stale(store, now)
    assert code == 0 and "gap" in message
    assert check_stale(store, now)[0] == 1  # once per outage

    def ms(when):
        return int(when.timestamp() * 1000)

    store.commit_group([], [("anda", None)], "s", "b", None, "e1")
    store.db.execute("UPDATE outbox SET created_ms = ?", (ms(now),))
    store.advance_checkpoint(100)
    store.set_meta("checkpoint_ms", ms(now))
    later = now + timedelta(minutes=30)
    store.set_meta("last_heartbeat_at", (later - timedelta(seconds=5)).isoformat())
    code, message = check_stale(store, later)
    assert code == 0 and "backlog" in message.lower()

    store.set_meta("oanda_last_transaction_id", "500")
    store.set_meta("replay_error_since_ms", ms(later - timedelta(minutes=20)))
    code, message = check_stale(store, later)
    assert code == 0 and "replay" in message.lower() and "behind" in message.lower()
    assert check_stale(store, later)[0] == 1
    store.close()


# ------------------------------------------------ new P2-3: ambiguous cancel
async def test_new_p2_3_ambiguous_cancel_joins_its_own_trade(env):
    store = env["store"]
    summary(103)
    idrange_from(
        [
            fill(101, trade="1", batch=100),
            fill(102, trade="2", batch=100),
            cancel(103, 77, batch=100),
        ]
    )
    respx.get(BASE + ACCOUNT + "/orders/77").mock(
        return_value=httpx.Response(
            200, json={"order": {"id": "77", "type": "STOP_LOSS_ORDER", "tradeID": "2"}}
        )
    )
    listener = env["make"]([FakeResponse([])])
    await run_closed(listener)
    env["clock"].advance(5)
    await listener.flush_ready()
    bodies = [m["body"] for m in store.queued_messages()]
    trade2 = [b for b in bodies if "Trade IDs: 2" in b]
    assert trade2 and "Transaction IDs: 102, 103" in trade2[0]


async def test_new_p2_3_unresolvable_ambiguous_cancel_stays_separate(env):
    store = env["store"]
    summary(103)
    idrange_from(
        [
            fill(101, trade="1", batch=100),
            fill(102, trade="2", batch=100),
            cancel(103, 77, batch=100),
        ]
    )
    respx.get(BASE + ACCOUNT + "/orders/77").mock(return_value=httpx.Response(404, json={}))
    listener = env["make"]([FakeResponse([])])
    await run_closed(listener)
    env["clock"].advance(5)
    await listener.flush_ready()
    assert store.queued_count() == 3


# ------------------------------------------------ new P2-4: schema, no migration
def test_new_p2_4_unknown_or_old_schema_is_refused(tmp_path):
    from oanda_mcp.realtime.store import Store, StoreError

    path = tmp_path / "old.sqlite3"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    db.execute("CREATE TABLE outbox (id INTEGER PRIMARY KEY)")
    db.commit()
    db.close()
    with pytest.raises(StoreError, match="schema"):
        Store(path, binding=BINDING, create=True)


def test_new_p2_4_missing_database_is_not_created_by_readers(tmp_path):
    from oanda_mcp.realtime.store import Store, StoreError

    with pytest.raises(StoreError, match="no listener database"):
        Store(tmp_path / "absent.sqlite3")
    assert not (tmp_path / "absent.sqlite3").exists()


def test_new_p2_4_parallel_creation_is_atomic(tmp_path):
    import threading

    from oanda_mcp.realtime.store import Store

    path = tmp_path / "race.sqlite3"
    errors = []

    def open_one():
        try:
            Store(path, binding=BINDING, create=True).close()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=open_one) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []


# ------------------------------------------------ P2-7: binding with creation, lock path
def test_p2_7_database_is_bound_when_created(tmp_path):
    from oanda_mcp.realtime.store import BindingMismatch, Store

    path = tmp_path / "b.sqlite3"
    Store(path, binding=("practice", "account-a"), create=True).close()
    with pytest.raises(BindingMismatch):
        Store(path, binding=("practice", "account-b"), create=True)


def test_p2_7_aliases_share_one_lock(tmp_path):
    from oanda_mcp.realtime.listener import ListenerLocked, acquire_lock

    real = tmp_path / "real"
    real.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(real)
    first = acquire_lock(real / "db.sqlite3")
    with pytest.raises(ListenerLocked):
        acquire_lock(alias / "db.sqlite3")
    first.close()


# ------------------------------------------------ P2-5: integer expiry after the lock
def test_p2_5_whole_second_expiry_cannot_fire_100ms_late(tmp_path):
    store = new_store(tmp_path / "x.sqlite3")
    deadline = (datetime.now(UTC) + timedelta(hours=1)).replace(microsecond=0)
    alert = store.add_alert("EUR_USD", "above", "1.1", expires_at=deadline)
    fired = store.trigger_alert(
        alert["id"],
        "1.2",
        "1.2",
        None,
        [("anda", None)],
        "s",
        "b",
        now=deadline + timedelta(milliseconds=100),
    )
    assert fired is False
    store.close()


# ------------------------------------------------ P2-1 / delivery: event-id line
def test_p2_1_every_queued_body_starts_with_a_machine_readable_event_id(tmp_path):
    store = new_store(tmp_path / "e.sqlite3")
    store.commit_group([5], [("anda", None)], "s", "body text", None, "oanda-tx-5")
    (row,) = store.queued_messages()
    assert row["body"].splitlines()[0] == "event-id: oanda-tx-5"
    with pytest.raises(TypeError):
        store.commit_group([6], [("anda", None)], "s", "b", None)  # an id is mandatory
    store.close()


# ------------------------------------------------ new P3-1: receipt types
@pytest.mark.parametrize(
    "out",
    [
        json.dumps({"ok": True, "result": "msg_1"}),
        json.dumps({"ok": True, "result": {"messageId": 5}}),
        json.dumps({"ok": True, "result": {"messageId": ""}}),
        json.dumps(["ok"]),
    ],
)
async def test_new_p3_1_wrong_type_receipt_is_ambiguous(out):
    from oanda_mcp.realtime.config import ListenerConfig
    from oanda_mcp.realtime.delivery import OrcaDelivery

    async def runner(command):
        return 0, out, ""

    result = await OrcaDelivery(ListenerConfig(), runner).send("anda", None, "s", "b")
    assert result.ok is False and result.ambiguous is True


# ------------------------------------------------ new P3-2: persisted running cap
def test_new_p3_2_status_reports_the_running_cap(tmp_path):
    from oanda_mcp.realtime.health import listener_status
    from oanda_mcp.realtime.store import Store

    path = tmp_path / "cap2.sqlite3"
    listener_side = new_store(path)
    listener_side.set_capacity(25)
    reader = Store(path)
    assert reader.max_outbox == 25
    assert listener_status(reader)["outbox_capacity"] == 25
    listener_side.close()
    reader.close()


# ------------------------------------------------ P3-2: install destination
def _install(home, destination, dry_run=True):
    sha = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    env = {"HOME": str(home), "PATH": "/usr/bin:/bin"}
    if destination is not None:
        env["OANDA_MCP_HOME"] = destination
    if dry_run:
        env["OANDA_MCP_INSTALL_DRY_RUN"] = "1"
    return subprocess.run(
        ["/bin/sh", str(ROOT / "deploy" / "install.sh"), sha],
        capture_output=True,
        text=True,
        env=env,
    )


def test_p3_2_symlinked_install_tree_is_refused(tmp_path):
    home = tmp_path / "home"
    (home / ".local" / "share").mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    (home / ".local" / "share" / "oanda-mcp").symlink_to(outside)
    result = _install(home, None)
    assert result.returncode == 64, result.stdout + result.stderr
    assert list(outside.iterdir()) == []


def test_p3_2_sibling_directory_is_refused_and_default_is_accepted(tmp_path):
    home = tmp_path / "home"
    (home / ".local" / "share" / "other-app").mkdir(parents=True)
    assert _install(home, str(home / ".local" / "share" / "other-app")).returncode == 64
    ok = _install(home, None)
    assert ok.returncode == 0, ok.stderr
    assert str(home / ".local" / "share" / "oanda-mcp") in ok.stdout
    assert not (home / ".local" / "share" / "oanda-mcp").exists()  # dry run writes nothing
