"""Tests for Item 6: Verified range `skip-gap`, fail-closed two-stage OANDA verification,
dry-run, atomic range authorization, and listener gap_cleared / step hardening."""

import asyncio

import httpx
import pytest
import respx

from oanda_mcp.config import Settings
from oanda_mcp.realtime import cli
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.listener import TransactionListener
from oanda_mcp.realtime.streaming import ReadOnlyClient, StreamError

from .conftest import ACCOUNT, BASE
from .realtime_helpers import BINDING, FakeClock, FakeResponse, FakeStreamHTTP, fill, store_at

SETTINGS = Settings(api_token="fake-test-token", account_id="test-account")
LIVE_TIME = "2999-01-01T00:00:00Z"


def setup_gap_db(tmp_path, *, from_id=101, to_id=101, binding=BINDING):
    path = tmp_path / "gap.sqlite3"
    store = store_at(path, binding=binding)
    store.seed_default_subscription("anda", "c1")
    store.advance_checkpoint(from_id - 1)
    store.open_gap_range(from_id, to_id, "missing")
    store.close()
    return path


def set_practice_env(monkeypatch, db_path, account_id="test-account"):
    monkeypatch.setenv("OANDA_LISTENER_DB", str(db_path))
    monkeypatch.setenv("OANDA_ENV", "practice")
    monkeypatch.setenv("OANDA_API_TOKEN", "fake-test-token")
    monkeypatch.setenv("OANDA_ACCOUNT_ID", account_id)


def mock_oanda_absent(last_id=120, *, stage1_status=200, stage1_rows=None, per_id_map=None):
    stage1_calls = []
    stage2_calls = []
    per_id_map = per_id_map or {}
    stage1_rows = stage1_rows or []

    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "USD", "lastTransactionID": str(last_id)}}
        )
    )

    def idrange(request):
        lo, hi = int(request.url.params["from"]), int(request.url.params["to"])
        stage1_calls.append((lo, hi))
        if stage1_status != 200:
            return httpx.Response(stage1_status, json={})
        rows = [r for r in stage1_rows if lo <= int(r["id"]) <= hi]
        return httpx.Response(200, json={"transactions": rows})

    def one(request):
        tx_id = int(request.url.path.rsplit("/", 1)[-1])
        stage2_calls.append(tx_id)
        if tx_id in per_id_map:
            return per_id_map[tx_id]
        return httpx.Response(404, json={})

    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(side_effect=idrange)
    respx.get(url__regex=BASE + ACCOUNT + r"/transactions/\d+$").mock(side_effect=one)
    return stage1_calls, stage2_calls


# ------------------------------------------------------------------ Offline fast-path & validation
def test_single_id_skip_without_verify_still_works_offline_and_supports_dry_run(
    tmp_path, monkeypatch, capsys
):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    monkeypatch.setenv("OANDA_LISTENER_DB", str(path))

    # Dry run does not mutate SQLite.
    with pytest.raises(SystemExit) as dry:
        cli.main(["skip-gap", "--from", "101", "--to", "101", "--dry-run"])
    assert dry.value.code == 0
    assert "Dry run" in capsys.readouterr().out
    store = store_at(path)
    assert store.open_gap()["skip_authorized_ms"] is None
    store.close()

    # Actual offline single-ID skip succeeds without credentials.
    with pytest.raises(SystemExit) as ok:
        cli.main(["skip-gap", "--from", "101", "--to", "101"])
    assert ok.value.code == 0
    store = store_at(path)
    assert store.open_gap()["skip_authorized_ms"] is not None
    store.close()


def test_range_skip_requires_practice_credentials_and_matching_binding(
    tmp_path, monkeypatch, capsys
):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    monkeypatch.setenv("OANDA_LISTENER_DB", str(path))
    monkeypatch.setenv("OANDA_ENV", "live")
    monkeypatch.setenv("OANDA_API_TOKEN", "fake-test-token")
    monkeypatch.setenv("OANDA_ACCOUNT_ID", "test-account")

    with pytest.raises(SystemExit) as live_exit:
        cli.main(["skip-gap", "--from", "101", "--to", "105"])
    assert live_exit.value.code == 2
    assert "OANDA_ENV=practice" in capsys.readouterr().err

    # Wrong account binding refused.
    set_practice_env(monkeypatch, path, account_id="different-account")
    with pytest.raises(SystemExit) as bind_exit:
        cli.main(["skip-gap", "--from", "101", "--to", "105"])
    assert bind_exit.value.code == 2
    assert "BindingMismatch" in capsys.readouterr().err


@pytest.mark.parametrize(
    "argv,err_match",
    [
        (["skip-gap", "--from", "105", "--to", "101"], "--to must be >= --from"),
        (["skip-gap", "--from", "101", "--to", "202"], "--max-range=100"),
        (["skip-gap", "--from", "101", "--to", "105", "--max-range", "1001"], "between 1 and 1000"),
        (["skip-gap", "--from", "102", "--to", "105"], "open gap starts at 101"),
    ],
)
def test_range_skip_validation_errors(tmp_path, monkeypatch, capsys, argv, err_match):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    set_practice_env(monkeypatch, path)
    with pytest.raises(SystemExit) as code:
        cli.main(argv)
    assert code.value.code == 2
    assert err_match in capsys.readouterr().err


def test_range_skip_refuses_to_id_past_oanda_last_transaction_id(tmp_path, monkeypatch, capsys):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    set_practice_env(monkeypatch, path)
    mock_oanda_absent(last_id=103)

    with pytest.raises(SystemExit) as code:
        cli.main(["skip-gap", "--from", "101", "--to", "105"])
    assert code.value.code == 2
    assert "lastTransactionID is 103" in capsys.readouterr().err
    store = store_at(path)
    assert store.open_gap()["skip_authorized_ms"] is None
    store.close()


# ------------------------------------------------------------------ Two-stage verification
def test_verified_range_skip_succeeds_and_supports_dry_run_and_416_fallthrough(
    tmp_path, monkeypatch, capsys
):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    set_practice_env(monkeypatch, path)
    # Stage 1 returns HTTP 416 -> must fall through to Stage 2 per-ID checks (all 404/416).
    stage1, stage2 = mock_oanda_absent(
        last_id=120,
        stage1_status=416,
        per_id_map={103: httpx.Response(416, json={})},
    )

    # Dry run verifies all 5 IDs without mutating SQLite.
    with pytest.raises(SystemExit) as dry:
        cli.main(["skip-gap", "--from", "101", "--to", "105", "--dry-run"])
    assert dry.value.code == 0
    assert "Dry run: verified 5 transaction ID(s) (101-105)" in capsys.readouterr().out
    assert stage1 == [(101, 105)]
    assert sorted(stage2) == [101, 102, 103, 104, 105]
    store = store_at(path)
    assert store.open_gap()["to_id"] == 101 and store.open_gap()["skip_authorized_ms"] is None
    store.close()

    # Real run atomically updates to_id=105 and skip_authorized_ms.
    with pytest.raises(SystemExit) as ok:
        cli.main(["skip-gap", "--from", "101", "--to", "105"])
    assert ok.value.code == 0
    assert "Verified and recorded: transactions 101-105" in capsys.readouterr().out
    store = store_at(path)
    gap = store.open_gap()
    assert gap["from_id"] == 101 and gap["to_id"] == 105 and gap["skip_authorized_ms"] is not None
    store.close()
    assert all(call.request.method == "GET" for call in respx.calls)


def test_stage1_existing_tx_refuses_entire_skip_and_leaks_zero_private_fields(
    tmp_path, monkeypatch, capsys
):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    set_practice_env(monkeypatch, path)
    existing = fill(103)  # has accountID='001-SECRET-ACCOUNT', userID=777, accountBalance='99999..'
    mock_oanda_absent(last_id=120, stage1_rows=[existing])

    with pytest.raises(SystemExit) as code:
        cli.main(["skip-gap", "--from", "101", "--to", "105"])
    assert code.value.code == 2
    err = capsys.readouterr().err
    assert "103 (ORDER_FILL)" in err
    for secret in ("001-SECRET-ACCOUNT", "99999", "777", "fake-test-token"):
        assert secret not in err
    store = store_at(path)
    assert store.open_gap()["skip_authorized_ms"] is None
    store.close()


def test_stage2_existing_tx_after_empty_stage1_refuses_and_leaks_zero_private_fields(
    tmp_path, monkeypatch, capsys
):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    set_practice_env(monkeypatch, path)
    existing = fill(104)
    mock_oanda_absent(
        last_id=120,
        stage1_rows=[],  # Stage 1 empty!
        per_id_map={104: httpx.Response(200, json={"transaction": existing})},
    )

    with pytest.raises(SystemExit) as code:
        cli.main(["skip-gap", "--from", "101", "--to", "105"])
    assert code.value.code == 2
    err = capsys.readouterr().err
    assert "104 (ORDER_FILL)" in err
    for secret in ("001-SECRET-ACCOUNT", "99999", "777", "fake-test-token"):
        assert secret not in err
    store = store_at(path)
    assert store.open_gap()["skip_authorized_ms"] is None
    store.close()


@pytest.mark.parametrize("status_code", [500, 429, 401, 403])
def test_stage2_fails_closed_on_broker_errors(tmp_path, monkeypatch, capsys, status_code):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    set_practice_env(monkeypatch, path)
    mock_oanda_absent(
        last_id=120,
        per_id_map={102: httpx.Response(status_code, json={})},
    )

    with pytest.raises(SystemExit) as code:
        cli.main(["skip-gap", "--from", "101", "--to", "103"])
    assert code.value.code == 2
    err = capsys.readouterr().err
    assert "failed closed" in err and str(status_code) in err
    store = store_at(path)
    assert store.open_gap()["skip_authorized_ms"] is None
    store.close()


def test_stage2_fails_closed_on_timeout(tmp_path, monkeypatch, capsys):
    path = setup_gap_db(tmp_path, from_id=101, to_id=101)
    set_practice_env(monkeypatch, path)
    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(200, json={"account": {"lastTransactionID": "120"}})
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(200, json={"transactions": []})
    )
    respx.get(url__regex=BASE + ACCOUNT + r"/transactions/\d+$").mock(
        side_effect=httpx.ReadTimeout("timed out")
    )

    with pytest.raises(SystemExit) as code:
        cli.main(["skip-gap", "--from", "101", "--to", "101", "--verify"])
    assert code.value.code == 2
    assert "failed closed" in capsys.readouterr().err
    store = store_at(path)
    assert store.open_gap()["skip_authorized_ms"] is None
    store.close()


async def test_stage1_chunks_over_500_ids_with_bounded_stage2_concurrency():
    stage1, stage2 = mock_oanda_absent(last_id=800)
    rest = ReadOnlyClient(SETTINGS)
    try:
        result = await cli.verify_absent_range(rest, 101, 650, concurrency=5)
    finally:
        await rest.close()
    assert stage1 == [(101, 600), (601, 650)]
    assert len(stage2) == 550 and min(stage2) == 101 and max(stage2) == 650
    assert result["count"] == 550


# ------------------------------------------------------------------ Listener hardening
async def test_step_wakes_replay_immediately_when_skip_is_authorized(tmp_path):
    store = store_at(tmp_path / "wake.sqlite3")
    store.seed_default_subscription("anda", "c1")
    store.advance_checkpoint(100)
    store.set_meta("account_currency", "USD")

    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "USD", "lastTransactionID": "105"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(200, json={"transactions": []})
    )
    respx.get(url__regex=BASE + ACCOUNT + r"/transactions/\d+$").mock(
        return_value=httpx.Response(404, json={})
    )

    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock(start=1000.0)

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "wake.sqlite3", gap_retry_seconds=60.0),
        store,
        rest,
        FakeStreamHTTP([]),
        clock=clock,
        sleep=noop_sleep,
    )
    # First step opens gap 101-101 and schedules next_replay_at = 1060.0.
    await listener.step()
    assert store.open_gap()["from_id"] == 101
    assert listener.next_replay_at == 1060.0

    # Operator authorizes skip 101-105; WITHOUT advancing the clock (still at 1000.0),
    # step() MUST wake replay immediately and advance checkpoint to 105!
    store.authorize_skip_range(101, 105)
    await listener.step()
    assert store.open_gap() is None
    assert store.checkpoint == 105
    assert store.get_meta("last_skipped_range") == "101-105 skipped by operator"
    # Verify skipping right up to watermark=105 did NOT issue an inverted idrange (from=106, to=105)
    for call in respx.calls:
        if "/transactions/idrange" in str(call.request.url):
            assert int(call.request.url.params["from"]) <= int(call.request.url.params["to"])
    await rest.close()
    store.close()


async def test_gap_cleared_shrinks_skip_instead_of_dropping_buffered_transaction(tmp_path):
    store = store_at(tmp_path / "shrink.sqlite3")
    store.seed_default_subscription("anda", "c1")
    store.advance_checkpoint(100)
    store.set_meta("account_currency", "USD")
    store.open_gap_range(101, 101, "missing")
    store.authorize_skip_range(101, 105)

    # Transaction 103 arrived on the stream into listener.buffer before gap_cleared ran!
    # 104 and 105 are also served on OANDA now.
    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "USD", "lastTransactionID": "105"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(
            200,
            json={
                "transactions": [
                    {"id": "104", "type": "DAILY_FINANCING"},
                    {"id": "105", "type": "DAILY_FINANCING"},
                ]
            },
        )
    )
    respx.get(url__regex=BASE + ACCOUNT + r"/transactions/\d+$").mock(
        return_value=httpx.Response(404, json={})
    )

    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "shrink.sqlite3", group_window=0.0),
        store,
        rest,
        FakeStreamHTTP([FakeResponse([])]),
        clock=clock,
        sleep=noop_sleep,
    )
    listener.buffer[103] = fill(103, trade="77", time=LIVE_TIME)

    with pytest.raises(StreamError):
        await listener.connect_once()
    await listener.flush_ready()

    # Skip shrunk to 101-102; transaction 103 was NEVER dropped and was forwarded!
    assert store.open_gap() is None
    assert store.checkpoint == 105
    assert store.get_meta("last_skipped_range") == "101-102 skipped by operator"
    assert store.is_skipped(101) and store.is_skipped(102)
    assert not store.is_skipped(103) and not store.is_skipped(104)
    (msg,) = store.queued_messages()
    assert "Transaction IDs: 103" in msg["body"]
    await rest.close()
    store.close()


async def test_gap_cleared_revokes_skip_when_start_id_is_in_buffer(tmp_path):
    store = store_at(tmp_path / "revoke.sqlite3")
    store.seed_default_subscription("anda", "c1")
    store.advance_checkpoint(100)
    store.set_meta("account_currency", "USD")
    store.open_gap_range(101, 101, "missing")
    store.authorize_skip_range(101, 103)

    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "revoke.sqlite3", group_window=0.0),
        store,
        rest,
        FakeStreamHTTP([]),
        clock=clock,
        sleep=noop_sleep,
    )
    listener.buffer[101] = fill(101, trade="88", time=LIVE_TIME)

    assert await listener.gap_cleared() is True
    assert store.open_gap() is None
    assert not store.is_skipped(101)
    assert not store.is_skipped(102)
    assert 101 in listener.buffer
    assert listener.highest_seen == 100
    await rest.close()
    store.close()


async def test_shrunk_skip_is_atomic_and_crash_recovery_never_skips_buffered_tx(tmp_path):
    """Finding 5 regression: shrinking a skip before a buffered transaction commits gap
    shrink/close, last_skipped_range, and safe checkpoint atomically. Even if an earlier
    pending group holds the checkpoint below the gap and the process crashes right after
    gap_cleared(), restarting replays the earlier group, skips only 101-102, and NEVER
    skips 103."""
    store = store_at(tmp_path / "atomic_shrink.sqlite3")
    store.seed_default_subscription("anda", "c1")
    store.advance_checkpoint(99)
    store.set_meta("account_currency", "USD")

    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "atomic_shrink.sqlite3", group_window=2.0),
        store,
        rest,
        FakeStreamHTTP([]),
        clock=clock,
        sleep=noop_sleep,
    )
    # Process tx 100 (stays pending in grouper inside 2s window, holding safe_checkpoint at 99).
    await listener.process(fill(100, trade="50", time=LIVE_TIME), delayed=False)
    assert store.checkpoint == 99

    # Gap 101-105 authorized, but 103 arrived in listener.buffer!
    store.open_gap_range(101, 101, "missing")
    store.authorize_skip_range(101, 105)
    listener.buffer[103] = fill(103, trade="53", time=LIVE_TIME)

    assert await listener.gap_cleared() is True
    # Atomically committed: gap shrunk to 101-102 & closed, last_skipped_range recorded,
    # checkpoint safely held at 99 (below pending tx 100)!
    assert store.open_gap() is None
    assert store.checkpoint == 99
    assert store.get_meta("last_skipped_range") == "101-102 skipped by operator"
    assert store.is_skipped(101) and store.is_skipped(102)
    assert not store.is_skipped(103) and not store.is_skipped(104)

    # Simulate crash BEFORE tx 100 or tx 103 flushed, then restart a fresh listener!
    respx.get(BASE + ACCOUNT + "/summary").mock(
        return_value=httpx.Response(
            200, json={"account": {"currency": "USD", "lastTransactionID": "103"}}
        )
    )
    respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        return_value=httpx.Response(
            200,
            json={
                "transactions": [
                    fill(100, trade="50", time=LIVE_TIME),
                    fill(103, trade="53", time=LIVE_TIME),
                ]
            },
        )
    )
    respx.get(url__regex=BASE + ACCOUNT + r"/transactions/\d+$").mock(
        return_value=httpx.Response(404, json={})
    )
    restarted = TransactionListener(
        ListenerConfig(db_path=tmp_path / "atomic_shrink.sqlite3", group_window=0.0),
        store,
        rest,
        FakeStreamHTTP([FakeResponse([])]),
        clock=clock,
        sleep=noop_sleep,
    )
    with pytest.raises(StreamError):
        await restarted.connect_once()
    await restarted.flush_ready()
    assert store.checkpoint == 103
    bodies = [m["body"] for m in store.queued_messages()]
    assert any("Transaction IDs: 100" in b for b in bodies)
    assert any("Transaction IDs: 103" in b for b in bodies)

    # Also test crash-recovered partially-passed open gap (checkpoint=102, open gap 101-105,
    # 103 already buffered): must shrink to 101-102 without dropping 103!
    store2 = store_at(tmp_path / "partial_crash.sqlite3")
    store2.advance_checkpoint(102)
    store2.open_gap_range(101, 105, "missing")
    store2.authorize_skip_range(101, 105)
    listener2 = TransactionListener(
        ListenerConfig(db_path=tmp_path / "partial_crash.sqlite3"),
        store2,
        rest,
        FakeStreamHTTP([]),
        clock=clock,
        sleep=noop_sleep,
    )
    listener2.buffer[103] = fill(103, trade="60", time=LIVE_TIME)
    assert await listener2.gap_cleared() is True
    assert store2.open_gap() is None
    assert 103 in listener2.buffer
    assert not store2.is_skipped(103)
    assert store2.get_meta("last_skipped_range") == "101-102 skipped by operator"

    await rest.close()
    store.close()
    store2.close()


async def test_watermark_equals_skipped_to_and_already_passed_gap_never_hot_loop_summary(tmp_path):
    """Finding 5 regression: when watermark == skipped_to or a stale open gap is already
    at/below highest_seen, repeated step() calls must NOT spin in a GET /summary hot loop."""
    store = store_at(tmp_path / "no_hotloop.sqlite3")
    store.seed_default_subscription("anda", "c1")
    store.advance_checkpoint(100)
    store.set_meta("account_currency", "USD")
    store.open_gap_range(101, 101, "missing")
    store.authorize_skip_range(101, 105)

    summary_calls = {"n": 0}

    def summary_handler(request):
        summary_calls["n"] += 1
        return httpx.Response(
            200, json={"account": {"currency": "USD", "lastTransactionID": "105"}}
        )

    respx.get(BASE + ACCOUNT + "/summary").mock(side_effect=summary_handler)

    rest = ReadOnlyClient(SETTINGS)
    clock = FakeClock()

    async def noop_sleep(_):
        await asyncio.sleep(0)

    listener = TransactionListener(
        ListenerConfig(db_path=tmp_path / "no_hotloop.sqlite3"),
        store,
        rest,
        FakeStreamHTTP([]),
        clock=clock,
        sleep=noop_sleep,
    )
    for _ in range(5):
        await listener.step()
    assert store.open_gap() is None
    assert store.checkpoint == 105
    assert summary_calls["n"] == 1  # exactly one /summary call, zero hot loop!

    # Case 2: crash-recovered DB with checkpoint=105 and stale open skipped gap 101-105.
    store2 = store_at(tmp_path / "stale_passed.sqlite3")
    store2.advance_checkpoint(105)
    store2.open_gap_range(101, 105, "missing")
    store2.authorize_skip_range(101, 105)
    summary_calls["n"] = 0
    listener2 = TransactionListener(
        ListenerConfig(db_path=tmp_path / "stale_passed.sqlite3"),
        store2,
        rest,
        FakeStreamHTTP([]),
        clock=clock,
        sleep=noop_sleep,
    )
    listener2.needs_replay = False
    for _ in range(5):
        await listener2.step()
    assert store2.open_gap() is None
    assert summary_calls["n"] == 0  # closed locally without even hitting /summary!

    await rest.close()
    store.close()
    store2.close()
