import json
import os
from datetime import UTC, datetime, timedelta

import pytest

from oanda_mcp.realtime import cli
from oanda_mcp.realtime.health import check_stale, fx_market_open, listener_status
from oanda_mcp.server import create_server

from .realtime_helpers import store_at

# 2026-01-07 is a Wednesday (EST, UTC-5); 2026-07-08 a Wednesday (EDT, UTC-4).
WEDNESDAY = datetime(2026, 1, 7, 15, 0, tzinfo=UTC)


def iso(when):
    return when.isoformat().replace("+00:00", "Z")


@pytest.mark.parametrize(
    "when,expected",
    [
        (datetime(2026, 1, 9, 21, 58, tzinfo=UTC), True),  # Fri 16:58 New York (EST)
        (datetime(2026, 1, 9, 21, 59, tzinfo=UTC), False),  # Fri 16:59 New York: closed
        (datetime(2026, 1, 10, 12, 0, tzinfo=UTC), False),  # Saturday
        (datetime(2026, 1, 11, 22, 4, tzinfo=UTC), False),  # Sun 17:04 New York
        (datetime(2026, 1, 11, 22, 5, tzinfo=UTC), True),  # Sun 17:05 New York: open
        (datetime(2026, 1, 7, 21, 59, tzinfo=UTC), False),  # Wed 16:59: daily break
        (datetime(2026, 1, 7, 22, 4, tzinfo=UTC), False),  # Wed 17:04: daily break
        (datetime(2026, 1, 7, 22, 5, tzinfo=UTC), True),  # Wed 17:05: reopened
        (datetime(2026, 7, 10, 20, 58, tzinfo=UTC), True),  # Fri 16:58 EDT
        (datetime(2026, 7, 10, 20, 59, tzinfo=UTC), False),  # Fri 16:59 EDT
        (datetime(2026, 7, 12, 21, 5, tzinfo=UTC), True),  # Sun 17:05 EDT
        (datetime(2026, 3, 8, 21, 5, tzinfo=UTC), True),  # DST-start Sunday 17:05 EDT
        (datetime(2026, 11, 1, 22, 5, tzinfo=UTC), True),  # DST-end Sunday 17:05 EST
        (WEDNESDAY, True),
    ],
)
def test_fx_market_hours(when, expected):
    assert fx_market_open(when) is expected


@pytest.fixture
def store(tmp_path):
    store = store_at(tmp_path / "h.sqlite3")
    yield store
    store.close()


def test_status_reports_everything(store):
    store.set_many(
        {
            "connection_state": "connected",
            "last_heartbeat_at": iso(WEDNESDAY - timedelta(seconds=4)),
            "oanda_last_transaction_id": "120",
            "listener_pid": os.getpid(),
        }
    )
    store.advance_checkpoint(120)
    store.commit_group([1], [("anda", "c")], "s", "b", None, "evt")
    store.add_alert("EUR_USD", "above", "2")
    status = listener_status(store, WEDNESDAY)
    assert status["connection_state"] == "connected"
    assert status["heartbeat_age_seconds"] == 4.0
    assert status["last_transaction_id"] == "120"
    assert status["queued_messages"] == 1 and status["active_alerts"] == 1
    assert status["listener_process_alive"] is True
    assert status["needs_attention"] is False


def test_check_stale_fresh_heartbeat_is_not_attention(store):
    store.set_meta("last_heartbeat_at", iso(WEDNESDAY - timedelta(seconds=30)))
    code, message = check_stale(store, WEDNESDAY)
    assert code != 0 and "all checks pass" in message


def test_check_stale_alerts_once_per_outage(store):
    last = WEDNESDAY - timedelta(seconds=130)
    store.set_meta("last_heartbeat_at", iso(last))
    code, message = check_stale(store, WEDNESDAY)
    assert code == 0 and "needs attention" in message and "130s" in message
    # Every later 15-minute check during the same outage stays quiet.
    for minutes in (15, 30, 45, 600):
        code, message = check_stale(store, WEDNESDAY + timedelta(minutes=minutes))
        assert code != 0 and "already reported" in message
    # Recovery re-arms the check...
    recovered = WEDNESDAY + timedelta(hours=11)
    store.set_meta("last_heartbeat_at", iso(recovered))
    assert check_stale(store, recovered + timedelta(seconds=5))[0] != 0
    assert store.get_meta("stale_alerted_for") is None
    # ...so a new outage alerts again, once.
    assert check_stale(store, recovered + timedelta(minutes=5))[0] == 0
    assert check_stale(store, recovered + timedelta(minutes=20))[0] != 0


def test_check_stale_ignores_weekend_and_alerts_at_open(store):
    friday_close = datetime(2026, 1, 9, 22, 0, tzinfo=UTC)
    store.set_meta("last_heartbeat_at", iso(friday_close))
    saturday = datetime(2026, 1, 10, 12, 0, tzinfo=UTC)
    code, message = check_stale(store, saturday)
    assert code != 0 and "market closed" in message
    sunday_open = datetime(2026, 1, 11, 22, 10, tzinfo=UTC)
    assert check_stale(store, sunday_open)[0] == 0
    assert check_stale(store, sunday_open + timedelta(minutes=15))[0] != 0


def test_check_stale_never_started_alerts_once(store):
    assert check_stale(store, WEDNESDAY)[0] == 0
    assert check_stale(store, WEDNESDAY + timedelta(minutes=15))[0] != 0


def test_check_stale_cli_exit_codes(monkeypatch, tmp_path, capsys):
    path = tmp_path / "cli.sqlite3"
    monkeypatch.setenv("OANDA_LISTENER_DB", str(path))
    store = store_at(path)
    store.set_meta("last_heartbeat_at", iso(datetime.now(UTC)))
    store.close()
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["check-stale"])
    assert exit_info.value.code == 1
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["status"])
    assert exit_info.value.code == 0
    printed = capsys.readouterr().out
    assert '"connection_state"' in printed


async def test_listener_status_tool(broker, tmp_path):
    app = create_server(broker.service.client.settings, store_path=tmp_path / "s.sqlite3")
    status = json.loads((await app.call_tool("listener_status", {}))[0].text)
    assert status["connection_state"] == "never started"
    assert status["queued_messages"] == 0 and status["subscriptions"] == 0  # never seeds
    assert not broker.posted
