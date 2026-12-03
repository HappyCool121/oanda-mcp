"""Reproductions for REVIEW-realtime-3.md (third review of 8a290f7..6bdc8f5)."""

import asyncio
import subprocess
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import respx

from . import test_review_findings_2 as round2
from .conftest import ACCOUNT, BASE
from .realtime_helpers import FakeResponse, cancel, fill
from .test_review_findings_2 import idrange_from, new_store, per_id, run_closed, summary

env = round2.env  # shared fixture

ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------- P1-1: cancelled cancel lookup drops it
async def test_p1_1_cancelled_cancel_lookup_never_drops_the_event(env):
    store = env["store"]
    summary(103)
    idrange_from(
        [
            fill(101, trade="1", batch=100),
            fill(102, trade="2", batch=100),
            cancel(103, 77, batch=100),
        ]
    )
    hang = asyncio.Event()

    async def hanging_order(request):
        await hang.wait()
        return httpx.Response(404, json={})

    respx.get(BASE + ACCOUNT + "/orders/77").mock(side_effect=hanging_order)
    listener = env["make"](
        [FakeResponse([]), FakeResponse([])], heartbeat_timeout=0.3, group_window=0.0
    )
    listener.clock = time.monotonic
    from oanda_mcp.realtime.streaming import StreamError

    with pytest.raises(StreamError):  # stream ends; the processor is stuck in the lookup
        await asyncio.wait_for(listener.connect_once(), 5)
    respx.get(BASE + ACCOUNT + "/orders/77").mock(return_value=httpx.Response(404, json={}))
    hang.set()
    await run_closed(listener)  # an ordinary reconnect
    await listener.flush_ready()
    bodies = [m["body"] for m in store.queued_messages()]
    assert any(
        "Transaction IDs: 103" in b or "103" in b.split("Transaction IDs:")[1].split("\n")[0]
        for b in bodies
    ), bodies
    assert store.checkpoint == 103


# ------------------------------------------------- P2-1: 416 must not loop notices
async def test_p2_1_http_416_on_an_existing_range_falls_back_and_never_loops(env):
    store = env["store"]
    summary(102)
    idrange_from(
        [{"id": "101", "type": "DAILY_FINANCING"}, {"id": "102", "type": "DAILY_FINANCING"}],
        fail=lambda lo, hi: httpx.Response(416) if hi > lo else None,
    )
    per_id([{"id": "101", "type": "DAILY_FINANCING"}, {"id": "102", "type": "DAILY_FINANCING"}])
    listener = env["make"]([FakeResponse([]) for _ in range(4)])
    for _ in range(4):
        env["clock"].advance(600)
        await run_closed(listener)
    assert store.checkpoint == 102
    assert not [m for m in store.queued_messages() if "missing" in m["subject"]]


def test_p2_1_a_reopened_gap_is_not_notified_twice(tmp_path):
    store = new_store(tmp_path / "g.sqlite3")
    assert store.open_gap_range(101, 101, "x") is True
    store.close_gap(101, "recovered")
    assert store.open_gap_range(101, 101, "x") is False
    assert store.open_gap()["from_id"] == 101
    store.close()


# ------------------------------------- P2-2: a gap covers only confirmed-missing IDs
async def test_p2_2_gap_and_skip_suggestion_cover_only_the_confirmed_id(env):
    store = env["store"]
    summary(600)
    rows = [{"id": str(i), "type": "DAILY_FINANCING"} for i in range(102, 601)]
    idrange_from([])  # a lagging, empty page
    per_id(rows)  # but per-ID lookups show 102..600 exist; only 101 is missing
    listener = env["make"]([FakeResponse([])])
    await run_closed(listener)
    gap = store.open_gap()
    assert (gap["from_id"], gap["to_id"]) == (101, 101)
    (notice,) = [m for m in store.queued_messages() if "missing" in m["subject"]]
    assert "skip-gap --from 101 --to 101" in notice["body"]


# ------------------------------------- P2-3: check-stale must fail closed
def test_p2_3_check_stale_reports_an_unreadable_database_once(tmp_path, monkeypatch, capsys):
    from oanda_mcp.realtime import cli

    bad = tmp_path / "corrupt.sqlite3"
    bad.write_bytes(b"this is not a sqlite database" * 100)
    monkeypatch.setenv("OANDA_LISTENER_DB", str(bad))
    with pytest.raises(SystemExit) as first:
        cli.main(["check-stale"])
    assert first.value.code == 0
    assert "needs attention" in capsys.readouterr().out
    with pytest.raises(SystemExit) as second:
        cli.main(["check-stale"])
    assert second.value.code == 1  # once per outage
    with pytest.raises(SystemExit) as status:
        cli.main(["status"])
    assert status.value.code == 1 and "error" in capsys.readouterr().out


# ------------------------------------- P2-4: pricing stream health
def test_p2_4_check_stale_raises_a_silent_pricing_stream(tmp_path):
    from oanda_mcp.realtime.health import check_stale

    store = new_store(tmp_path / "p.sqlite3")
    now = datetime(2026, 1, 7, 15, 0, tzinfo=UTC)  # Wednesday, market open
    store.set_meta("last_heartbeat_at", (now - timedelta(seconds=5)).isoformat())
    store.add_alert("EUR_USD", "above", "9")
    store.db.execute("UPDATE alerts SET created_at = ?", ((now - timedelta(hours=1)).isoformat(),))
    store.set_meta("last_pricing_heartbeat_at", (now - timedelta(minutes=30)).isoformat())
    code, message = check_stale(store, now)
    assert code == 0 and "pricing" in message
    assert check_stale(store, now)[0] == 1
    store.set_meta("last_pricing_heartbeat_at", (now - timedelta(seconds=5)).isoformat())
    assert check_stale(store, now)[0] == 1  # healthy again
    store.close()


# ------------------------------------- P3-2: symlinked database file, one lock
def test_p3_2_symlinked_database_file_shares_the_lock(tmp_path):
    from oanda_mcp.realtime.listener import ListenerLocked, acquire_lock

    real = tmp_path / "listener.sqlite3"
    real.touch()
    alias = tmp_path / "alias.sqlite3"
    alias.symlink_to(real)
    first = acquire_lock(real)
    with pytest.raises(ListenerLocked):
        acquire_lock(alias)
    first.close()


# ------------------------------------- P3-1: an operator skip survives a restart
async def test_p3_1_operator_skip_survives_a_restart(env):
    store = env["store"]
    summary(102)
    idrange_from([{"id": "101", "type": "DAILY_FINANCING"}])
    per_id([{"id": "101", "type": "DAILY_FINANCING"}])
    listener = env["make"]([FakeResponse([])])
    await run_closed(listener)
    assert store.open_gap()["from_id"] == 102
    store.authorize_skip(102, 102)
    store.close_gap(102, "skipped by operator")  # as if applied, then the process died
    store.advance_checkpoint(100)  # checkpoint was still below a pending group
    restarted = env["make"]([FakeResponse([])])
    await run_closed(restarted)
    assert store.open_gap() is None and store.checkpoint == 102
    notices = [m for m in store.queued_messages() if "missing" in m["subject"]]
    assert len(notices) == 1


# ------------------------------------- P3-3: installer write targets
def test_p3_3_installer_refuses_links_in_every_write_target():
    script = (ROOT / "deploy" / "install.sh").read_text()
    for target in ('"$home_dir/INSTALLED_COMMIT"', '"$home_dir/cache/uv"', '"$release"'):
        assert target in script.split('refuse "$target is a symlink')[0], target
    assert "INSTALLED_COMMIT.tmp" in script


def test_p3_3_installed_commit_link_is_refused(tmp_path):
    sha = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    home = tmp_path / "home"
    tree = home / ".local" / "share" / "oanda-mcp"
    tree.mkdir(parents=True)
    (tree / "INSTALLED_COMMIT").symlink_to(tmp_path / "elsewhere")
    result = subprocess.run(
        ["/bin/sh", str(ROOT / "deploy" / "install.sh"), sha],
        capture_output=True,
        text=True,
        env={"HOME": str(home), "PATH": "/usr/bin:/bin", "OANDA_MCP_INSTALL_DRY_RUN": "1"},
    )
    assert result.returncode == 64, result.stdout + result.stderr
