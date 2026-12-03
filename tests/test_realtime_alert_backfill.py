"""Tests for Item 5: M1 candle backfill for price alerts while Mac slept / disconnected."""

import asyncio
import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
import respx

from oanda_mcp.config import Settings
from oanda_mcp.realtime.alerts import PriceAlertWatcher
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.store import PRIORITY_NORMAL, iso, to_ms
from oanda_mcp.realtime.streaming import ReadOnlyClient, StreamError

from .conftest import BASE
from .realtime_helpers import FakeResponse, FakeStreamHTTP, store_at

SETTINGS = Settings(api_token="fake-test-token", account_id="test-account")


def m1_candle(stamp, *, bid_h, bid_l, ask_h, ask_l, complete=True):
    return {
        "time": stamp,
        "complete": complete,
        "volume": 12,
        "bid": {"o": bid_l, "h": bid_h, "l": bid_l, "c": bid_h},
        "ask": {"o": ask_l, "h": ask_h, "l": ask_l, "c": ask_h},
    }


def make_watcher(tmp_path, *, now_dt, responses=None, **config_kwargs):
    store = store_at(tmp_path / "bf.sqlite3")
    store.seed_default_subscription("anda", "c1")
    rest = ReadOnlyClient(SETTINGS)
    http = FakeStreamHTTP(responses or [])

    async def noop_sleep(_):
        await asyncio.sleep(0)

    clock_box = {"now": now_dt}
    watcher = PriceAlertWatcher(
        ListenerConfig(db_path=tmp_path / "bf.sqlite3", **config_kwargs),
        store,
        rest,
        http,
        sleep=noop_sleep,
        now=lambda: clock_box["now"],
    )
    return watcher, store, rest, http, clock_box


async def test_sleep_backfill_fires_before_expiry_and_formats_delayed_message(tmp_path):
    created = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    last_hb = datetime(2026, 1, 1, 10, 5, 0, tzinfo=UTC)
    expires = datetime(2026, 1, 1, 11, 0, 0, tzinfo=UTC)
    wake = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)  # AFTER alert expiry!

    watcher, store, rest, _http, _clock = make_watcher(tmp_path, now_dt=wake)
    alert = store.add_alert("EUR_USD", "above", "1.1000", note="sleep test")
    store.db.execute(
        "UPDATE alerts SET created_at = ?, expires_at = ?, expires_ms = ? WHERE id = ?",
        (iso(created), iso(expires), to_ms(expires), alert["id"]),
    )
    store.set_meta("pricing_last_seen", json.dumps({"EUR_USD": iso(last_hb)}))

    requests = []

    def candles_handler(request):
        requests.append(dict(request.url.params))
        return httpx.Response(
            200,
            json={
                "candles": [
                    # 10:10: ask crosses 1.1000, but bid stays 1.0999 -> must NOT trigger "above"
                    m1_candle(
                        "2026-01-01T10:10:00Z",
                        bid_h="1.0999",
                        bid_l="1.0990",
                        ask_h="1.1002",
                        ask_l="1.0992",
                    ),
                    # 10:30: bid.h reaches 1.1005 BEFORE 11:00 expiry -> MUST trigger!
                    m1_candle(
                        "2026-01-01T10:30:00Z",
                        bid_h="1.1005",
                        bid_l="1.0995",
                        ask_h="1.1007",
                        ask_l="1.0997",
                    ),
                    # 10:45: even higher later candle -> alert already fired once at 10:30!
                    m1_candle(
                        "2026-01-01T10:45:00Z",
                        bid_h="1.1050",
                        bid_l="1.1000",
                        ask_h="1.1052",
                        ask_l="1.1002",
                    ),
                ]
            },
        )

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(side_effect=candles_handler)

    # Start via reconcile() -> stream_forever runs backfill BEFORE expire_alerts() and stream open!
    await watcher.reconcile()
    assert watcher.stream_task is not None
    await asyncio.wait_for(watcher.stream_task, 2)

    assert len(requests) == 1
    assert requests[0]["granularity"] == "M1"
    assert requests[0]["price"] == "BA"
    assert requests[0]["from"] == iso(last_hb)
    assert "to" not in requests[0] and requests[0]["count"] == "5000"

    # Alert triggered atomically with delayed=1 and 10:30 candle values.
    row = store.get_alert(alert["id"])
    assert row["status"] == "triggered"
    assert row["delayed"] == 1
    assert row["trigger_bid"] == "1.1005"
    assert row["trigger_ask"] == "1.1007"
    assert row["trigger_time"] == "2026-01-01T10:30:00Z"

    # Message queued at Priority 2 with [delayed] subject & backfill body lines.
    (msg,) = store.queued_messages()
    assert msg["priority"] == PRIORITY_NORMAL
    assert msg["kind"] == "price_alert"
    assert msg["subject"].startswith("[delayed] EUR/USD price alert: bid 1.1005")
    assert "Delivery: DELAYED (caught up from M1 candle backfill after sleep/disconnect)" in (
        msg["body"]
    )
    assert "Trigger candle (M1): 2026-01-01T10:30:00Z" in msg["body"]
    assert json.loads(store.get_meta("pricing_last_seen"))["EUR_USD"] == iso(wake)
    assert store.get_meta("pricing_state") == "idle"  # no active alerts left; no stream opened!
    await watcher.stop_stream()
    await rest.close()
    store.close()


async def test_below_alert_uses_ask_low_and_includes_incomplete_forming_candle(tmp_path):
    created = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    wake = datetime(2026, 1, 1, 10, 5, 30, tzinfo=UTC)
    watcher, store, rest, _http, _clock = make_watcher(tmp_path, now_dt=wake)
    alert = store.add_alert("GBP_USD", "below", "1.2500")
    store.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(created), alert["id"]))

    respx.get(BASE + "/v3/instruments/GBP_USD/candles").mock(
        return_value=httpx.Response(
            200,
            json={
                "candles": [
                    # bid.l <= 1.2500 but ask.l = 1.2501 -> must NOT fire "below"
                    m1_candle(
                        "2026-01-01T10:03:00Z",
                        bid_h="1.2510",
                        bid_l="1.2499",
                        ask_h="1.2512",
                        ask_l="1.2501",
                        complete=True,
                    ),
                    # incomplete forming M1 candle with ask.l == 1.2500 -> MUST fire!
                    m1_candle(
                        "2026-01-01T10:05:00Z",
                        bid_h="1.2505",
                        bid_l="1.2498",
                        ask_h="1.2507",
                        ask_l="1.2500",
                        complete=False,
                    ),
                ]
            },
        )
    )

    fired = await watcher.backfill_instrument("GBP_USD")
    assert fired == [alert["id"]]
    row = store.get_alert(alert["id"])
    assert row["status"] == "triggered" and row["delayed"] == 1
    assert row["trigger_ask"] == "1.2500" and row["trigger_bid"] == "1.2498"
    assert row["trigger_time"] == "2026-01-01T10:05:00Z"
    # Newly alerted instrument was seeded & then advanced to wake.
    assert json.loads(store.get_meta("pricing_last_seen"))["GBP_USD"] == iso(wake)
    await rest.close()
    store.close()


async def test_backfill_skips_pre_creation_post_expiry_and_cancelled_alerts(tmp_path):
    created = datetime(2026, 1, 1, 10, 0, 30, tzinfo=UTC)  # mid-minute creation!
    expires = datetime(2026, 1, 1, 10, 5, 0, tzinfo=UTC)
    wake = datetime(2026, 1, 1, 10, 10, 0, tzinfo=UTC)
    watcher, store, rest, _http, _clock = make_watcher(tmp_path, now_dt=wake)

    a_pre_post = store.add_alert("EUR_USD", "above", "1.1000")
    store.db.execute(
        "UPDATE alerts SET created_at = ?, expires_at = ?, expires_ms = ? WHERE id = ?",
        (iso(created), iso(expires), to_ms(expires), a_pre_post["id"]),
    )
    a_cancelled = store.add_alert("EUR_USD", "above", "1.0900")
    store.db.execute(
        "UPDATE alerts SET created_at = ? WHERE id = ?",
        (iso(created), a_cancelled["id"]),
    )
    assert store.cancel_alert(a_cancelled["id"]) is True

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(
        return_value=httpx.Response(
            200,
            json={
                "candles": [
                    # 10:00:00Z < created_at 10:00:30Z -> skipped!
                    m1_candle(
                        "2026-01-01T10:00:00Z",
                        bid_h="1.2000",
                        bid_l="1.1900",
                        ask_h="1.2002",
                        ask_l="1.1902",
                    ),
                    # 10:02:00Z: within lifetime, does NOT cross 1.1000 (would cross cancelled 1.09)
                    m1_candle(
                        "2026-01-01T10:02:00Z",
                        bid_h="1.0950",
                        bid_l="1.0940",
                        ask_h="1.0952",
                        ask_l="1.0942",
                    ),
                    # 10:05:00Z == expires_ms -> skipped!
                    m1_candle(
                        "2026-01-01T10:05:00Z",
                        bid_h="1.2000",
                        bid_l="1.1900",
                        ask_h="1.2002",
                        ask_l="1.1902",
                    ),
                ]
            },
        )
    )

    fired = await watcher.backfill_instrument("EUR_USD")
    assert fired == []
    assert store.queued_count() == 0
    assert store.get_alert(a_cancelled["id"])["status"] == "cancelled"
    watcher.refresh(expire=True)
    assert store.get_alert(a_pre_post["id"])["status"] == "expired"
    await rest.close()
    store.close()


async def test_backfill_chunks_4000_minute_slices_and_caps_lookback(tmp_path):
    # 10-day sleep exceeds default 168h (7-day = 10,080 min) cap -> clamped to 168h -> 3 chunks:
    # 4000m + 4000m + 2080m!
    wake = datetime(2026, 1, 15, 0, 0, 0, tzinfo=UTC)
    ten_days_ago = wake - timedelta(days=10)
    watcher, store, rest, _http, _clock = make_watcher(
        tmp_path, now_dt=wake, alert_backfill_max_hours=168.0
    )
    a = store.add_alert("EUR_USD", "above", "2.0000")
    store.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(ten_days_ago), a["id"]))
    store.set_meta("pricing_last_seen", json.dumps({"EUR_USD": iso(ten_days_ago)}))

    slices = []

    def handler(request):
        params = dict(request.url.params)
        assert params["granularity"] == "M1"
        assert params["price"] == "BA"
        if "to" in params:
            assert "count" not in params
        else:
            assert params["count"] == "5000"
        slices.append((params["from"], params.get("to"), params.get("count")))
        return httpx.Response(200, json={"candles": []})

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(side_effect=handler)
    await watcher.backfill_instrument("EUR_USD")

    assert len(slices) == 3
    capped_start = wake - timedelta(hours=168)
    assert slices[0] == (iso(capped_start), iso(capped_start + timedelta(minutes=4000)), None)
    assert slices[1] == (
        iso(capped_start + timedelta(minutes=4000)),
        iso(capped_start + timedelta(minutes=8000)),
        None,
    )
    # Final live-edge chunk omits `to` and sets count=5000 while bounded chunks keep `to`.
    assert slices[2] == (iso(capped_start + timedelta(minutes=8000)), None, "5000")
    await rest.close()
    store.close()


async def test_in_stream_wall_clock_jump_over_60s_triggers_backfill_and_heartbeat_persists_map(
    tmp_path,
):
    created = datetime(2026, 1, 1, 9, 55, 0, tzinfo=UTC)
    watcher, store, rest, http, _clock = make_watcher(
        tmp_path,
        now_dt=datetime(2026, 1, 1, 10, 5, 0, tzinfo=UTC),
        responses=[
            FakeResponse(
                [
                    {"type": "HEARTBEAT", "time": "2026-01-01T10:00:00Z"},
                    # Normal 10s heartbeat: no backfill!
                    {"type": "HEARTBEAT", "time": "2026-01-01T10:00:10Z"},
                    # In-stream jump > 60s (5 minutes later) on a PRICE tick!
                    {
                        "type": "PRICE",
                        "instrument": "EUR_USD",
                        "time": "2026-01-01T10:05:10Z",
                        "bids": [{"price": "1.0990"}],
                        "asks": [{"price": "1.0992"}],
                    },
                    {"type": "HEARTBEAT", "time": "2026-01-01T10:05:15Z"},
                ]
            )
        ],
    )
    alert = store.add_alert("EUR_USD", "above", "1.1000")
    store.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(created), alert["id"]))
    watcher.refresh(expire=False)

    windows = []

    def candles_handler(request):
        windows.append((request.url.params["from"], request.url.params["to"]))
        return httpx.Response(
            200,
            json={
                "candles": [
                    m1_candle(
                        "2026-01-01T10:03:00Z",
                        bid_h="1.1010",
                        bid_l="1.0995",
                        ask_h="1.1012",
                        ask_l="1.0997",
                    )
                ]
            },
        )

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(side_effect=candles_handler)
    with pytest.raises(StreamError):
        await watcher.connect_once(("EUR_USD",))

    assert windows == [("2026-01-01T10:00:10Z", "2026-01-01T10:05:10Z")]
    assert store.get_alert(alert["id"])["status"] == "triggered"
    assert store.get_alert(alert["id"])["delayed"] == 1
    assert store.get_meta("last_pricing_heartbeat_at") == "2026-01-01T10:05:15Z"
    assert json.loads(store.get_meta("pricing_last_seen"))["EUR_USD"] == "2026-01-01T10:05:15Z"
    await rest.close()
    store.close()


async def test_backfill_error_leaves_last_seen_unadvanced_and_retries_on_next_reconcile(tmp_path):
    created = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    last_hb = datetime(2026, 1, 1, 10, 5, 0, tzinfo=UTC)
    expires = datetime(2026, 1, 1, 11, 0, 0, tzinfo=UTC)
    wake = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)

    connected = asyncio.Event()

    def mark_connected():
        connected.set()

    watcher, store, rest, _http, _clock = make_watcher(
        tmp_path,
        now_dt=wake,
        responses=[
            FakeResponse(
                [{"type": "HEARTBEAT", "time": "2026-01-01T12:00:05Z"}, mark_connected], hang=True
            )
        ],
    )
    a_eur = store.add_alert("EUR_USD", "above", "1.1000")
    store.db.execute(
        "UPDATE alerts SET created_at = ?, expires_at = ?, expires_ms = ? WHERE id = ?",
        (iso(created), iso(expires), to_ms(expires), a_eur["id"]),
    )
    a_gbp = store.add_alert("GBP_USD", "above", "1.3000")
    store.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(created), a_gbp["id"]))
    store.set_meta(
        "pricing_last_seen",
        json.dumps({"EUR_USD": iso(last_hb), "GBP_USD": iso(last_hb)}),
    )

    eur_state = {"fail": True}

    def eur_handler(request):
        if eur_state["fail"]:
            return httpx.Response(500, json={})
        return httpx.Response(
            200,
            json={
                "candles": [
                    m1_candle(
                        "2026-01-01T10:30:00Z",
                        bid_h="1.1020",
                        bid_l="1.0990",
                        ask_h="1.1022",
                        ask_l="1.0992",
                    )
                ]
            },
        )

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(side_effect=eur_handler)
    respx.get(BASE + "/v3/instruments/GBP_USD/candles").mock(
        return_value=httpx.Response(200, json={"candles": []})
    )

    # First reconcile: EUR_USD backfill fails (HTTP 500 across retries), GBP_USD succeeds.
    await watcher.reconcile()
    await asyncio.wait_for(connected.wait(), 2)

    assert "EUR_USD" in (store.get_meta("pricing_backfill_error") or "")
    seen_after_fail = json.loads(store.get_meta("pricing_last_seen"))
    # EUR_USD was NOT advanced even after the 12:00:05 heartbeat, and a_eur was NOT expired!
    assert seen_after_fail["EUR_USD"] == iso(last_hb)
    assert seen_after_fail["GBP_USD"] == "2026-01-01T12:00:05Z"
    assert store.get_alert(a_eur["id"])["status"] == "active"

    # Next reconcile retries EUR_USD backfill -> succeeds, fires 10:30 candle, clears error!
    eur_state["fail"] = False
    await watcher.reconcile()
    assert store.get_alert(a_eur["id"])["status"] == "triggered"
    assert store.get_alert(a_eur["id"])["delayed"] == 1
    assert store.get_meta("pricing_backfill_error") is None
    assert json.loads(store.get_meta("pricing_last_seen"))["EUR_USD"] == iso(wake)

    await watcher.stop_stream()
    await rest.close()
    store.close()


async def test_backfill_runs_before_pricing_stream_opens(tmp_path):
    created = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    wake = datetime(2026, 1, 1, 10, 30, 0, tzinfo=UTC)
    events_order = []
    connected = asyncio.Event()

    def on_hb():
        events_order.append("stream_opened")
        connected.set()

    watcher, store, rest, _http, _clock = make_watcher(
        tmp_path,
        now_dt=wake,
        responses=[FakeResponse([on_hb, {"type": "HEARTBEAT"}], hang=True)],
    )
    a = store.add_alert("EUR_USD", "above", "2.0000")
    store.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(created), a["id"]))

    def candles_handler(request):
        events_order.append("candles_backfill")
        return httpx.Response(200, json={"candles": []})

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(side_effect=candles_handler)
    await watcher.reconcile()
    await asyncio.wait_for(connected.wait(), 2)
    assert events_order == ["candles_backfill", "stream_opened"]
    await watcher.stop_stream()
    await rest.close()
    store.close()


async def test_in_stream_jump_does_not_erase_earlier_failed_backfill_window(tmp_path):
    created = datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC)
    last_hb = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    wake = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)

    watcher, store, rest, _http, _clock = make_watcher(
        tmp_path,
        now_dt=wake,
        responses=[
            FakeResponse(
                [
                    {"type": "HEARTBEAT", "time": "2026-01-01T12:00:05Z"},
                    # In-stream time jump > 60s after earlier startup backfill failed!
                    {"type": "HEARTBEAT", "time": "2026-01-01T12:05:05Z"},
                ]
            )
        ],
    )
    alert = store.add_alert("EUR_USD", "above", "1.1000")
    store.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(created), alert["id"]))
    store.set_meta("pricing_last_seen", json.dumps({"EUR_USD": iso(last_hb)}))

    state = {"fail": True, "windows": []}

    def candles_handler(request):
        state["windows"].append((request.url.params["from"], request.url.params.get("to")))
        if state["fail"]:
            return httpx.Response(500, json={})
        return httpx.Response(
            200,
            json={
                "candles": [
                    # Crossing occurred during the earlier failed startup window (10:30)!
                    m1_candle(
                        "2026-01-01T10:30:00Z",
                        bid_h="1.1015",
                        bid_l="1.0990",
                        ask_h="1.1017",
                        ask_l="1.0992",
                    )
                ]
            },
        )

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(side_effect=candles_handler)

    # 1. Startup backfill fails -> last_seen stays at 10:00:00Z.
    assert await watcher.backfill_instrument("EUR_USD") == []
    assert "EUR_USD" in watcher.failed_backfill_instruments
    assert json.loads(store.get_meta("pricing_last_seen"))["EUR_USD"] == iso(last_hb)

    # 2. OANDA recovers; stream sees 12:00:05Z then jumps to 12:05:05Z.
    # Backfill MUST clamp window_start back to 10:00:00Z (not 12:00:05Z!) and catch 10:30!
    state["fail"] = False
    state["windows"].clear()
    watcher.refresh(expire=False)
    with pytest.raises(StreamError):
        await watcher.connect_once(("EUR_USD",))

    assert state["windows"] == [("2026-01-01T10:00:00Z", "2026-01-01T12:05:05Z")]
    row = store.get_alert(alert["id"])
    assert row["status"] == "triggered" and row["delayed"] == 1
    assert row["trigger_time"] == "2026-01-01T10:30:00Z"
    assert store.get_meta("pricing_backfill_error") is None
    assert json.loads(store.get_meta("pricing_last_seen"))["EUR_USD"] == "2026-01-01T12:05:05Z"
    await rest.close()
    store.close()


async def test_live_edge_chunk_omits_to_while_explicit_end_override_keeps_to(tmp_path):
    created = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    wake = datetime(2026, 1, 1, 11, 0, 0, tzinfo=UTC)
    watcher, store, rest, _http, _clock = make_watcher(tmp_path, now_dt=wake)
    a = store.add_alert("EUR_USD", "above", "2.0000")
    store.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(created), a["id"]))

    captured = []

    def handler(request):
        captured.append(dict(request.url.params))
        return httpx.Response(200, json={"candles": []})

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(side_effect=handler)

    # Live-edge backfill (end_override=None): omits `to` and sets count=5000.
    await watcher.backfill_instrument("EUR_USD")
    assert len(captured) == 1
    assert captured[0]["from"] == iso(created)
    assert "to" not in captured[0] and captured[0]["count"] == "5000"

    # Explicit end_override backfill (in-stream jump): keeps `to` and omits `count`.
    captured.clear()
    end_explicit = datetime(2026, 1, 1, 11, 5, 0, tzinfo=UTC)
    await watcher.backfill_instrument(
        "EUR_USD", start_override=wake, end_override=end_explicit
    )
    assert len(captured) == 1
    assert captured[0]["from"] == iso(wake)
    assert captured[0]["to"] == iso(end_explicit)
    assert "count" not in captured[0]
    await rest.close()
    store.close()


async def test_overnight_10h_and_near_boundary_live_tail_use_count_5000_without_to(tmp_path):
    """P1 regression: an overnight 10h (600-minute) sleep exceeds OANDA's default count=500
    (8h 20m), so live-edge requests must pass count=5000 (without `to`) to avoid silent
    truncation; windows ending within 60s of the 4000-minute slice boundary also collapse
    into a single live-tail call so no intermediate `to` sits near local `now`."""
    start = datetime(2026, 1, 1, 22, 0, 0, tzinfo=UTC)
    wake_10h = start + timedelta(hours=10)  # 600 minutes > OANDA default 500!
    watcher, store, rest, _http, _clock = make_watcher(tmp_path, now_dt=wake_10h)
    alert = store.add_alert("EUR_USD", "above", "1.1000")
    store.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(start), alert["id"]))
    store.set_meta("pricing_last_seen", json.dumps({"EUR_USD": iso(start)}))

    captured = []

    def handler(request):
        params = dict(request.url.params)
        captured.append(params)
        # Crossing happens at minute 550 (9h 10m into sleep, past OANDA's default 500!).
        cross_time = iso(start + timedelta(minutes=550))
        return httpx.Response(
            200,
            json={
                "candles": [
                    m1_candle(
                        cross_time,
                        bid_h="1.1025",
                        bid_l="1.0990",
                        ask_h="1.1027",
                        ask_l="1.0992",
                    )
                ]
            },
        )

    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(side_effect=handler)
    fired = await watcher.backfill_instrument("EUR_USD")
    assert fired == [alert["id"]]
    assert len(captured) == 1
    assert captured[0] == {
        "granularity": "M1",
        "price": "BA",
        "from": iso(start),
        "count": "5000",
    }
    assert "to" not in captured[0]
    row = store.get_alert(alert["id"])
    assert row["status"] == "triggered" and row["delayed"] == 1
    assert row["trigger_time"] == iso(start + timedelta(minutes=550))

    # Near-boundary window (4000 min + 30s): collapses into ONE live-tail count=5000 call
    # rather than emitting an intermediate `to` 30s behind local now.
    captured.clear()
    wake_boundary = start + timedelta(minutes=4000, seconds=30)
    watcher2, store2, rest2, _http2, _clock2 = make_watcher(
        tmp_path / "b2", now_dt=wake_boundary
    )
    a2 = store2.add_alert("EUR_USD", "above", "2.0000")
    store2.db.execute("UPDATE alerts SET created_at = ? WHERE id = ?", (iso(start), a2["id"]))
    store2.set_meta("pricing_last_seen", json.dumps({"EUR_USD": iso(start)}))
    await watcher2.backfill_instrument("EUR_USD")
    assert len(captured) == 1
    assert "to" not in captured[0] and captured[0]["count"] == "5000"

    await rest.close()
    await rest2.close()
    store.close()
    store2.close()


async def test_list_price_alerts_is_read_only_and_does_not_defeat_sleep_backfill(tmp_path):
    """Cross-PR regression: MCP list_price_alerts must never call store.expire_alerts(), so a
    read-only status/alert listing right after Mac wake cannot expire alerts before
    PriceAlertWatcher completes its M1 candle backfill."""
    from oanda_mcp.server import create_server

    db_path = tmp_path / "list_race.sqlite3"
    created = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    last_hb = datetime(2026, 1, 1, 10, 5, 0, tzinfo=UTC)
    expires = datetime(2026, 1, 1, 11, 0, 0, tzinfo=UTC)
    wake = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)  # past expires_at!

    store = store_at(db_path)
    store.seed_default_subscription("anda", "c1")
    alert = store.add_alert("EUR_USD", "above", "1.1000", note="pre-wake crossing")
    store.db.execute(
        "UPDATE alerts SET created_at = ?, expires_at = ?, expires_ms = ? WHERE id = ?",
        (iso(created), iso(expires), to_ms(expires), alert["id"]),
    )
    store.set_meta("pricing_last_seen", json.dumps({"EUR_USD": iso(last_hb)}))

    # Bot calls list_price_alerts BEFORE PriceAlertWatcher runs M1 backfill: must NOT expire it!
    app = create_server(SETTINGS, store_path=db_path)
    try:
        listed = json.loads(
            (await app.call_tool("list_price_alerts", {"status": "active"}))[0].text
        )
        assert [a["id"] for a in listed["alerts"]] == [alert["id"]]
        assert store.get_alert(alert["id"])["status"] == "active"
    finally:
        async with app.settings.lifespan(app):
            pass

    # Now PriceAlertWatcher runs M1 backfill and catches the 10:30 crossing before 11:00 expiry!
    rest = ReadOnlyClient(SETTINGS)
    http = FakeStreamHTTP([])

    async def noop_sleep(_):
        await asyncio.sleep(0)

    watcher = PriceAlertWatcher(
        ListenerConfig(db_path=db_path),
        store,
        rest,
        http,
        sleep=noop_sleep,
        now=lambda: wake,
    )
    respx.get(BASE + "/v3/instruments/EUR_USD/candles").mock(
        return_value=httpx.Response(
            200,
            json={
                "candles": [
                    m1_candle(
                        "2026-01-01T10:30:00Z",
                        bid_h="1.1010",
                        bid_l="1.0990",
                        ask_h="1.1012",
                        ask_l="1.0992",
                    )
                ]
            },
        )
    )
    await watcher.reconcile()
    assert watcher.stream_task is not None
    await asyncio.wait_for(watcher.stream_task, 2)

    row = store.get_alert(alert["id"])
    assert row["status"] == "triggered"
    assert row["delayed"] == 1
    assert row["trigger_time"] == "2026-01-01T10:30:00Z"
    await watcher.stop_stream()
    await rest.close()
    store.close()
