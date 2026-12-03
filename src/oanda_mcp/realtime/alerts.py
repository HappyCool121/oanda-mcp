"""One-shot price alerts on the OANDA pricing stream with M1 candle sleep backfill.

Trigger rule (documented in README): "above" fires when the BID is at or above the
alert price (you could sell there); "below" fires when the ASK is at or below the
alert price (you could buy there). Each alert fires once and is then 'triggered'.

When the listener starts, reconnects, or observes an in-stream OANDA time jump > 60s
(e.g. after Mac sleep), M1 bid/ask candles are fetched and evaluated chronologically
before opening the stream or expiring alerts so crossings during downtime are caught.
"""

import asyncio
import json
import logging
import re
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation

import httpx

from ..client import BrokerError
from .config import ListenerConfig
from .events import display, parse_time
from .store import Store, iso, to_ms, utcnow
from .streaming import Backoff, StreamError, StreamHTTPError, stream_messages

log = logging.getLogger(__name__)
INSTRUMENT = re.compile(r"[A-Z0-9]+_[A-Z0-9]+")
BACKFILL_CHUNK_MINUTES = 4000  # strictly under OANDA's 5000-candle per-request cap
BACKFILL_LIVE_TAIL_MARGIN = timedelta(seconds=60)
BACKFILL_LIVE_COUNT = "5000"
JUMP_BACKFILL_SECONDS = 60.0
MIN_BACKFILL_GAP_SECONDS = 1.0
TRIGGER_RULE = (
    "'above' fires when the bid is at or above the price; "
    "'below' fires when the ask is at or below the price. Each alert fires once, and "
    "never after its expires_at (judged at the listener's processing time)."
)


def _dec(value) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation:
        return None
    return parsed if parsed.is_finite() else None


def best(levels) -> Decimal | None:
    try:
        return Decimal(str(levels[0]["price"]))
    except (IndexError, KeyError, TypeError, InvalidOperation):
        return None


def crossed(alert: dict, bid: Decimal | None, ask: Decimal | None) -> bool:
    level = Decimal(alert["price"])
    if alert["direction"] == "above":
        return bid is not None and bid >= level
    return ask is not None and ask <= level


def alert_message(alert: dict, bid, ask, price_time, *, delayed: bool = False) -> tuple[str, str]:
    side, value = ("bid", bid) if alert["direction"] == "above" else ("ask", ask)
    relation = "at or above" if alert["direction"] == "above" else "at or below"
    # The note is user text: it goes only in the body file, never in argv.
    base_subject = (
        f"{display(alert['instrument'])} price alert: {side} {value} is {relation} {alert['price']}"
    )
    subject = f"[delayed] {base_subject}" if delayed else base_subject
    lines = [
        "OANDA practice-account price alert (informational notification from oanda-listener).",
        "",
        f"Alert ID: {alert['id']}",
        f"Instrument: {alert['instrument']}",
        f"Condition: {side} {relation} {alert['price']}",
        f"Bid: {bid}",
        f"Ask: {ask}",
        f"Price time: {price_time}",
    ]
    if delayed:
        lines += [
            f"Trigger candle (M1): {price_time}",
            "Delivery: DELAYED (caught up from M1 candle backfill after sleep/disconnect)",
        ]
    lines += [
        f"Note: {alert.get('note') or '-'}",
        f"Created: {alert['created_at']}",
        "",
        "This alert fired once and is now marked triggered. Set a new one to watch again.",
        "No reply is needed. The listener is read-only and never trades.",
    ]
    return subject, "\n".join(lines)


class PriceAlertWatcher:
    def __init__(
        self,
        config: ListenerConfig,
        store: Store,
        rest,
        http,
        *,
        clock=time.monotonic,
        sleep=asyncio.sleep,
        now=None,
    ):
        self.config = config
        self.store = store
        self.rest = rest
        self.http = http
        self.clock = clock
        self.sleep = sleep
        self.now = now or (lambda: datetime.now(UTC))
        self.alerts: dict[str, list[dict]] = {}
        self.instruments: tuple[str, ...] | None = None  # None: never reconciled
        self.stream_task: asyncio.Task | None = None
        self.backoff = Backoff()
        self.failed_backfill_instruments: set[str] = set()

    def _load_active_alerts(self) -> dict[str, list[dict]]:
        grouped: dict[str, list[dict]] = {}
        for alert in self.store.list_alerts("active"):
            if INSTRUMENT.fullmatch(alert["instrument"]):
                grouped.setdefault(alert["instrument"], []).append(alert)
        return grouped

    def refresh(self, *, expire: bool = True) -> tuple[str, ...]:
        """Reload active alerts; return the instruments the stream must cover."""
        if expire:
            self.store.expire_alerts(
                self.now(), exclude_instruments=self.failed_backfill_instruments or None
            )
        self.alerts = self._load_active_alerts()
        return tuple(sorted(self.alerts))

    def _load_pricing_last_seen(self) -> dict[str, str]:
        raw = self.store.get_meta("pricing_last_seen")
        if not raw:
            return {}
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return {str(k): str(v) for k, v in parsed.items()} if isinstance(parsed, dict) else {}

    def _save_pricing_last_seen(self, mapping: dict[str, str]):
        self.store.set_meta("pricing_last_seen", json.dumps(mapping, sort_keys=True))

    def _advance_last_seen(self, instruments, stamp: str):
        mapping = self._load_pricing_last_seen()
        new_dt = parse_time(stamp)
        changed = False
        for inst in instruments:
            if inst in self.failed_backfill_instruments:
                continue
            prev_dt = parse_time(mapping.get(inst))
            if prev_dt is None or (new_dt is not None and new_dt > prev_dt):
                mapping[inst] = stamp
                changed = True
        if changed:
            self._save_pricing_last_seen(mapping)

    def _needs_pre_expiry_backfill(
        self, active_by_inst: dict[str, list[dict]], now_dt: datetime
    ) -> list[str]:
        now_ms_val = to_ms(now_dt)
        last_seen = self._load_pricing_last_seen()
        needed: list[str] = []
        for inst, alerts in sorted(active_by_inst.items()):
            if inst in self.failed_backfill_instruments:
                needed.append(inst)
                continue
            seen_dt = parse_time(last_seen.get(inst))
            seen_ms = to_ms(seen_dt) if seen_dt is not None else None
            for alert in alerts:
                exp_ms = alert.get("expires_ms")
                if exp_ms is not None and exp_ms <= now_ms_val:
                    if seen_ms is None or seen_ms < exp_ms:
                        needed.append(inst)
                        break
        return needed

    async def reconcile(self):
        active_before = self._load_active_alerts()
        running = self.stream_task is not None and not self.stream_task.done()
        if running:
            retry_insts = self._needs_pre_expiry_backfill(active_before, self.now())
            if retry_insts:
                self.alerts = active_before
                await self.backfill_all(tuple(retry_insts))
            wanted = self.refresh(expire=True)
            if wanted == self.instruments:
                return
            await self.stop_stream()
            self.instruments = wanted
            self.store.set_many(
                {
                    "pricing_instruments": ",".join(wanted),
                    "pricing_state": "starting" if wanted else "idle",
                }
            )
            if wanted:
                self.stream_task = asyncio.create_task(self.stream_forever(wanted))
            return

        # Not currently streaming (startup, idle, or previous stream task completed).
        await self.stop_stream()
        if not active_before:
            self.alerts = {}
            self.instruments = ()
            self.store.set_many({"pricing_instruments": "", "pricing_state": "idle"})
            return
        # Do NOT expire alerts yet: stream_forever runs M1 candle backfill BEFORE expire_alerts.
        self.alerts = active_before
        wanted = tuple(sorted(active_before))
        self.instruments = wanted
        self.store.set_many(
            {
                "pricing_instruments": ",".join(wanted),
                "pricing_state": "starting",
            }
        )
        self.stream_task = asyncio.create_task(self.stream_forever(wanted))

    async def stop_stream(self):
        if self.stream_task is not None:
            self.stream_task.cancel()
            try:
                await self.stream_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self.stream_task = None

    async def stream_forever(self, instruments):
        while True:
            try:
                # Backfill BEFORE expire_alerts() and BEFORE opening /pricing/stream so
                # missed crossings during sleep/disconnect fire and never eat the 15s watchdog.
                await self.backfill_all(instruments)
                self.refresh(expire=True)
                active_now = tuple(inst for inst in instruments if inst in self.alerts)
                if not active_now:
                    self.instruments = ()
                    self.store.set_many({"pricing_instruments": "", "pricing_state": "idle"})
                    return
                if active_now != instruments:
                    instruments = active_now
                    self.instruments = active_now
                    self.store.set_meta("pricing_instruments", ",".join(active_now))
                await self.connect_once(active_now)
            except (StreamError, httpx.HTTPError, OSError, ValueError) as exc:
                reason = (
                    f"HTTP {exc.status}" if isinstance(exc, StreamHTTPError) else type(exc).__name__
                )
                self.store.set_many({"pricing_state": "reconnecting", "pricing_error": reason})
                await self.sleep(self.backoff.next())

    async def backfill_all(
        self,
        instruments,
        *,
        start_override: datetime | None = None,
        end_override: datetime | None = None,
    ) -> list[int]:
        self.alerts = self._load_active_alerts()
        fired: list[int] = []
        for inst in instruments:
            fired.extend(
                await self.backfill_instrument(
                    inst, start_override=start_override, end_override=end_override
                )
            )
        return fired

    async def backfill_instrument(
        self,
        instrument: str,
        *,
        start_override: datetime | None = None,
        end_override: datetime | None = None,
    ) -> list[int]:
        if self.rest is None or not INSTRUMENT.fullmatch(instrument):
            return []
        alerts = [a for a in self.store.list_alerts("active") if a["instrument"] == instrument]
        if not alerts:
            self.failed_backfill_instruments.discard(instrument)
            return []

        window_end = end_override or self.now()
        created_times = [dt for a in alerts if (dt := parse_time(a.get("created_at"))) is not None]
        min_created = min(created_times) if created_times else None

        last_seen = self._load_pricing_last_seen()
        seen_dt = parse_time(last_seen.get(instrument))
        if start_override is not None:
            # Never erase an earlier un-backfilled window (e.g. a failed startup backfill):
            # extend window_start back to seen_dt when earlier than start_override.
            if seen_dt is not None and seen_dt < start_override:
                window_start = seen_dt
            elif (
                instrument in self.failed_backfill_instruments
                and min_created is not None
                and min_created < start_override
            ):
                window_start = min_created
            else:
                window_start = start_override
            if min_created is not None and window_start < min_created:
                window_start = min_created
        else:
            if seen_dt is not None and min_created is not None:
                window_start = max(seen_dt, min_created)
            else:
                window_start = seen_dt or min_created
            # Seed newly alerted instruments from min(alert["created_at"]) when absent.
            if instrument not in last_seen and min_created is not None:
                last_seen[instrument] = iso(min_created)
                self._save_pricing_last_seen(last_seen)

        if window_start is None or window_end <= window_start:
            return []

        earliest_allowed = window_end - timedelta(hours=self.config.alert_backfill_max_hours)
        if window_start < earliest_allowed:
            window_start = earliest_allowed

        if start_override is None:
            gap_seconds = (window_end - window_start).total_seconds()
            floor_end_ms = (to_ms(window_end) // 60_000) * 60_000
            all_created_after_last_candle = bool(created_times) and all(
                to_ms(dt) > floor_end_ms for dt in created_times
            )
            if gap_seconds < MIN_BACKFILL_GAP_SECONDS or all_created_after_last_candle:
                return []

        candles_by_time: dict[str, dict] = {}
        cursor = window_start
        chunk = timedelta(minutes=BACKFILL_CHUNK_MINUTES)
        try:
            while cursor < window_end:
                chunk_end = min(cursor + chunk, window_end)
                is_live_tail = end_override is None and (
                    (window_end - cursor) <= chunk
                    or chunk_end >= window_end - BACKFILL_LIVE_TAIL_MARGIN
                )
                params = {
                    "granularity": "M1",
                    "price": "BA",
                    "from": iso(cursor),
                }
                if is_live_tail:
                    # Omit `to` on the live-edge tail so positive local clock skew never
                    # triggers HTTP 400 "Time is in the future", and pass count=5000 so
                    # OANDA does not truncate to its default count=500 (8h 20m).
                    params["count"] = BACKFILL_LIVE_COUNT
                else:
                    params["to"] = iso(chunk_end)
                raw = await self.rest.request(
                    "GET", f"/v3/instruments/{instrument}/candles", params=params
                )
                for candle in raw.get("candles") or []:
                    if isinstance(candle, dict) and candle.get("time"):
                        candles_by_time[str(candle["time"])] = candle
                cursor = window_end if is_live_tail else chunk_end
        except (BrokerError, httpx.HTTPError, OSError, ValueError, KeyError) as exc:
            detail = (
                f"HTTP {exc.status}"
                if isinstance(exc, BrokerError) and exc.status is not None
                else type(exc).__name__
            )
            log.warning("pricing_backfill_failed instrument=%s error=%s", instrument, detail)
            self.failed_backfill_instruments.add(instrument)
            self.store.set_meta("pricing_backfill_error", f"{instrument}: {detail}")
            return []

        ordered = []
        for candle in candles_by_time.values():
            dt = parse_time(candle.get("time"))
            if dt is not None:
                ordered.append((to_ms(dt), candle))
        ordered.sort(key=lambda item: item[0])

        fired: list[int] = []
        remaining = list(alerts)
        for candle_ms, candle in ordered:
            if not remaining:
                break
            candle_time = candle["time"]
            bid_h = _dec((candle.get("bid") or {}).get("h"))
            ask_h = _dec((candle.get("ask") or {}).get("h"))
            bid_l = _dec((candle.get("bid") or {}).get("l"))
            ask_l = _dec((candle.get("ask") or {}).get("l"))
            for alert in list(remaining):
                created_dt = parse_time(alert.get("created_at"))
                created_ms = to_ms(created_dt) if created_dt is not None else 0
                if candle_ms < created_ms:
                    continue
                expires_ms = alert.get("expires_ms")
                if expires_ms is not None and candle_ms >= expires_ms:
                    continue
                level = Decimal(alert["price"])
                if alert["direction"] == "above":
                    if bid_h is None or bid_h < level:
                        continue
                    trigger_bid = bid_h
                    trigger_ask = ask_h if ask_h is not None else bid_h
                else:
                    if ask_l is None or ask_l > level:
                        continue
                    trigger_ask = ask_l
                    trigger_bid = bid_l if bid_l is not None else ask_l

                if alert["bot"]:
                    recipients = [(alert["bot"], alert["chat_id"])]
                else:
                    recipients = self.store.recipients({"price_alert"}, {instrument})
                subject, body = alert_message(
                    alert, trigger_bid, trigger_ask, candle_time, delayed=True
                )
                if self.store.trigger_alert(
                    alert["id"],
                    trigger_bid,
                    trigger_ask,
                    candle_time,
                    recipients,
                    subject,
                    body,
                    delayed=True,
                    event_ms=candle_ms,
                ):
                    fired.append(alert["id"])
                remaining.remove(alert)
                cached = self.alerts.get(instrument)
                if cached:
                    self.alerts[instrument] = [a for a in cached if a["id"] != alert["id"]]

        self.failed_backfill_instruments.discard(instrument)
        self._advance_last_seen((instrument,), iso(window_end))
        if not self.failed_backfill_instruments:
            self.store.set_meta("pricing_backfill_error", None)
        return fired

    async def connect_once(self, instruments):
        url = self.config.stream_base + self.rest.account_path + "/pricing/stream"
        token = self.rest.settings.api_token.get_secret_value()
        headers = {"Authorization": f"Bearer {token}", "Accept-Datetime-Format": "RFC3339"}
        params = {"instruments": ",".join(instruments), "snapshot": "true"}
        last_oanda_hb: datetime | None = None
        async with self.http.stream("GET", url, headers=headers, params=params) as response:
            if response.status_code != 200:
                raise StreamHTTPError(response.status_code)
            self.store.set_many({"pricing_state": "connected", "pricing_error": None})
            async for message in stream_messages(
                response.aiter_lines(), self.config.heartbeat_timeout, self.clock
            ):
                msg_type = message.get("type")
                msg_time = message.get("time")
                msg_dt = parse_time(msg_time)
                if msg_type in {"HEARTBEAT", "PRICE"}:
                    if (
                        last_oanda_hb is not None
                        and msg_dt is not None
                        and (msg_dt - last_oanda_hb).total_seconds() > JUMP_BACKFILL_SECONDS
                    ):
                        await self.backfill_all(
                            instruments, start_override=last_oanda_hb, end_override=msg_dt
                        )
                        last_oanda_hb = msg_dt
                if msg_type == "HEARTBEAT":
                    self.backoff.reset()
                    hb_stamp = msg_time or utcnow()
                    if msg_dt is not None:
                        last_oanda_hb = msg_dt
                    self.store.set_meta("last_pricing_heartbeat_at", hb_stamp)
                    self._advance_last_seen(instruments, hb_stamp)
                elif msg_type == "PRICE":
                    self.on_price(message)

    def on_price(self, message: dict) -> list[int]:
        instrument = message.get("instrument")
        bid, ask = best(message.get("bids")), best(message.get("asks"))
        fired = []
        for alert in list(self.alerts.get(instrument, [])):
            if not crossed(alert, bid, ask):
                continue
            if alert["bot"]:
                recipients = [(alert["bot"], alert["chat_id"])]
            else:
                recipients = self.store.recipients({"price_alert"}, {instrument})
            subject, body = alert_message(alert, bid, ask, message.get("time"))
            # Stored even when the transaction outbox is full; price alerts have their own cap.
            if self.store.trigger_alert(
                alert["id"],
                bid,
                ask,
                message.get("time"),
                recipients,
                subject,
                body,
            ):
                fired.append(alert["id"])
            # Fired or already closed elsewhere (cancelled via MCP): stop watching it.
            self.alerts[instrument].remove(alert)
        return fired

    async def run(self, stop: asyncio.Event, interval=2.0):
        try:
            while not stop.is_set():
                try:
                    await self.reconcile()
                except Exception:  # noqa: BLE001 - keep watching alerts
                    log.exception("price_alert_reconcile_failed")
                await self.sleep(interval)
        finally:
            await self.stop_stream()
