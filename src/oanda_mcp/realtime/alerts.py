"""One-shot price alerts on the OANDA pricing stream.

Trigger rule (documented in README): "above" fires when the BID is at or above the
alert price (you could sell there); "below" fires when the ASK is at or below the
alert price (you could buy there). Each alert fires once and is then 'triggered'.
"""

import asyncio
import logging
import re
import time
from decimal import Decimal, InvalidOperation

import httpx

from .config import ListenerConfig
from .events import display
from .store import Store, utcnow
from .streaming import Backoff, StreamError, StreamHTTPError, stream_messages

log = logging.getLogger(__name__)
INSTRUMENT = re.compile(r"[A-Z0-9]+_[A-Z0-9]+")
TRIGGER_RULE = (
    "'above' fires when the bid is at or above the price; "
    "'below' fires when the ask is at or below the price. Each alert fires once, and "
    "never after its expires_at (judged at the listener's processing time)."
)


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


def alert_message(alert: dict, bid, ask, price_time) -> tuple[str, str]:
    side, value = ("bid", bid) if alert["direction"] == "above" else ("ask", ask)
    relation = "at or above" if alert["direction"] == "above" else "at or below"
    # The note is user text: it goes only in the body file, never in argv.
    subject = (
        f"{display(alert['instrument'])} price alert: {side} {value} is {relation} {alert['price']}"
    )
    body = "\n".join(
        [
            "OANDA practice-account price alert (informational notification from oanda-listener).",
            "",
            f"Alert ID: {alert['id']}",
            f"Instrument: {alert['instrument']}",
            f"Condition: {side} {relation} {alert['price']}",
            f"Bid: {bid}",
            f"Ask: {ask}",
            f"Price time: {price_time}",
            f"Note: {alert.get('note') or '-'}",
            f"Created: {alert['created_at']}",
            f"Event ID: oanda-alert-{alert['id']} (stable; a repeat with the same ID is a resend)",
            "",
            "This alert fired once and is now marked triggered. Set a new one to watch again.",
            "No reply is needed. The listener is read-only and never trades.",
        ]
    )
    return subject, body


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
    ):
        self.config = config
        self.store = store
        self.rest = rest
        self.http = http
        self.clock = clock
        self.sleep = sleep
        self.alerts: dict[str, list[dict]] = {}
        self.instruments: tuple[str, ...] | None = None  # None: never reconciled
        self.stream_task: asyncio.Task | None = None
        self.backoff = Backoff()

    def refresh(self) -> tuple[str, ...]:
        """Reload active alerts; return the instruments the stream must cover."""
        self.store.expire_alerts()
        grouped: dict[str, list[dict]] = {}
        for alert in self.store.list_alerts("active"):
            if INSTRUMENT.fullmatch(alert["instrument"]):
                grouped.setdefault(alert["instrument"], []).append(alert)
        self.alerts = grouped
        return tuple(sorted(grouped))

    async def reconcile(self):
        wanted = self.refresh()
        running = self.stream_task is not None and not self.stream_task.done()
        if wanted == self.instruments and (running or not wanted):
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
                await self.connect_once(instruments)
            except (StreamError, httpx.HTTPError, OSError, ValueError) as exc:
                reason = (
                    f"HTTP {exc.status}" if isinstance(exc, StreamHTTPError) else type(exc).__name__
                )
                self.store.set_many({"pricing_state": "reconnecting", "pricing_error": reason})
                await self.sleep(self.backoff.next())

    async def connect_once(self, instruments):
        url = self.config.stream_base + self.rest.account_path + "/pricing/stream"
        token = self.rest.settings.api_token.get_secret_value()
        headers = {"Authorization": f"Bearer {token}", "Accept-Datetime-Format": "RFC3339"}
        params = {"instruments": ",".join(instruments), "snapshot": "true"}
        async with self.http.stream("GET", url, headers=headers, params=params) as response:
            if response.status_code != 200:
                raise StreamHTTPError(response.status_code)
            self.store.set_many({"pricing_state": "connected", "pricing_error": None})
            async for message in stream_messages(
                response.aiter_lines(), self.config.heartbeat_timeout, self.clock
            ):
                if message.get("type") == "HEARTBEAT":
                    self.backoff.reset()
                    self.store.set_meta("last_pricing_heartbeat_at", utcnow())
                elif message.get("type") == "PRICE":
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
            # Stored even when the outbox is full: a quote cannot be replayed later.
            if self.store.trigger_alert(
                alert["id"],
                bid,
                ask,
                message.get("time"),
                recipients,
                subject,
                body,
                event_id=f"oanda-alert-{alert['id']}",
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
