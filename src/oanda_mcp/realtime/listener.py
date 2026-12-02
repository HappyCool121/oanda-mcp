"""Transaction stream -> grouped messages -> durable Orca delivery queue."""

import asyncio
import logging
import os
import time

import httpx

from ..client import BrokerError
from ..history import transactions_since
from ..safety import SafetyError, broker_id
from .alerts import PriceAlertWatcher
from .config import ListenerConfig
from .delivery import OrcaDelivery, deliver_due
from .events import Group, Grouper, OrderBook, OrderInfo, body_for, classify, is_late, subject_for
from .store import Store, utcnow
from .streaming import Backoff, ReadOnlyClient, StreamError, StreamHTTPError, stream_messages

log = logging.getLogger(__name__)

RECONNECT_ERRORS = (StreamError, httpx.HTTPError, BrokerError, OSError, ValueError, KeyError)


class TransactionListener:
    def __init__(
        self,
        config: ListenerConfig,
        store: Store,
        rest: ReadOnlyClient,
        http: httpx.AsyncClient,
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
        self.grouper = Grouper(config.group_window, clock)
        self.orders = OrderBook()
        self.highest_seen = store.checkpoint
        self.currency = store.get_meta("account_currency")
        self.backoff = Backoff()

    # ------------------------------------------------------------------ connection
    @property
    def stream_url(self):
        return self.config.stream_base + self.rest.account_path + "/transactions/stream"

    def headers(self):
        token = self.rest.settings.api_token.get_secret_value()
        if not token:
            raise SafetyError("Set OANDA_API_TOKEN in the environment")
        return {"Authorization": f"Bearer {token}", "Accept-Datetime-Format": "RFC3339"}

    def set_state(self, state, error=None):
        self.store.set_many(
            {
                "connection_state": state,
                "connection_changed_at": utcnow(),
                "connection_error": error,
            }
        )

    async def initialize(self):
        summary = (await self.rest.get("/summary"))["account"]
        self.currency = summary.get("currency")
        self.store.set_meta("account_currency", self.currency)
        if self.highest_seen is None:
            # First run: start from now; never flood bots with old history.
            self.highest_seen = int(summary["lastTransactionID"])
            self.store.advance_checkpoint(self.highest_seen)

    async def connect_once(self):
        self.set_state("connecting")
        async with self.http.stream("GET", self.stream_url, headers=self.headers()) as response:
            if response.status_code != 200:
                raise StreamHTTPError(response.status_code)
            self.set_state("connected")
            # Backfill after the stream is open so nothing falls between the two.
            await self.backfill()
            async for message in stream_messages(
                response.aiter_lines(), self.config.heartbeat_timeout, self.clock
            ):
                if message.get("type") == "HEARTBEAT":
                    await self.on_heartbeat(message)
                else:
                    await self.on_transaction(message)

    async def run(self, stop: asyncio.Event):
        initialized = False
        while not stop.is_set():
            try:
                if not initialized:
                    await self.initialize()
                    initialized = True
                await self.connect_once()
            except RECONNECT_ERRORS as exc:
                delay = self.backoff.next()
                reason = type(exc).__name__
                if isinstance(exc, StreamHTTPError):
                    reason = f"HTTP {exc.status}"
                self.set_state("reconnecting", reason)
                log.warning("transaction_stream_reconnect reason=%s delay=%s", reason, delay)
                await self.sleep(delay)

    # ------------------------------------------------------------------ messages
    async def on_heartbeat(self, message):
        self.backoff.reset()
        values = {"last_heartbeat_at": utcnow(), "connection_state": "connected"}
        last_id = message.get("lastTransactionID")
        if last_id:
            values["oanda_last_transaction_id"] = last_id
        self.store.set_many(values)
        if last_id and self.highest_seen is not None and int(last_id) > self.highest_seen:
            await self.backfill()

    async def on_transaction(self, tx: dict):
        try:
            tx_id = int(tx["id"])
        except (KeyError, TypeError, ValueError):
            return
        if self.highest_seen is not None and tx_id <= self.highest_seen:
            return  # repeat
        if self.highest_seen is not None and tx_id > self.highest_seen + 1:
            await self.backfill()  # a gap: fetch what the stream skipped
            if tx_id <= self.highest_seen:
                return
        await self.process(tx, delayed=False)
        await self.flush_due()

    async def backfill(self):
        if self.highest_seen is None:
            return
        rows, _ = await transactions_since(self.rest, str(self.highest_seen))
        for tx in sorted(rows, key=lambda row: int(row["id"])):
            if int(tx["id"]) > self.highest_seen:
                await self.process(tx, delayed=True)
        delayed = [group for group in self.grouper.groups if group.delayed]
        self.grouper.groups = [group for group in self.grouper.groups if not group.delayed]
        await self.flush(delayed)

    async def process(self, tx: dict, delayed: bool):
        tx_id = int(tx["id"])
        self.orders.learn(tx)
        self.highest_seen = max(self.highest_seen or 0, tx_id)
        late = delayed or is_late(tx.get("time"), self.config.delayed_after_seconds)
        event = classify(tx, self.orders, late)
        if event is not None and event.id in self.store.already_sent([event.id]):
            event = None
        if event is None:
            self.advance()
            return
        self.grouper.add(event)

    async def describe_cancelled_order(self, event):
        """Best-effort read-only lookup of the cancelled order's trade and instrument."""
        info = event.order or OrderInfo()
        try:
            if not info.type:
                order = (await self.rest.get(f"/orders/{broker_id(str(event.raw['orderID']))}"))[
                    "order"
                ]
                info = OrderInfo(order.get("type"), order.get("instrument"), order.get("tradeID"))
            if not info.instrument and info.trade_id:
                trade = (await self.rest.get(f"/trades/{broker_id(str(info.trade_id))}"))["trade"]
                info.instrument = trade.get("instrument")
        except (BrokerError, SafetyError, KeyError, httpx.HTTPError):
            return
        self.orders.remember(str(event.raw.get("orderID")), info)
        event.order = info
        event.instrument = event.instrument or info.instrument
        if info.trade_id:
            event.trade_ids.add(str(info.trade_id))

    # ------------------------------------------------------------------ output
    def safe_checkpoint(self):
        pending = self.grouper.pending_ids()
        return min(pending) - 1 if pending else self.highest_seen

    def advance(self):
        checkpoint = self.safe_checkpoint()
        if checkpoint is not None:
            self.store.advance_checkpoint(checkpoint)

    async def flush_due(self):
        await self.flush(self.grouper.due())

    async def flush(self, groups: list[Group]):
        for index, group in enumerate(groups):
            try:
                if not group.instruments:
                    # Only a lone cancel can lack an instrument; look its order up (GET only).
                    for event in group.events:
                        if event.type == "ORDER_CANCEL" and not event.instrument:
                            await self.describe_cancelled_order(event)
                recipients = self.store.recipients(group.kinds, group.instruments)
                self.store.commit_group(
                    group.ids,
                    recipients,
                    subject_for(group, self.currency),
                    body_for(group, self.currency),
                    None,
                )
            except BaseException:
                # Not committed: keep it (and the rest) pending so the checkpoint stays
                # below them and the next flush retries.
                self.grouper.groups[:0] = groups[index:]
                raise
        self.advance()


async def ticker(interval, action, stop: asyncio.Event, sleep=asyncio.sleep):
    while not stop.is_set():
        try:
            await action()
        except Exception:  # noqa: BLE001 - a ticker must survive one bad pass
            log.exception("ticker_failed action=%s", getattr(action, "__name__", "?"))
        await sleep(interval)


async def run_listener(settings, config: ListenerConfig, stop: asyncio.Event | None = None):
    stop = stop or asyncio.Event()
    store = Store(config.db_path, default_recipient=(config.default_bot, config.default_chat))
    rest = ReadOnlyClient(settings)
    http = httpx.AsyncClient(
        timeout=httpx.Timeout(10.0, read=None), follow_redirects=False, trust_env=False
    )
    delivery = OrcaDelivery(config)
    listener = TransactionListener(config, store, rest, http)
    store.set_many(
        {
            "listener_started_at": utcnow(),
            "listener_pid": os.getpid(),
            "connection_state": "starting",
            "connection_error": None,
        }
    )

    async def deliver():
        await deliver_due(store, delivery)

    tasks = [
        asyncio.create_task(listener.run(stop)),
        asyncio.create_task(ticker(0.5, listener.flush_due, stop)),
        asyncio.create_task(ticker(1.0, deliver, stop)),
    ]
    tasks.append(asyncio.create_task(PriceAlertWatcher(config, store, rest, http).run(stop)))
    stopper = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait([stopper, *tasks], return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            if task is not stopper and task.exception():
                # Exit non-zero so launchd's KeepAlive restarts a clean process.
                raise task.exception()
    finally:
        stopper.cancel()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            await listener.flush(listener.grouper.drain())
        except Exception:  # noqa: BLE001 - unflushed events are re-read on next start
            log.exception("final_flush_failed")
        store.set_meta("connection_state", "stopped")
        await rest.close()
        await http.aclose()
        store.close()
