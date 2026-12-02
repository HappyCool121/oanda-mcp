"""Transaction stream -> grouped messages -> durable Orca delivery queue.

Concurrency model (one owner):
- A reader task only reads the stream: it enforces the heartbeat watchdog, records each
  heartbeat (with OANDA's own heartbeat time) and queues rows. Replay never pauses it.
- A single processor task owns ordering, the grouper and the checkpoint. It processes
  transaction IDs strictly in sequence: stream rows past a gap are buffered until replay
  fills the gap (or OANDA confirms the range is empty), and the checkpoint only moves in
  the SQLite transaction that records everything at or below it.
- When the outbox is full, the processor pauses: no new transaction is processed and the
  checkpoint stops, so OANDA replays them once delivery catches up.
"""

import asyncio
import fcntl
import logging
import os
import time
from pathlib import Path

import httpx

from ..client import BrokerError
from ..history import ReplayUnavailable, transactions_by_idrange, transactions_since
from ..safety import SafetyError, broker_id
from .alerts import PriceAlertWatcher
from .config import ListenerConfig
from .delivery import OrcaDelivery, deliver_due
from .events import Group, Grouper, OrderBook, OrderInfo, body_for, classify, is_late, subject_for
from .store import Store, binding_for, utcnow
from .streaming import (
    Backoff,
    ReadOnlyClient,
    StaleStream,
    StreamError,
    StreamHTTPError,
    stream_messages,
)

log = logging.getLogger(__name__)

RECONNECT_ERRORS = (StreamError, httpx.HTTPError, BrokerError, OSError, ValueError, KeyError)
MAX_BUFFER = 5000  # stream rows held past a gap; beyond this they are re-read by replay
GAP_CONFIRM_SECONDS = 60.0  # how long a gap must persist before asking idrange directly
GAP_CONFIRM_ATTEMPTS = 3


class ListenerLocked(RuntimeError):
    """Another oanda-listener already owns this database."""


def acquire_lock(db_path: Path):
    """Hold an exclusive lock for the process lifetime: one listener per database."""
    path = Path(str(db_path) + ".lock")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    handle = open(path, "a+")  # noqa: SIM115 - held open for the process lifetime
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise ListenerLocked(f"another oanda-listener is running on {db_path}") from None
    os.chmod(path, 0o600)
    handle.seek(0)
    handle.truncate()
    handle.write(str(os.getpid()))
    handle.flush()
    return handle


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
        self.buffer: dict[int, dict] = {}
        self.broker_last = 0  # highest ID OANDA has told us exists (heartbeats, rows)
        self.gap_since: float | None = None
        self.gap_attempts = 0
        self.next_replay_at = 0.0
        self.replay_backoff = Backoff(1.0, 30.0)
        # Resume a backpressure pause recorded by an earlier run (cleared once room returns).
        self.paused = store.get_meta("backpressure_since") is not None
        self.needs_replay = False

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
            queue: asyncio.Queue = asyncio.Queue()
            reader = asyncio.create_task(self.read_stream(response, queue))
            processor = asyncio.create_task(self.process_loop(queue))
            try:
                done, _ = await asyncio.wait(
                    {reader, processor}, return_when=asyncio.FIRST_COMPLETED
                )
                if processor not in done:
                    # The stream ended or went stale (the reader queued an "end" marker).
                    # Let the processor finish rows already read, but never wait longer
                    # than one watchdog period: replay will re-read anything left.
                    try:
                        await asyncio.wait_for(
                            asyncio.shield(processor), self.config.heartbeat_timeout
                        )
                    except TimeoutError:
                        raise StaleStream(
                            "processor did not finish after the stream ended"
                        ) from None
                await processor  # re-raises the processor's exception
                raise StreamError("transaction processing stopped")
            finally:
                for task in (reader, processor):
                    task.cancel()
                await asyncio.gather(reader, processor, return_exceptions=True)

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

    # ------------------------------------------------------------------ reader
    async def read_stream(self, response, queue: asyncio.Queue):
        try:
            async for message in stream_messages(
                response.aiter_lines(), self.config.heartbeat_timeout, self.clock
            ):
                if message.get("type") == "HEARTBEAT":
                    self.record_heartbeat(message)
                    if message.get("lastTransactionID"):
                        queue.put_nowait(("hint", message["lastTransactionID"]))
                else:
                    queue.put_nowait(("tx", message))
        except (StreamError, httpx.HTTPError, OSError) as exc:
            queue.put_nowait(("end", exc))

    def record_heartbeat(self, message):
        """Freshness uses OANDA's heartbeat time, never the time we got around to it."""
        self.backoff.reset()
        values = {
            "last_heartbeat_at": message.get("time") or utcnow(),
            "last_heartbeat_received_at": utcnow(),
            "connection_state": "connected",
        }
        if message.get("lastTransactionID"):
            values["oanda_last_transaction_id"] = message["lastTransactionID"]
        self.store.set_many(values)

    # ------------------------------------------------------------------ processor
    async def process_loop(self, queue: asyncio.Queue):
        self.needs_replay = True
        while True:
            try:
                kind, value = await asyncio.wait_for(queue.get(), 0.25)
            except TimeoutError:
                kind, value = None, None
            if kind == "end":
                await self.step()
                raise value
            if kind == "tx":
                self.accept_stream_row(value)
            elif kind == "hint":
                try:
                    self.broker_last = max(self.broker_last, int(value))
                except (TypeError, ValueError):
                    pass
            await self.step()

    def accept_stream_row(self, tx: dict):
        try:
            tx_id = int(tx["id"])
        except (KeyError, TypeError, ValueError):
            return
        self.broker_last = max(self.broker_last, tx_id)
        if tx_id <= self.highest_seen:
            return  # repeat
        if len(self.buffer) >= MAX_BUFFER:
            # Too far behind: forget buffered rows; replay re-reads them from OANDA.
            self.buffer.clear()
            self.needs_replay = True
            return
        self.buffer[tx_id] = tx

    def room(self) -> bool:
        return self.store.outbox_room() > 0

    def set_paused(self, paused: bool):
        if paused == self.paused:
            return
        self.paused = paused
        if paused:
            # Rows held in memory are replayable from the checkpoint; do not keep them.
            self.buffer.clear()
            self.store.set_meta("backpressure_since", utcnow())
            log.warning(
                "outbox_full queued=%s; pausing transaction processing", self.store.queued_count()
            )
        else:
            self.store.set_meta("backpressure_since", None)
            self.needs_replay = True

    async def step(self):
        """One unit of in-order work: drain contiguous rows, replay gaps, flush groups."""
        if not self.room():
            self.set_paused(True)
            await self.flush_ready()  # nothing commits while full; keeps state consistent
            return
        self.set_paused(False)
        self.drain_buffer()
        behind = (
            self.needs_replay or bool(self.buffer) or (self.broker_last > (self.highest_seen or 0))
        )
        if behind and self.clock() >= self.next_replay_at:
            await self.replay()
        await self.flush_ready()

    def drain_buffer(self):
        while self.room() and (self.highest_seen + 1) in self.buffer:
            self.process(self.buffer.pop(self.highest_seen + 1), delayed=False)
        for stale in [key for key in self.buffer if key <= self.highest_seen]:
            del self.buffer[stale]

    async def replay(self):
        """Catch up from the in-memory position with sinceid (idrange on HTTP 416)."""
        start = self.highest_seen
        try:
            rows, last_id = await transactions_since(self.rest, str(start))
        except ReplayUnavailable:
            await self.unrecoverable_gap(start)
            return
        if last_id:
            self.broker_last = max(self.broker_last, int(last_id))
        for tx in sorted(rows, key=lambda row: int(row["id"])):
            tx_id = int(tx["id"])
            if tx_id <= self.highest_seen:
                continue
            if not self.room():
                self.needs_replay = True
                return
            if tx_id == self.highest_seen + 1:
                self.process(tx, delayed=True)
                self.drain_buffer()
            else:
                self.buffer.setdefault(tx_id, tx)
        self.needs_replay = False
        self.drain_buffer()
        target = max([self.broker_last, *self.buffer.keys()]) if self.buffer else self.broker_last
        if target <= self.highest_seen:
            self.gap_resolved()
            return
        await self.gap_persists(target)

    def gap_resolved(self):
        self.gap_since = None
        self.gap_attempts = 0
        self.next_replay_at = 0.0
        self.replay_backoff.reset()
        self.store.set_meta("replay_gap", None)

    async def gap_persists(self, target: int):
        """OANDA says IDs up to `target` exist but replay did not return the next one.
        Never skip on that alone: retry with backoff, and only after the gap has lasted
        GAP_CONFIRM_SECONDS and GAP_CONFIRM_ATTEMPTS replays, ask idrange for exactly the
        missing IDs. Only an explicit empty answer for that range lets us move past it."""
        now = self.clock()
        if self.gap_since is None:
            self.gap_since = now
        self.gap_attempts += 1
        first_missing = self.highest_seen + 1
        upper = (min(self.buffer) - 1) if self.buffer else target
        self.store.set_meta(
            "replay_gap", f"{first_missing}-{upper} waiting since attempt {self.gap_attempts}"
        )
        if (
            now - self.gap_since >= GAP_CONFIRM_SECONDS
            and self.gap_attempts >= GAP_CONFIRM_ATTEMPTS
        ):
            try:
                rows, _ = await transactions_by_idrange(self.rest, self.highest_seen, upper)
            except ReplayUnavailable:
                await self.unrecoverable_gap(self.highest_seen)
                return
            if rows:
                for tx in sorted(rows, key=lambda row: int(row["id"])):
                    if int(tx["id"]) == self.highest_seen + 1 and self.room():
                        self.process(tx, delayed=True)
                self.drain_buffer()
            else:
                log.warning("transaction_ids_confirmed_absent from=%s to=%s", first_missing, upper)
                self.store.set_meta("last_skipped_range", f"{first_missing}-{upper} (absent)")
                self.highest_seen = upper
                self.advance()
                self.drain_buffer()
            if not self.buffer and self.broker_last <= self.highest_seen:
                self.gap_resolved()
                return
        self.next_replay_at = now + self.replay_backoff.next()

    async def unrecoverable_gap(self, start: int):
        """OANDA refuses (416) to serve the range: tell subscribers, then resume at the
        account's current last transaction ID. Recorded with the checkpoint move."""
        last = int((await self.rest.get("/summary"))["account"]["lastTransactionID"])
        self.buffer = {k: v for k, v in self.buffer.items() if k > last}
        if self.grouper.groups:
            await self.flush_ready(force=True)
        subject = f"oanda-listener could not replay transactions {start + 1}-{last}"
        body = "\n".join(
            [
                "OANDA refused to serve these transactions (HTTP 416), so events in this",
                f"range were not forwarded: {start + 1} to {last}.",
                f"Check them with the get_transactions tool (since_id {start}).",
                f"Event ID: oanda-gap-{start + 1}-{last}",
            ]
        )
        recipients = self.store.recipients({"listener"}, set())
        self.store.commit_group([], recipients, subject, body, last, f"oanda-gap-{start + 1}")
        self.store.set_meta("last_skipped_range", f"{start + 1}-{last} (HTTP 416)")
        self.highest_seen = last
        self.gap_resolved()

    def process(self, tx: dict, delayed: bool):
        tx_id = int(tx["id"])
        if tx_id != self.highest_seen + 1:
            raise RuntimeError(f"out-of-order transaction {tx_id} after {self.highest_seen}")
        self.orders.learn(tx)
        self.highest_seen = tx_id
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
    def safe_checkpoint(self, excluding: Group | None = None):
        pending = self.grouper.pending_ids()
        if excluding is not None:
            pending -= set(excluding.ids)
        return min(pending) - 1 if pending else self.highest_seen

    def advance(self):
        checkpoint = self.safe_checkpoint()
        if checkpoint is not None:
            self.store.advance_checkpoint(checkpoint)

    async def flush_ready(self, force=False):
        """Commit ready groups. A group stays in the grouper (holding the checkpoint
        below it) until its outbox rows, sent IDs and checkpoint commit together."""
        groups = list(self.grouper.groups) if force else self.grouper.ready()
        for group in groups:
            if not group.instruments:
                # Only a lone cancel can lack an instrument; look its order up (GET only).
                for event in group.events:
                    if event.type == "ORDER_CANCEL" and not event.instrument:
                        await self.describe_cancelled_order(event)
            recipients = self.store.recipients(group.kinds, group.instruments)
            if recipients and self.store.outbox_room() < len(recipients) and not force:
                return  # backpressure: keep it pending; the checkpoint stays below it
            self.store.commit_group(
                group.ids,
                recipients,
                subject_for(group, self.currency),
                body_for(group, self.currency),
                self.safe_checkpoint(excluding=group),
                group.event_id,
            )
            self.grouper.remove(group)


async def ticker(interval, action, stop: asyncio.Event, sleep=asyncio.sleep):
    while not stop.is_set():
        try:
            await action()
        except Exception:  # noqa: BLE001 - a ticker must survive one bad pass
            log.exception("ticker_failed action=%s", getattr(action, "__name__", "?"))
        await sleep(interval)


def prepare_store(settings, config: ListenerConfig) -> Store:
    """The listener's startup: bind the database to this environment+account and seed
    the configured default subscription (the only place that seeds)."""
    store = Store(config.db_path, max_outbox=config.max_outbox)
    store.bind(settings.environment, settings.account_id)
    store.seed_default_subscription(config.default_bot, config.default_chat)
    return store


async def run_listener(settings, config: ListenerConfig, stop: asyncio.Event | None = None):
    stop = stop or asyncio.Event()
    lock = acquire_lock(config.db_path)
    store = prepare_store(settings, config)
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
            "listener_binding": binding_for(settings.environment, settings.account_id),
            "connection_state": "starting",
            "connection_error": None,
        }
    )

    async def deliver():
        await deliver_due(store, delivery)

    tasks = [
        asyncio.create_task(listener.run(stop)),
        asyncio.create_task(ticker(1.0, deliver, stop)),
        asyncio.create_task(PriceAlertWatcher(config, store, rest, http).run(stop)),
    ]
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
        # Uncommitted groups are not flushed here: the checkpoint is below them, so the
        # next start replays them (marked delayed) instead of risking a partial group.
        store.set_meta("connection_state", "stopped")
        await rest.close()
        await http.aclose()
        store.close()
        lock.close()
