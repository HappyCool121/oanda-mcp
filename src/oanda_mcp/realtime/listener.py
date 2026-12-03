"""Transaction stream -> grouped messages -> durable Orca delivery queue.

Concurrency model (one owner):
- A reader task only reads the stream: it runs the heartbeat watchdog, records each
  heartbeat (with OANDA's own time) and stages rows in a BOUNDED queue. If staging fills
  up, the connection is dropped and the next one resumes from the durable checkpoint.
- A single processor task owns ordering, the grouper and the checkpoint. After a staging
  overflow it resumes from the durable checkpoint (nothing uncommitted is kept). It
  replays with bounded `idrange` pages below a watermark fixed per pass, committing as it
  goes, and processes transaction IDs strictly in sequence.
- A transaction ID that neither `idrange` nor a per-ID lookup returns opens a GAP. The
  checkpoint holds before it, every subscriber is told once, `listener_status` and
  `check-stale` raise it, and only `oanda-listener skip-gap` (an operator decision) moves
  past it. The listener never skips on its own.
- When the outbox is full, processing pauses and the checkpoint stops, so OANDA replays
  the rest once delivery catches up.
"""

import asyncio
import fcntl
import logging
import os
import time
from pathlib import Path

import httpx

from ..client import BrokerError
from ..safety import SafetyError, broker_id
from .alerts import PriceAlertWatcher
from .config import ListenerConfig
from .delivery import OrcaDelivery, deliver_due
from .events import (
    EXIT_ORDER_TYPES,
    FORWARDED,
    MARGIN_CALL_TYPES,
    Group,
    Grouper,
    OrderBook,
    OrderInfo,
    body_for,
    classify,
    display,
    is_late,
    normalize_exit_type,
    subject_for,
)
from .store import (
    PRIORITY_CRITICAL,
    PRIORITY_HIGH,
    Store,
    binding_for,
    canonical,
    now_ms,
    utcnow,
)
from .streaming import (
    Backoff,
    ReadOnlyClient,
    StaleStream,
    StreamError,
    StreamHTTPError,
    StreamOverflow,
    stream_messages,
)

log = logging.getLogger(__name__)

RECONNECT_ERRORS = (StreamError, httpx.HTTPError, BrokerError, OSError, ValueError, KeyError)
REPLAY_ERRORS = (BrokerError, httpx.HTTPError, KeyError, ValueError, TypeError)


class ListenerLocked(RuntimeError):
    """Another oanda-listener already owns this database."""


def acquire_lock(db_path: Path):
    """Hold an exclusive lock for the process lifetime: one listener per database file.
    The path is canonicalized first, so aliases of one database share one lock file."""
    path = Path(str(canonical(db_path)) + ".lock")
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
        self.orders = OrderBook()
        self.currency = store.get_meta("account_currency")
        self.backoff = Backoff()
        self.replay_backoff = Backoff(1.0, 60.0)
        self.paused = store.get_meta("backpressure_since") is not None
        self.processor_finished = True
        self.reset_to_cursor()

    def reset_to_cursor(self):
        """Forget everything uncommitted; resume from the durable checkpoint."""
        self.grouper = Grouper(
            self.config.group_window,
            self.clock,
            exit_change_window=self.config.exit_change_window,
        )
        self.buffer: dict[int, dict] = {}
        self.highest_seen = self.store.checkpoint
        self.broker_last = self.highest_seen or 0
        self.needs_replay = True
        self.next_replay_at = 0.0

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
        if self.store.checkpoint is None:
            # First run: start from now; never flood bots with old history.
            self.store.advance_checkpoint(int(summary["lastTransactionID"]))
        self.reset_to_cursor()
        await self.reconcile_unprotected_trades()

    @staticmethod
    def _is_trade_unprotected(trade: dict) -> bool:
        if trade.get("state") != "OPEN":
            return False
        return not (
            trade.get("stopLossOrder")
            or trade.get("guaranteedStopLossOrder")
            or trade.get("trailingStopLossOrder")
        )

    def _emit_unprotected_trade(self, trade: dict, *, source: str):
        trade_id = trade.get("id")
        if not trade_id:
            return
        instrument = trade.get("instrument")
        instruments = {instrument} if instrument else set()
        recipients = self.store.recipients({"unprotected_trade"}, instruments)
        units = trade.get("currentUnits") or "?"
        price = trade.get("price") or "?"
        side = "short" if str(units).startswith("-") else "long"
        subject = (
            f"{display(instrument)} unprotected trade {trade_id}: no stop-loss or trailing stop"
        )
        body = "\n".join(
            [
                "OANDA practice-account warning (informational notification from oanda-listener).",
                "",
                f"Instrument: {instrument or 'unknown'}",
                f"Trade ID: {trade_id}",
                f"Side / Units: {side} ({units})",
                f"Entry Price: {price}",
                f"Detection: {source}",
                "Status: Open trade has NO fixed stop-loss, guaranteed stop, or trailing stop.",
                "Action: Attach a protective stop-loss or trailing stop (or close the trade).",
                "",
                "No reply is needed. The listener is read-only and never trades.",
            ]
        )
        self.store.commit_unprotected_trade_alert(
            str(trade_id), instrument, recipients, subject, body
        )

    async def reconcile_unprotected_trades(self):
        """Startup read-only check: alert once per open trade that has no stop."""
        try:
            raw = await self.rest.get("/openTrades")
            trades = raw.get("trades") or []
        except (BrokerError, httpx.HTTPError, KeyError, ValueError, TypeError) as exc:
            log.warning("startup_unprotected_check_failed error=%s", type(exc).__name__)
            return
        for trade in trades:
            if isinstance(trade, dict) and self._is_trade_unprotected(trade):
                self._emit_unprotected_trade(trade, source="startup open-trades reconciliation")

    async def _check_group_unprotected_trades(self, group: Group):
        """Verify live trade protection for opened trades or trades whose stop was cancelled."""
        candidate_ids: set[str] = set()
        for event in group.events:
            if event.type == "ORDER_FILL":
                opened = event.raw.get("tradeOpened")
                if isinstance(opened, dict) and opened.get("tradeID"):
                    candidate_ids.add(str(opened["tradeID"]))
            elif event.type == "ORDER_CANCEL":
                reason = event.raw.get("reason")
                info = event.order or OrderInfo()
                if (
                    reason not in {"LINKED_TRADE_CLOSED", "CLIENT_REQUEST_REPLACED"}
                    and info.type
                    in {
                        "STOP_LOSS_ORDER",
                        "GUARANTEED_STOP_LOSS_ORDER",
                        "TRAILING_STOP_LOSS_ORDER",
                    }
                    and info.trade_id
                ):
                    candidate_ids.add(str(info.trade_id))
        for tid in sorted(candidate_ids, key=lambda x: int(x) if x.isdigit() else 0):
            try:
                trade = (await self.rest.get(f"/trades/{broker_id(tid)}"))["trade"]
            except (BrokerError, SafetyError, KeyError, httpx.HTTPError, ValueError):
                continue
            if isinstance(trade, dict) and self._is_trade_unprotected(trade):
                self._emit_unprotected_trade(trade, source="live transaction check")

    async def connect_once(self):
        self.needs_replay = True  # anything may have happened while disconnected
        self.next_replay_at = 0.0
        self.set_state("connecting")
        async with self.http.stream("GET", self.stream_url, headers=self.headers()) as response:
            if response.status_code != 200:
                raise StreamHTTPError(response.status_code)
            self.set_state("connected")
            queue: asyncio.Queue = asyncio.Queue(maxsize=self.config.staging_limit)
            self.processor_finished = False
            reader = asyncio.create_task(self.read_stream(response, queue))
            processor = asyncio.create_task(self.process_loop(queue))
            try:
                done, _ = await asyncio.wait(
                    {reader, processor}, return_when=asyncio.FIRST_COMPLETED
                )
                if reader in done and reader.exception():
                    raise reader.exception()  # overflow: reconnect from the cursor
                if processor not in done:
                    # The stream ended (the reader queued an "end" marker). Let the
                    # processor finish what was read, for at most one watchdog period.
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
                if not self.processor_finished:
                    # Cancelled or failed mid-work: treat it like a crash and resume
                    # from the durable checkpoint (replay re-reads anything uncommitted).
                    self.reset_to_cursor()

    async def run(self, stop: asyncio.Event):
        initialized = False
        while not stop.is_set():
            try:
                if not initialized:
                    await self.initialize()
                    initialized = True
                await self.connect_once()
            except RECONNECT_ERRORS as exc:
                if isinstance(exc, StreamOverflow):
                    # Staging overflowed: drop everything uncommitted and resume from
                    # the durable checkpoint (replay re-reads it in bounded pages).
                    self.reset_to_cursor()
                delay = self.backoff.next()
                reason = type(exc).__name__
                if isinstance(exc, StreamHTTPError):
                    reason = f"HTTP {exc.status}"
                self.set_state("reconnecting", reason)
                log.warning("transaction_stream_reconnect reason=%s delay=%s", reason, delay)
                await self.sleep(delay)

    # ------------------------------------------------------------------ reader
    async def read_stream(self, response, queue: asyncio.Queue):
        def stage(item):
            try:
                queue.put_nowait(item)
            except asyncio.QueueFull:
                raise StreamOverflow(f"more than {queue.maxsize} stream rows staged") from None

        try:
            async for message in stream_messages(
                response.aiter_lines(), self.config.heartbeat_timeout, self.clock
            ):
                if message.get("type") == "HEARTBEAT":
                    self.record_heartbeat(message)
                    if message.get("lastTransactionID"):
                        stage(("hint", message["lastTransactionID"]))
                else:
                    stage(("tx", message))
        except StreamOverflow:
            raise
        except (StreamError, httpx.HTTPError, OSError) as exc:
            stage(("end", exc))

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
        while True:
            try:
                kind, value = await asyncio.wait_for(queue.get(), 0.25)
            except TimeoutError:
                kind, value = None, None
            if kind == "end":
                await self.step()
                self.processor_finished = True  # everything read was handled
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
        if len(self.buffer) >= self.config.staging_limit:
            if self.store.open_gap() is not None or self.paused:
                return  # held behind a gap or backpressure; replay re-reads once cleared
            raise StreamOverflow(f"more than {self.config.staging_limit} rows buffered")
        self.buffer[tx_id] = tx

    def room(self) -> bool:
        return self.store.outbox_room() > 0

    def set_paused(self, paused: bool):
        if paused == self.paused:
            return
        self.paused = paused
        if paused:
            # Keep buffer intact so head-of-stream Priority 0 events (margin calls /
            # closeouts) can still drain via the critical outbox reserve.
            self.store.set_meta("backpressure_since", utcnow())
            log.warning("outbox_full; pausing normal transaction processing")
        else:
            self.store.set_meta("backpressure_since", None)
            self.needs_replay = True

    def _can_drain_while_paused(self, tx: dict) -> bool:
        """True if `tx` can be processed while normal outbox_room() <= 0: non-forwarded
        transactions (zero outbox rows), already-sent rows, Priority 0 margin calls /
        margin closeouts when critical reserve has room, or cancels folding into an
        existing pending Priority 0 group."""
        tx_type = tx.get("type")
        if tx_type not in FORWARDED:
            return True
        event = classify(tx, self.orders)
        if event is None or event.id in self.store.already_sent([event.id]):
            return True
        if tx_type in MARGIN_CALL_TYPES or (
            tx_type == "ORDER_FILL" and tx.get("reason") == "MARKET_ORDER_MARGIN_CLOSEOUT"
        ):
            instruments = {event.instrument} if event.instrument else set()
            recipients = self.store.recipients(event.kinds, instruments)
            return self._has_room_for(PRIORITY_CRITICAL, len(recipients))
        if tx_type == "ORDER_CANCEL":
            cands = self.grouper.candidates(event)
            if len(cands) == 1 and self._group_priority_and_kind(cands[0])[0] == PRIORITY_CRITICAL:
                return True
        return False

    async def drain_critical_buffer(self):
        """Drain head-of-stream Priority 0 events and non-forwarded transactions while the
        normal transaction outbox is full, without dropping paused Priority 1 rows."""
        gap = self.store.open_gap()
        if gap is not None:
            if gap["from_id"] == self.highest_seen + 1 and gap["from_id"] in self.buffer:
                if not self._can_drain_while_paused(self.buffer[gap["from_id"]]):
                    return
                self.store.revoke_and_close_gap(gap["from_id"], "recovered from the stream")
            elif gap["from_id"] <= self.highest_seen + 1:
                return
        while (self.highest_seen + 1) in self.buffer:
            nxt = self.buffer[self.highest_seen + 1]
            if not self._can_drain_while_paused(nxt):
                break
            await self.process(self.buffer.pop(self.highest_seen + 1), delayed=False)
        for stale in [key for key in self.buffer if key <= self.highest_seen]:
            del self.buffer[stale]

    async def step(self):
        """One unit of in-order work: drain contiguous rows, replay, flush groups."""
        if not self.room():
            self.set_paused(True)
            await self.drain_critical_buffer()
            await self.flush_ready()
            return
        self.set_paused(False)
        await self.drain_buffer()
        gap = self.store.open_gap()
        if gap is not None:
            if gap["from_id"] <= (self.highest_seen or 0) and gap["to_id"] <= (
                self.highest_seen or 0
            ):
                # Already-passed open gap (e.g. crash recovery): close locally, no /summary loop.
                await self.gap_cleared()
            elif gap["skip_authorized_ms"] is not None:
                # Operator authorized skipping this gap: wake replay immediately.
                self.needs_replay = True
                self.next_replay_at = 0.0
        behind = (
            self.needs_replay or bool(self.buffer) or self.broker_last > (self.highest_seen or 0)
        )
        if behind and self.clock() >= self.next_replay_at:
            await self.replay()
        await self.flush_ready()

    async def drain_buffer(self):
        gap = self.store.open_gap()
        if gap is not None:
            if gap["from_id"] == self.highest_seen + 1 and gap["from_id"] in self.buffer:
                self.store.revoke_and_close_gap(gap["from_id"], "recovered from the stream")
            else:
                return
        while self.room() and (self.highest_seen + 1) in self.buffer:
            await self.process(self.buffer.pop(self.highest_seen + 1), delayed=False)
        for stale in [key for key in self.buffer if key <= self.highest_seen]:
            del self.buffer[stale]

    # ------------------------------------------------------------------ replay
    async def replay(self):
        """Catch up to a watermark fixed for this pass, one bounded idrange page at a
        time, flushing between pages. Errors are recorded and retried with backoff."""
        try:
            last = int((await self.rest.get("/summary"))["account"]["lastTransactionID"])
            watermark = max(last, self.broker_last)
            self.broker_last = watermark
            if self.highest_seen >= watermark:
                gap = self.store.open_gap()
                if gap is not None and gap["from_id"] <= self.highest_seen:
                    await self.gap_cleared()
            while self.highest_seen < watermark:
                if not self.room():
                    self.needs_replay = True
                    return
                if not await self.gap_cleared():
                    self.next_replay_at = self.clock() + self.config.gap_retry_seconds
                    return
                if self.highest_seen >= watermark:
                    break
                if not await self.replay_page(watermark):
                    self.next_replay_at = self.clock() + self.config.gap_retry_seconds
                    return
                await self.flush_ready()
                await asyncio.sleep(0)  # let the reader and delivery run between pages
            self.needs_replay = False
            self.next_replay_at = 0.0
            self.replay_backoff.reset()
            self.store.set_many({"replay_error": None, "replay_error_since_ms": None})
        except REPLAY_ERRORS as exc:
            if self.store.get_meta("replay_error_since_ms") is None:
                self.store.set_meta("replay_error_since_ms", now_ms())
            self.store.set_meta("replay_error", type(exc).__name__)
            self.next_replay_at = self.clock() + self.replay_backoff.next()
            log.warning("replay_failed error=%s", type(exc).__name__)

    async def replay_page(self, watermark: int) -> bool:
        """Process highest+1 .. page end in order. False if a gap opened.
        On HTTP 416 the page is halved, down to a single ID, which is then read with a
        per-ID lookup; a 416 never turns existing transactions into a gap."""
        start = self.highest_seen + 1
        if start > watermark:
            return True
        end = min(watermark, start + self.config.replay_page - 1)
        while True:
            try:
                page = await self.rest.get(
                    "/transactions/idrange", **{"from": str(start), "to": str(end)}
                )
                rows = {int(row["id"]): row for row in page.get("transactions") or []}
                break
            except BrokerError as exc:
                if exc.status != 416:
                    raise
                if end > start:
                    end = start + (end - start) // 2
                    continue
                rows = {}  # a single refused ID: the per-ID lookup below decides
                break
        for tx_id in range(start, end + 1):
            row = rows.get(tx_id) or self.buffer.pop(tx_id, None) or await self.lookup(tx_id)
            if row is None:
                if self.store.is_skipped(tx_id):
                    # An operator already authorized skipping it (e.g. before a restart).
                    self.highest_seen = tx_id
                    self.advance()
                    continue
                # Only this ID is confirmed missing (per-ID lookup said so); later IDs
                # are checked on their own and open their own gaps if needed.
                await self.open_gap(tx_id, tx_id, "not served by idrange or per-ID lookup")
                return False
            await self.process(row, delayed=True)
        return True

    async def lookup(self, tx_id: int):
        """Per-ID corroboration before anything is called missing."""
        try:
            return (await self.rest.get(f"/transactions/{tx_id}"))["transaction"]
        except BrokerError as exc:
            if exc.status in (404, 416):
                return None
            raise

    async def open_gap(self, from_id: int, to_id: int, reason: str):
        if self.store.open_gap_range(from_id, to_id, reason):
            log.warning("transaction_gap from=%s to=%s reason=%s", from_id, to_id, reason)
            subject = f"oanda-listener: transactions {from_id}-{to_id} are missing (gap held)"
            body = "\n".join(
                [
                    f"OANDA did not return transactions {from_id} to {to_id} ({reason}).",
                    "The listener holds its checkpoint before them and will keep retrying.",
                    "Events after the gap wait until it is resolved. An operator can check",
                    f"get_transactions(since_id={from_id - 1}) and, only if they are truly",
                    f"absent, run: oanda-listener skip-gap --from {from_id} --to {to_id}",
                ]
            )
            # Incidents reach every subscriber, whatever its filters, at Priority 0.
            recipients = self.store.recipients(set(), set(), every=True)
            self.store.commit_group(
                [],
                recipients,
                subject,
                body,
                None,
                f"oanda-gap-{from_id}",
                priority=PRIORITY_CRITICAL,
                kind="listener",
            )

    def _apply_skip_atomically(self, gap: dict, final_to_id: int, resolution: str) -> bool:
        """Commit gap close/shrink, `last_skipped_range`, and safe checkpoint in one
        atomic SQLite transaction, then prune buffer and advance in-memory `highest_seen`."""
        pending = self.grouper.pending_ids()
        checkpoint = min(pending) - 1 if pending else final_to_id
        applied = self.store.apply_skipped_gap(gap["from_id"], final_to_id, resolution, checkpoint)
        if not applied:
            return False
        for stale in [key for key in self.buffer if key <= final_to_id]:
            del self.buffer[stale]
        self.highest_seen = max(self.highest_seen, final_to_id)
        return True

    async def gap_cleared(self) -> bool:
        """True when no gap blocks the next ID: recovered from OANDA, or skipped by an
        operator. Never skips on its own."""
        gap = self.store.open_gap()
        if gap is None:
            return True
        next_id = self.highest_seen + 1
        if gap["from_id"] > next_id:
            # Opened past the in-memory position (e.g. after a reconnect): replay will
            # re-evaluate the IDs before it.
            return True
        if gap["from_id"] < next_id:
            # Already-passed or partially-passed open gap (e.g. crash recovery).
            if gap["to_id"] <= self.highest_seen:
                if gap["skip_authorized_ms"]:
                    return self._apply_skip_atomically(gap, gap["to_id"], "skipped by operator")
                self.store.close_gap(gap["from_id"], "already passed")
                return True
            if not gap["skip_authorized_ms"]:
                self.store.close_gap(gap["from_id"], "already passed")
                return True
            in_range = sorted(k for k in self.buffer if next_id <= k <= gap["to_id"])
            if in_range:
                shrunk_to = in_range[0] - 1
                return self._apply_skip_atomically(
                    gap,
                    shrunk_to,
                    "skipped by operator (shrunk before buffered transaction)",
                )
            return self._apply_skip_atomically(gap, gap["to_id"], "skipped by operator")

        if gap["skip_authorized_ms"]:
            in_range = sorted(k for k in self.buffer if gap["from_id"] <= k <= gap["to_id"])
            if in_range:
                first_buffered = in_range[0]
                if first_buffered == gap["from_id"]:
                    self.store.revoke_and_close_gap(gap["from_id"], "recovered from the stream")
                    return True
                shrunk_to = first_buffered - 1
                return self._apply_skip_atomically(
                    gap,
                    shrunk_to,
                    "skipped by operator (shrunk before buffered transaction)",
                )
            return self._apply_skip_atomically(gap, gap["to_id"], "skipped by operator")
        if await self.lookup(gap["from_id"]) is not None:
            self.store.close_gap(gap["from_id"], "recovered")
            return True
        return False

    # ------------------------------------------------------------------ processing
    async def process(self, tx: dict, delayed: bool):
        """Every await happens BEFORE any state changes, so a cancellation at any await
        leaves this transaction unprocessed (it is replayed), never half-applied."""
        tx_id = int(tx["id"])
        if tx_id != self.highest_seen + 1:
            raise RuntimeError(f"out-of-order transaction {tx_id} after {self.highest_seen}")
        late = delayed or is_late(tx.get("time"), self.config.delayed_after_seconds)
        event = classify(tx, self.orders, late)
        if event is not None and event.id in self.store.already_sent([event.id]):
            event = None
        if (
            event is not None
            and event.type == "ORDER_CANCEL"
            and (
                (not event.trade_ids and len(self.grouper.candidates(event)) > 1)
                or (
                    not (event.order and event.order.type)
                    and event.raw.get("reason") in {"CLIENT_REQUEST_REPLACED", "CLIENT_REQUEST"}
                )
            )
        ):
            # Resolve unknown cancel order type/price/trade before grouping so exit cancels
            # fold into exit_changed (and multi-group cancels pick the right trade).
            await self.resolve_order(event)
            if (
                event.order
                and normalize_exit_type(event.order.type) is not None
                and event.raw.get("reason") != "LINKED_TRADE_CLOSED"
            ):
                event.kinds = {"exit_changed"}
        # From here on: no awaits.
        self.orders.learn(tx)
        self.highest_seen = tx_id
        if event is None:
            self.advance()
            return
        self.grouper.add(
            event, separate=event.type in MARGIN_CALL_TYPES
        )  # still ambiguous -> it stays a separate message

    async def resolve_order(self, event):
        """Read-only lookup of a cancelled order's type, instrument and trade."""
        info = event.order or OrderInfo()
        if info.type:
            return
        try:
            order = (await self.rest.get(f"/orders/{broker_id(str(event.raw['orderID']))}"))[
                "order"
            ]
        except (BrokerError, SafetyError, KeyError, httpx.HTTPError):
            return
        raw_type = order.get("type")
        norm_type = normalize_exit_type(raw_type) or raw_type
        info = OrderInfo(
            norm_type,
            order.get("instrument"),
            str(order["tradeID"]) if order.get("tradeID") is not None else None,
            price=str(order["price"]) if order.get("price") is not None else None,
            distance=str(order["distance"]) if order.get("distance") is not None else None,
        )
        self.orders.remember(str(event.raw.get("orderID")), info)
        event.order = info
        event.instrument = event.instrument or info.instrument
        if info.trade_id:
            event.trade_ids.add(str(info.trade_id))
            if event.instrument is None:
                event.instrument = self.orders.instrument_for_trade(info.trade_id)

    async def describe_cancelled_order(self, event):
        """Best-effort read-only lookup of the cancelled order's trade and instrument."""
        await self.resolve_order(event)
        info = event.order or OrderInfo()
        if event.instrument or not info.trade_id:
            return
        try:
            trade = (await self.rest.get(f"/trades/{broker_id(str(info.trade_id))}"))["trade"]
        except (BrokerError, SafetyError, KeyError, httpx.HTTPError):
            return
        info.instrument = trade.get("instrument")
        event.instrument = info.instrument

    async def describe_exit_event(self, event):
        """Best-effort read-only lookup of instrument for an exit event missing it."""
        if event.instrument or not event.trade_ids:
            return
        tid = next(iter(event.trade_ids))
        known = self.orders.instrument_for_trade(tid)
        if known:
            event.instrument = known
            return
        try:
            trade = (await self.rest.get(f"/trades/{broker_id(str(tid))}"))["trade"]
        except (BrokerError, SafetyError, KeyError, httpx.HTTPError):
            return
        instr = trade.get("instrument")
        if instr:
            self.orders.remember_trade_instrument(tid, instr)
            event.instrument = instr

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

    @staticmethod
    def _group_priority_and_kind(group: Group) -> tuple[int, str]:
        if "margin_call" in group.kinds:
            return PRIORITY_CRITICAL, "margin_call"
        if "margin_closeout" in group.kinds:
            return PRIORITY_CRITICAL, "margin_closeout"
        return PRIORITY_HIGH, "tx"

    def _has_room_for(self, priority: int, recipient_count: int) -> bool:
        if recipient_count <= 0:
            return True
        if priority == PRIORITY_CRITICAL:
            return self.store.critical_outbox_room(recipient_count) >= recipient_count
        return self.store.outbox_room() >= recipient_count

    async def flush_ready(self):
        """Commit ready groups. A group stays in the grouper (holding the checkpoint
        below it) until its outbox rows, sent IDs and checkpoint commit together.
        Priority 0 groups (margin calls / margin closeouts) flush first and use the
        critical outbox reserve so fills or alerts never block emergencies."""
        ready = sorted(
            self.grouper.ready(),
            key=lambda g: (self._group_priority_and_kind(g)[0], min(g.ids)),
        )
        for group in ready:
            for event in group.events:
                if event.type == "ORDER_CANCEL" and not event.instrument:
                    await self.describe_cancelled_order(event)
                elif event.type in EXIT_ORDER_TYPES and not event.instrument:
                    await self.describe_exit_event(event)
            recipients = self.store.recipients(group.kinds, group.instruments)
            priority, kind = self._group_priority_and_kind(group)
            if recipients and not self._has_room_for(priority, len(recipients)):
                if priority == PRIORITY_CRITICAL:
                    continue
                return  # backpressure: keep it pending; the checkpoint stays below it
            self.store.commit_group(
                group.ids,
                recipients,
                subject_for(group, self.currency),
                body_for(group, self.currency),
                self.safe_checkpoint(excluding=group),
                group.event_id,
                priority=priority,
                kind=kind,
            )
            self.grouper.remove(group)
            await self._check_group_unprotected_trades(group)


async def ticker(interval, action, stop: asyncio.Event, sleep=asyncio.sleep):
    while not stop.is_set():
        try:
            await action()
        except Exception:  # noqa: BLE001 - a ticker must survive one bad pass
            log.exception("ticker_failed action=%s", getattr(action, "__name__", "?"))
        await sleep(interval)


def prepare_store(settings, config: ListenerConfig) -> Store:
    """The listener's startup: create, open, or migrate (v1/v2 -> v3) the database bound to
    this environment and account, persist running capacities (refused if subscriptions
    exceed max_outbox), and seed the configured default subscription."""
    store = Store(
        config.db_path,
        binding=(settings.environment, settings.account_id),
        create=True,
        migrate=True,
    )
    try:
        store.set_capacity(config.max_outbox, config.max_alert_outbox)
        store.seed_default_subscription(config.default_bot, config.default_chat)
    except BaseException:
        store.close()
        raise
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
        await deliver_due(store, delivery, alert_ttl_hours=config.alert_outbox_ttl_hours)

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
