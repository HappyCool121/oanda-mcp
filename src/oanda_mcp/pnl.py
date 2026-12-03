"""Trading-day windows and exact Decimal period P&L from OANDA transactions.

Never uses cumulative lifetime account["pl"] for daily loss or session summaries.
"""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .client import BrokerError, OANDAClient
from .pricing import dec
from .safety import SafetyError, broker_id

PNL_TRANSACTION_TYPES = "ORDER_FILL,DAILY_FINANCING,DIVIDEND_ADJUSTMENT"


def _load_zone(tz_name: str) -> ZoneInfo:
    if not isinstance(tz_name, str) or not tz_name.strip():
        raise SafetyError("Timezone name must be non-empty")
    try:
        return ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, KeyError, ValueError):
        raise SafetyError(f"Invalid timezone: {tz_name}") from None


def _reset_instant_utc(day: date, tz: ZoneInfo, reset_hour: int) -> datetime:
    return datetime(day.year, day.month, day.day, reset_hour, 0, 0, tzinfo=tz).astimezone(UTC)


def format_rfc3339(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def parse_utc_timestamp(value: str | datetime, field_name: str) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise SafetyError(f"Invalid {field_name} timestamp")
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            raise SafetyError(f"Invalid {field_name} timestamp") from None
    else:
        raise SafetyError(f"Invalid {field_name} timestamp")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def trading_day_start(now: datetime, tz_name: str, reset_hour: int) -> datetime:
    """Return the most recent reset_hour:00:00 in tz_name at or before now, in UTC."""
    if now.tzinfo is None:
        raise SafetyError("now must be timezone-aware")
    if not 0 <= reset_hour <= 23:
        raise SafetyError(f"Invalid reset hour: {reset_hour}")
    tz = _load_zone(tz_name)
    now_utc = now.astimezone(UTC)
    local_date = now_utc.astimezone(tz).date()
    candidate = _reset_instant_utc(local_date, tz, reset_hour)
    if candidate > now_utc:
        candidate = _reset_instant_utc(local_date - timedelta(days=1), tz, reset_hour)
    return candidate


def default_summary_window(
    now: datetime, tz_name: str, reset_hour: int
) -> tuple[datetime, datetime, str]:
    """Choose the default daily summary window around the FX session rollover.

    Within 3 hours after a rollover (e.g. 06:30 SGT right after 17:00 NY close),
    return the just-completed 24h FX session (stepping back over weekend rollovers
    to Friday's completed session). Otherwise return [prev_rollover, now].
    """
    if now.tzinfo is None:
        raise SafetyError("now must be timezone-aware")
    tz = _load_zone(tz_name)
    now_utc = now.astimezone(UTC)
    prev_rollover = trading_day_start(now_utc, tz_name, reset_hour)
    if now_utc - prev_rollover < timedelta(hours=3):
        end_local_date = prev_rollover.astimezone(tz).date()
        if end_local_date.weekday() == 5:  # Saturday -> Friday
            end_local_date -= timedelta(days=1)
        elif end_local_date.weekday() == 6:  # Sunday -> Friday
            end_local_date -= timedelta(days=2)
        session_end = _reset_instant_utc(end_local_date, tz, reset_hour)
        session_start = _reset_instant_utc(end_local_date - timedelta(days=1), tz, reset_hour)
        return session_start, session_end, "completed_session"
    return prev_rollover, now_utc, "current_session"


def compute_daily_loss(net_realized_pl: Decimal, unrealized_pl: Decimal, mode: str) -> Decimal:
    if mode == "realized":
        return max(Decimal("0"), -net_realized_pl)
    if mode == "realized_plus_unrealized_drawdown":
        return max(Decimal("0"), -(net_realized_pl + min(unrealized_pl, Decimal("0"))))
    if mode == "net_daily":
        return max(Decimal("0"), -(net_realized_pl + unrealized_pl))
    raise SafetyError(f"Unsupported daily loss mode: {mode}")


def _opt_dec(tx: dict, field: str) -> Decimal:
    value = tx.get(field)
    if value is None:
        return Decimal("0")
    try:
        return dec(value)
    except (ArithmeticError, SafetyError):
        raise SafetyError(f"Invalid numeric field {field} in broker transaction") from None


def _opt_fee_dec(tx: dict, field: str) -> Decimal:
    # OANDA v20 represents charged fees (commission, guaranteedExecutionFee) as
    # non-negative quantities that reduce account balance.
    value = _opt_dec(tx, field)
    if value < 0:
        raise SafetyError(f"Unexpected negative fee in broker transaction field {field}")
    return value


def _normalize_fill(
    tx: dict,
    pl: Decimal,
    financing: Decimal,
    commission: Decimal,
    guaranteed_fee: Decimal,
    *,
    bot: str | None = None,
    strategy: str | None = None,
) -> dict:
    trade_opened = tx.get("tradeOpened")
    trades_closed = tx.get("tradesClosed")
    trade_reduced = tx.get("tradeReduced")
    return {
        "id": tx.get("id"),
        "time": tx.get("time"),
        "instrument": tx.get("instrument"),
        "units": tx.get("units"),
        "price": tx.get("price"),
        "reason": tx.get("reason"),
        "order_id": tx.get("orderID"),
        "pl": str(pl),
        "financing": str(financing),
        "commission": str(commission),
        "guaranteed_execution_fee": str(guaranteed_fee),
        "bot": bot,
        "strategy": strategy,
        "trade_opened_id": trade_opened.get("tradeID") if isinstance(trade_opened, dict) else None,
        "trades_closed_ids": (
            [
                item["tradeID"]
                for item in trades_closed
                if isinstance(item, dict) and item.get("tradeID")
            ]
            if isinstance(trades_closed, list)
            else []
        ),
        "trade_reduced_id": (
            trade_reduced.get("tradeID") if isinstance(trade_reduced, dict) else None
        ),
    }


def _empty_result() -> dict:
    zero = Decimal("0")
    return {
        "trading_pl": zero,
        "financing": zero,
        "commission": zero,
        "guaranteed_execution_fee": zero,
        "dividend_adjustment": zero,
        "net_realized_pl": zero,
        "fill_count": 0,
        "opening_fills": 0,
        "closing_fills": 0,
        "winning_closes": 0,
        "losing_closes": 0,
        "fills": [],
        "truncated": False,
    }


async def _fetch_period_pnl_impl(
    client: OANDAClient,
    start_utc: datetime,
    end_utc: datetime,
    max_pages: int,
    fail_on_truncation: bool,
    bot_filter: str | None = None,
    strategy_filter: str | None = None,
) -> dict:
    from .autonomy import extract_fill_tags

    if start_utc.tzinfo is None or end_utc.tzinfo is None:
        raise SafetyError("start_utc and end_utc must be timezone-aware")
    start_utc = start_utc.astimezone(UTC)
    end_utc = end_utc.astimezone(UTC)
    if start_utc > end_utc:
        raise SafetyError("start_utc must not be after end_utc")
    if max_pages < 1:
        raise SafetyError("max_pages must be >= 1")
    if start_utc == end_utc:
        return _empty_result()

    summary = await client.get(
        "/transactions",
        **{
            "from": format_rfc3339(start_utc),
            "to": format_rfc3339(end_utc),
            "type": PNL_TRANSACTION_TYPES,
            "pageSize": 1000,
        },
    )
    pages = summary.get("pages")
    if pages is None:
        pages = []
    if not isinstance(pages, list):
        raise SafetyError("Malformed /transactions response: pages must be a list")
    raw_count = summary.get("count")
    if raw_count is not None:
        try:
            count_int = int(raw_count)
        except (TypeError, ValueError):
            raise SafetyError("Malformed /transactions response: invalid count") from None
        if count_int > 0 and not pages:
            raise SafetyError("Malformed /transactions response: non-zero count with empty pages")

    truncated = len(pages) > max_pages
    if truncated and fail_on_truncation:
        raise SafetyError(
            f"Daily transaction history exceeds {max_pages} pages; refusing unsafe daily P&L check"
        )

    trading_pl = Decimal("0")
    financing = Decimal("0")
    commission = Decimal("0")
    guaranteed_execution_fee = Decimal("0")
    dividend_adjustment = Decimal("0")
    fill_count = 0
    opening_fills = 0
    closing_fills = 0
    winning_closes = 0
    losing_closes = 0
    fills: list[dict] = []
    seen_ids: set[str] = set()
    trade_tags: dict[str, tuple[str | None, str | None]] = {}
    tag_filtering = bot_filter is not None or strategy_filter is not None

    for page_url in pages[:max_pages]:
        if not isinstance(page_url, str):
            raise SafetyError("Malformed /transactions page URL")
        query = parse_qs(urlparse(page_url).query)
        if not query.get("from") or not query.get("to"):
            raise SafetyError("Malformed /transactions page bounds")
        page_params = {
            "from": broker_id(query["from"][0]),
            "to": broker_id(query["to"][0]),
            "type": PNL_TRANSACTION_TYPES,
        }
        page = await client.get("/transactions/idrange", **page_params)
        rows = page.get("transactions")
        if rows is None:
            rows = []
        if not isinstance(rows, list):
            raise SafetyError("Malformed /transactions/idrange response")
        for tx in rows:
            if not isinstance(tx, dict):
                raise SafetyError("Malformed transaction entry")
            tx_id = tx.get("id")
            if tx_id is not None:
                tx_id_str = str(tx_id)
                if tx_id_str in seen_ids:
                    continue
                seen_ids.add(tx_id_str)
            tx_type = tx.get("type")
            if tx_type == "ORDER_FILL":
                fill_bot, fill_strategy = extract_fill_tags(tx)
                trade_opened = tx.get("tradeOpened")
                if isinstance(trade_opened, dict) and trade_opened.get("tradeID"):
                    tid_open = str(trade_opened["tradeID"])
                    if fill_bot is not None or fill_strategy is not None:
                        trade_tags[tid_open] = (fill_bot, fill_strategy)
                if fill_bot is None or fill_strategy is None:
                    related_ids: list[str] = []
                    reduced = tx.get("tradeReduced")
                    if isinstance(reduced, dict) and reduced.get("tradeID"):
                        related_ids.append(str(reduced["tradeID"]))
                    closed = tx.get("tradesClosed")
                    if isinstance(closed, list):
                        for item in closed:
                            if isinstance(item, dict) and item.get("tradeID"):
                                related_ids.append(str(item["tradeID"]))
                    for rid in related_ids:
                        if rid in trade_tags:
                            tb, ts = trade_tags[rid]
                            if fill_bot is None:
                                fill_bot = tb
                            if fill_strategy is None:
                                fill_strategy = ts
                            if fill_bot is not None and fill_strategy is not None:
                                break
                if bot_filter is not None and fill_bot != bot_filter:
                    continue
                if strategy_filter is not None and fill_strategy != strategy_filter:
                    continue
                pl = _opt_dec(tx, "pl")
                fin = _opt_dec(tx, "financing")
                comm = _opt_fee_dec(tx, "commission")
                gfee = _opt_fee_dec(tx, "guaranteedExecutionFee")
                trading_pl += pl
                financing += fin
                commission += comm
                guaranteed_execution_fee += gfee
                fill_count += 1
                is_open = bool(tx.get("tradeOpened"))
                is_close = (
                    bool(tx.get("tradesClosed"))
                    or bool(tx.get("tradeReduced"))
                    or (not is_open and pl != 0)
                )
                if is_open:
                    opening_fills += 1
                if is_close:
                    closing_fills += 1
                    if pl > 0:
                        winning_closes += 1
                    elif pl < 0:
                        losing_closes += 1
                fills.append(
                    _normalize_fill(tx, pl, fin, comm, gfee, bot=fill_bot, strategy=fill_strategy)
                )
            elif tx_type == "DAILY_FINANCING":
                if not tag_filtering:
                    financing += _opt_dec(tx, "financing")
            elif tx_type == "DIVIDEND_ADJUSTMENT":
                if not tag_filtering:
                    dividend_adjustment += _opt_dec(tx, "dividendAdjustment")

    net_realized_pl = (
        trading_pl + financing + dividend_adjustment - commission - guaranteed_execution_fee
    )
    return {
        "trading_pl": trading_pl,
        "financing": financing,
        "commission": commission,
        "guaranteed_execution_fee": guaranteed_execution_fee,
        "dividend_adjustment": dividend_adjustment,
        "net_realized_pl": net_realized_pl,
        "fill_count": fill_count,
        "opening_fills": opening_fills,
        "closing_fills": closing_fills,
        "winning_closes": winning_closes,
        "losing_closes": losing_closes,
        "fills": fills,
        "truncated": truncated,
    }


async def fetch_period_pnl(
    client: OANDAClient,
    start_utc: datetime,
    end_utc: datetime,
    max_pages: int = 20,
    fail_on_truncation: bool = True,
    *,
    bot: str | None = None,
    strategy: str | None = None,
) -> dict:
    """Fetch and sum exact Decimal realized P&L across a UTC period."""
    from .autonomy import validate_bot_name, validate_strategy

    bot_filter = validate_bot_name(bot) if bot is not None else None
    strategy_filter = validate_strategy(strategy) if strategy is not None else None
    try:
        return await _fetch_period_pnl_impl(
            client,
            start_utc,
            end_utc,
            max_pages=max_pages,
            fail_on_truncation=fail_on_truncation,
            bot_filter=bot_filter,
            strategy_filter=strategy_filter,
        )
    except SafetyError:
        raise
    except BrokerError:
        if fail_on_truncation:
            raise SafetyError(
                "Failed to read daily P&L transactions from broker; refusing unsafe trade"
            ) from None
        raise
    except (ArithmeticError, KeyError, IndexError, TypeError, ValueError):
        raise SafetyError("Failed to parse broker P&L transactions; refusing unsafe trade") from (
            None
        )
