"""Read-only transaction and closed-trade history. Never calls a write endpoint."""

import re
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlparse

from .autonomy import parse_client_extensions, validate_bot_name, validate_strategy
from .client import OANDAClient
from .safety import SafetyError, broker_id

MAX_LIMIT = 1000
MAX_TRADE_HISTORY_PAGES = 10


# Transaction fields that describe an account's money or identity. They are never returned.
PRIVATE_FIELDS = {"accountBalance", "accountID", "userID", "accountNumber"}
TYPE_PATTERN = re.compile(r"[A-Z_]{1,64}")


def _types(types):
    if types is None:
        return None
    values = [types] if isinstance(types, str) else list(types)
    names = [value.strip().upper() for value in values if value and value.strip()]
    for name in names:
        if not TYPE_PATTERN.fullmatch(name):
            raise SafetyError(f"Invalid transaction type filter: {name}")
    return ",".join(names) or None


def _limit(limit):
    if not 1 <= int(limit) <= MAX_LIMIT:
        raise SafetyError(f"limit must be between 1 and {MAX_LIMIT}")
    return int(limit)


def _rfc3339(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def public_transaction(raw: dict) -> dict:
    return {key: value for key, value in raw.items() if key not in PRIVATE_FIELDS}


async def transactions_since(client: OANDAClient, since_id: str, types=None, limit=None):
    """Transactions after since_id, oldest first, paging sinceid until caught up or
    `limit` rows. A broker error (e.g. HTTP 416) is raised, never papered over."""
    params = {"id": broker_id(str(since_id))}
    type_filter = _types(types)
    if type_filter:
        params["type"] = type_filter
    collected, last_id, cursor = [], None, params["id"]
    while True:
        page = await client.get("/transactions/sinceid", **{**params, "id": cursor})
        rows = page.get("transactions") or []
        last_id = page.get("lastTransactionID", last_id)
        if not rows:
            break
        collected.extend(rows)
        if limit is not None and len(collected) >= limit:
            return collected[:limit], last_id
        newest = max(int(row["id"]) for row in rows)
        if newest <= int(cursor) or (last_id and newest >= int(last_id)):
            break
        cursor = str(newest)
    return collected, last_id


async def transactions_in_range(client: OANDAClient, start, end=None, types=None, limit=100):
    params = {"from": _rfc3339(start)}
    if end is not None:
        params["to"] = _rfc3339(end)
    type_filter = _types(types)
    if type_filter:
        params["type"] = type_filter
    summary = await client.get("/transactions", **params)
    collected = []
    for page_url in summary.get("pages") or []:
        # Follow only the id range from OANDA's page URL, never the URL itself.
        query = parse_qs(urlparse(page_url).query)
        page_params = {
            "from": broker_id(query["from"][0]),
            "to": broker_id(query["to"][0]),
        }
        if type_filter:
            page_params["type"] = type_filter
        page = await client.get("/transactions/idrange", **page_params)
        collected.extend(page.get("transactions") or [])
        if len(collected) >= limit:
            break
    return collected[:limit], summary.get("lastTransactionID")


async def get_transactions(
    client: OANDAClient,
    since_id=None,
    start=None,
    end=None,
    types=None,
    limit=100,
):
    limit = _limit(limit)
    if (since_id is None) == (start is None):
        raise SafetyError("Give exactly one of since_id or a time range start")
    if end is not None and start is None:
        raise SafetyError("end requires start")
    if since_id is not None:
        rows, last_id = await transactions_since(client, str(since_id), types, limit)
    else:
        rows, last_id = await transactions_in_range(client, start, end, types, limit)
    next_since = max((int(row["id"]) for row in rows), default=None)
    if next_since is None:
        next_since = int(since_id) if since_id is not None else None
    return {
        "transactions": [public_transaction(row) for row in rows],
        "count": len(rows),
        "truncated": len(rows) >= limit,
        # Continue with since_id=next_since_id; never with the broker's high-water mark,
        # which would skip rows this limited page left out.
        "next_since_id": str(next_since) if next_since is not None else None,
        "broker_last_transaction_id": last_id,
    }


def _parse_timestamp(value, name: str) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise SafetyError(f"Invalid {name} timestamp")
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            raise SafetyError(f"Invalid {name} timestamp") from None
    else:
        raise SafetyError(f"Invalid {name} timestamp")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _format_trade(item: dict) -> dict:
    units = item.get("initialUnits")
    bot, strategy = parse_client_extensions(item.get("clientExtensions"))
    return {
        "trade_id": item.get("id"),
        "instrument": item.get("instrument"),
        "units": units,
        "direction": ("sell" if str(units).startswith("-") else "buy") if units else None,
        "open_price": item.get("price"),
        "close_price": item.get("averageClosePrice"),
        "realized_pl": item.get("realizedPL"),
        "financing": item.get("financing"),
        "open_time": item.get("openTime"),
        "close_time": item.get("closeTime"),
        "closing_transaction_ids": item.get("closingTransactionIDs", []),
        "bot": bot,
        "strategy": strategy,
    }


async def get_trade_history(
    client: OANDAClient,
    instrument_name=None,
    count=50,
    start=None,
    end=None,
    bot=None,
    strategy=None,
):
    if not 1 <= int(count) <= 500:
        raise SafetyError("count must be between 1 and 500")
    target_count = int(count)
    start_dt = _parse_timestamp(start, "start") if start is not None else None
    end_dt = _parse_timestamp(end, "end") if end is not None else None
    if start_dt is not None and end_dt is not None and start_dt > end_dt:
        raise SafetyError("start must not be after end")
    bot_filter = validate_bot_name(bot) if bot is not None else None
    strategy_filter = validate_strategy(strategy) if strategy is not None else None

    filtering = (
        start_dt is not None
        or end_dt is not None
        or bot_filter is not None
        or strategy_filter is not None
    )
    if not filtering:
        params = {"state": "CLOSED", "count": target_count}
        if instrument_name:
            params["instrument"] = instrument_name
        raw = await client.get("/trades", **params)
        trades = [_format_trade(item) for item in raw.get("trades") or []]
        return {"trades": trades, "count": len(trades), "truncated": False}

    page_size = 500
    before_id = None
    trades: list[dict] = []
    seen_ids: set[str] = set()
    truncated = False
    for page_idx in range(MAX_TRADE_HISTORY_PAGES):
        params = {"state": "CLOSED", "count": page_size}
        if instrument_name:
            params["instrument"] = instrument_name
        if before_id is not None:
            params["beforeID"] = before_id
        raw = await client.get("/trades", **params)
        batch = raw.get("trades") or []
        if not batch:
            break
        numeric_ids: list[int] = []
        for item in batch:
            tid = item.get("id")
            if tid is not None:
                tid_str = str(tid)
                if tid_str in seen_ids:
                    continue
                seen_ids.add(tid_str)
                if tid_str.isdigit():
                    numeric_ids.append(int(tid_str))
            if start_dt is not None or end_dt is not None:
                close_raw = item.get("closeTime")
                if close_raw is None:
                    continue
                close_dt = _parse_timestamp(close_raw, "closeTime")
                if start_dt is not None and close_dt < start_dt:
                    continue
                if end_dt is not None and close_dt > end_dt:
                    continue
            formatted = _format_trade(item)
            if bot_filter is not None and formatted["bot"] != bot_filter:
                continue
            if strategy_filter is not None and formatted["strategy"] != strategy_filter:
                continue
            trades.append(formatted)
            if len(trades) >= target_count:
                return {
                    "trades": trades[:target_count],
                    "count": target_count,
                    "truncated": False,
                }
        if len(batch) < page_size or not numeric_ids:
            break
        oldest = min(numeric_ids)
        if before_id is not None and oldest >= int(before_id):
            break
        if page_idx == MAX_TRADE_HISTORY_PAGES - 1:
            truncated = True
            break
        before_id = str(oldest)
    return {
        "trades": trades[:target_count],
        "count": len(trades[:target_count]),
        "truncated": truncated,
    }
