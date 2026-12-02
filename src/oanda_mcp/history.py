"""Read-only transaction and closed-trade history. Never calls a write endpoint."""

import re
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlparse

from .client import BrokerError, OANDAClient
from .safety import SafetyError, broker_id

MAX_LIMIT = 1000
IDRANGE_CHUNK = 1000  # OANDA serves at most 1000 transactions per idrange call


class ReplayUnavailable(RuntimeError):
    """OANDA refused (HTTP 416) to serve the requested transaction range."""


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
    """Every transaction after since_id, oldest first, paging sinceid until caught up.
    If sinceid answers HTTP 416 (range not satisfiable), fall back to explicit idrange
    pages up to the account's last transaction ID; if that is refused too, raise
    ReplayUnavailable instead of looping on the same cursor."""
    params = {"id": broker_id(str(since_id))}
    type_filter = _types(types)
    if type_filter:
        params["type"] = type_filter
    collected, last_id, cursor = [], None, params["id"]
    while True:
        try:
            page = await client.get("/transactions/sinceid", **{**params, "id": cursor})
        except BrokerError as exc:
            if exc.status != 416:
                raise
            rows, last_id = await transactions_by_idrange(client, cursor, None, type_filter)
            collected.extend(rows)
            break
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
    if limit is not None:
        collected = collected[:limit]
    return collected, last_id


async def transactions_by_idrange(client: OANDAClient, after_id, to_id=None, type_filter=None):
    """Transactions after_id+1 .. to_id (default: the account's last ID), via idrange."""
    if to_id is None:
        to_id = (await client.get("/summary"))["account"]["lastTransactionID"]
    start, end = int(broker_id(str(after_id))) + 1, int(broker_id(str(to_id)))
    collected = []
    while start <= end:
        stop = min(end, start + IDRANGE_CHUNK - 1)
        params = {"from": str(start), "to": str(stop)}
        if type_filter:
            params["type"] = type_filter
        try:
            page = await client.get("/transactions/idrange", **params)
        except BrokerError as exc:
            if exc.status == 416:
                raise ReplayUnavailable(f"OANDA cannot serve transactions {start}-{stop}") from None
            raise
        collected.extend(page.get("transactions") or [])
        start = stop + 1
    return collected, str(end)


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


async def get_trade_history(client: OANDAClient, instrument_name=None, count=50):
    if not 1 <= int(count) <= 500:
        raise SafetyError("count must be between 1 and 500")
    params = {"state": "CLOSED", "count": int(count)}
    if instrument_name:
        params["instrument"] = instrument_name
    raw = await client.get("/trades", **params)
    trades = []
    for item in raw.get("trades") or []:
        units = item.get("initialUnits")
        trades.append(
            {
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
            }
        )
    return {"trades": trades, "count": len(trades)}
