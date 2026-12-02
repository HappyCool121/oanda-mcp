"""Completed-candle reference prices, quote freshness, Decimal rounding."""

from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal

from .client import OANDAClient
from .instruments import instrument_path
from .models import CandleQuery, InstrumentSpec, RelativeEntry
from .safety import SafetyError


def dec(value) -> Decimal:
    result = Decimal(str(value))
    if not result.is_finite():
        raise SafetyError("Non-finite broker number")
    return result


def round_price(value: Decimal, precision: int) -> Decimal:
    return value.quantize(Decimal(1).scaleb(-precision), rounding=ROUND_HALF_UP)


def timestamp(value: str) -> datetime:
    # datetime accepts OANDA nanoseconds, truncating to microseconds.
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise SafetyError("Broker timestamp has no timezone")
    return result


def require_fresh(quote: dict, now=None, max_age=None):
    aged_during_validation = False
    if now is not None and max_age is not None:
        age = (now - timestamp(quote["timestamp"])).total_seconds()
        aged_during_validation = age > max_age or age < -5
    if quote["stale"] or aged_during_validation:
        raise SafetyError("Stale market data; request a fresh prepare")
    if not quote["tradeable"]:
        raise SafetyError("Instrument is not tradeable")


async def price(client: OANDAClient, spec: InstrumentSpec, now=None):
    raw = await client.get("/pricing", instruments=spec.name, includeHomeConversions="true")
    rows = [p for p in raw.get("prices", []) if p["instrument"] == spec.name]
    if len(rows) != 1 or not rows[0].get("bids") or not rows[0].get("asks"):
        raise SafetyError("No executable bid/ask for requested instrument")
    item = rows[0]
    bid, ask = dec(item["bids"][0]["price"]), dec(item["asks"][0]["price"])
    if not 0 < bid <= ask:
        raise SafetyError("Invalid bid/ask")
    age = ((now or datetime.now(UTC)) - timestamp(item["time"])).total_seconds()
    return {
        "instrument": spec.name,
        "bid": bid,
        "ask": ask,
        "mid": (bid + ask) / 2,
        "spread": ask - bid,
        "timestamp": item["time"],
        "age_seconds": age,
        "stale": age > client.settings.stale_data_seconds or age < -5,
        "tradeable": item.get("tradeable", item.get("status") == "tradeable"),
        "home_conversions": raw.get("homeConversions", []),
    }


async def candles(client: OANDAClient, spec: InstrumentSpec, query: CandleQuery):
    granularity = query.granularity or client.settings.default_granularity
    params = {"granularity": granularity, "price": query.price}
    if query.from_time:
        params.update({"from": query.from_time.isoformat(), "to": query.to.isoformat()})
    else:
        params["count"] = query.count or 100
    raw = await client.request("GET", instrument_path(spec.name), params=params)
    key = {"M": "mid", "B": "bid", "A": "ask"}[query.price]
    completed, returned = [], []
    for item in raw.get("candles", []):
        bar = {
            "time": item["time"],
            "complete": bool(item["complete"]),
            "volume": item.get("volume", 0),
            **{
                name: dec(item[key][short])
                for name, short in (("open", "o"), ("high", "h"), ("low", "l"), ("close", "c"))
            },
        }
        if bar["complete"]:
            completed.append(bar)
        if bar["complete"] or query.include_incomplete:
            returned.append(bar)
    completed.sort(key=lambda c: timestamp(c["time"]))
    returned.sort(key=lambda c: timestamp(c["time"]))
    last = completed[-1] if completed else None
    previous = completed[-query.previous_n :]
    return {
        "instrument": spec.name,
        "granularity": granularity,
        "price": query.price,
        "candles": returned,
        "last_completed": last,
        "previous_n": query.previous_n,
        "previous_n_available": len(previous),
        "previous_n_high": max((c["high"] for c in previous), default=None),
        "previous_n_low": min((c["low"] for c in previous), default=None),
        "incomplete_dropped": len(raw.get("candles", [])) - len(returned),
    }


async def reference(client: OANDAClient, spec: InstrumentSpec, entry: RelativeEntry):
    daily = entry.kind.startswith("yesterday_")
    query = CandleQuery(
        granularity="D" if daily else (entry.granularity or client.settings.default_granularity),
        count=3,
    )
    data = await candles(client, spec, query)
    bar = data["last_completed"]
    if not bar:
        raise SafetyError("No completed candle available for entry reference")
    # 'Yesterday' means last completed OANDA daily session, not a UTC calendar day.
    field = (
        "low"
        if entry.kind.endswith("low")
        else ("high" if entry.kind.endswith("high") else "close")
    )
    value = round_price(bar[field] * (1 + entry.offset_pct / 100), spec.display_precision)
    return value, {
        "kind": entry.kind,
        "granularity": query.granularity,
        "candle_time": bar["time"],
        "raw_price": bar[field],
        "offset_pct": entry.offset_pct,
    }
