"""Fakes shared by the real-time listener tests."""

import asyncio
from contextlib import asynccontextmanager


def fill(
    id_,
    *,
    reason="TAKE_PROFIT_ORDER",
    trade="42",
    batch=None,
    units="-1",
    price="1.09009",
    pl="0.0040",
    instrument="EUR_USD",
    time="2026-01-01T10:00:00.123456789Z",
    opened=False,
):
    tx = {
        "id": str(id_),
        "type": "ORDER_FILL",
        "time": time,
        "batchID": str(batch or id_),
        "orderID": str(int(id_) - 1),
        "instrument": instrument,
        "units": units,
        "price": price,
        "reason": reason,
        "pl": pl,
        "financing": "0.0000",
        "accountBalance": "99999.1234",
        "accountID": "001-SECRET-ACCOUNT",
        "userID": 777,
    }
    if opened:
        tx["tradeOpened"] = {"tradeID": trade, "units": units, "price": price}
    else:
        tx["tradesClosed"] = [{"tradeID": trade, "units": units, "realizedPL": pl, "price": price}]
    return tx


def cancel(id_, order_id, *, reason="LINKED_TRADE_CLOSED", batch=None, time=None):
    return {
        "id": str(id_),
        "type": "ORDER_CANCEL",
        "time": time or "2026-01-01T10:00:00.2Z",
        "batchID": str(batch or id_),
        "orderID": str(order_id),
        "reason": reason,
        "accountID": "001-SECRET-ACCOUNT",
    }


def stop_loss_order(id_, trade="42", batch=None):
    return {
        "id": str(id_),
        "type": "STOP_LOSS_ORDER",
        "time": "2026-01-01T09:00:00Z",
        "batchID": str(batch or id_),
        "tradeID": trade,
        "price": "1.08",
        "reason": "ON_FILL",
    }


def heartbeat(last_id="100"):
    return {"type": "HEARTBEAT", "lastTransactionID": str(last_id), "time": "2026-01-01T10:00Z"}


class FakeClock:
    def __init__(self, start=1000.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class FakeResponse:
    def __init__(self, lines, status_code=200, hang=False):
        self.lines = lines
        self.status_code = status_code
        self.hang = hang

    async def aiter_lines(self):
        import json

        for line in self.lines:
            if callable(line):
                result = line()
                if asyncio.iscoroutine(result):
                    await result
                continue
            yield line if isinstance(line, str) else json.dumps(line)
        if self.hang:
            await asyncio.sleep(3600)


class FakeStreamHTTP:
    """Each stream() call consumes the next scripted FakeResponse (or raises it)."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.urls = []
        self.headers = []

    @asynccontextmanager
    async def stream(self, method, url, headers=None, params=None):
        assert method == "GET"
        self.urls.append((url, params))
        self.headers.append(headers)
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        yield response

    async def aclose(self):
        pass


BINDING = ("practice", "test-account")


def store_at(path, binding=BINDING):
    """Create (or reopen) a listener database bound like the test settings."""
    from oanda_mcp.realtime.store import Store

    return Store(path, binding=binding, create=True)
