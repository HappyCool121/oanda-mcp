"""Official MCP SDK FastMCP stdio entry point. Stdout is protocol-only."""

from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from typing import Literal

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic_core import to_jsonable_python

from . import history
from .client import OANDAClient
from .config import Settings
from .logging_utils import configure_logging
from .models import CandleQuery, OrderIntent
from .service import TradingService


def create_server(settings: Settings | None = None):
    service = TradingService(OANDAClient(settings or Settings.from_env()))

    @asynccontextmanager
    async def lifespan(app):
        try:
            yield {"service": service}
        finally:
            await service.client.close()

    app = FastMCP(
        "OANDA execution (practice-first)",
        lifespan=lifespan,
        instructions=(
            "Execution only, not trading advice. Always show prepare_order's preview and exact "
            "payload to the user, ask explicit approval, then pass its token to place_order. "
            "Never infer consent or auto-confirm. Obtain explicit user approval before EVERY "
            "modify/cancel/close tool call too. A confirmation token is not proof of "
            "human identity."
        ),
    )
    read = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=True)
    write = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False)

    def clean(value):
        return to_jsonable_python(value)

    @app.tool(annotations=read)
    async def get_price(instrument: str | None = None) -> dict:
        """Get bid/ask/mid/spread/time; stale data is explicitly marked, never hidden."""
        return clean(await service.get_price(instrument))

    @app.tool(annotations=read)
    async def get_candles(query: CandleQuery) -> dict:
        """OHLC plus completed-candle helpers; query accepts count OR from/to, M/B/A."""
        return clean(await service.get_candles(query))

    @app.tool(annotations=read)
    async def get_instruments(instrument: str | None = None) -> dict:
        """Account-available specs; aliases resolve exactly or error, real names win conflicts."""
        return clean(await service.get_instruments(instrument))

    @app.tool(annotations=read)
    async def get_account() -> dict:
        """Balance/NAV/P&L, margin, currency and open trade/position counts."""
        return clean(await service.get_account())

    @app.tool(annotations=read)
    async def get_orders(instrument: str | None = None) -> dict:
        """Normalized pending orders, optionally filtered by exact instrument or alias."""
        return clean(await service.get_orders(instrument))

    @app.tool(annotations=read)
    async def get_positions(instrument: str | None = None) -> dict:
        """Open long/short positions with average prices, unrealized P&L and trade IDs."""
        return clean(await service.get_positions(instrument))

    @app.tool(annotations=read)
    async def get_transactions(
        since_id: str | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        types: list[str] | None = None,
        limit: int = 100,
    ) -> dict:
        """Account transactions after since_id OR in [start, end]; filter by OANDA types
        (e.g. ORDER_FILL, ORDER_CANCEL); limit 1-1000. Balance/account fields are removed."""
        return clean(
            await history.get_transactions(service.client, since_id, start, end, types, limit)
        )

    @app.tool(annotations=read)
    async def get_trade_history(instrument: str | None = None, count: int = 50) -> dict:
        """Closed trades, newest first, with realized P&L; optional instrument; count 1-500."""
        name = (await service.instruments.resolve(instrument))[0].name if instrument else None
        return clean(await history.get_trade_history(service.client, name, count))

    @app.tool(annotations=read)
    async def prepare_order(intent: OrderIntent) -> dict:
        """Read-only preview; never submits. Show preview and request user approval."""
        return clean(await service.orders.prepare(intent))

    @app.tool(annotations=write)
    async def place_order(confirmation_token: str) -> dict:
        """Only after explicit user approval: consume exact preview token and submit once."""
        return clean(await service.orders.place(confirmation_token))

    @app.tool(annotations=write)
    async def modify_order(
        order_id: str,
        entry_price: Decimal | None = None,
        take_profit: Decimal | None = None,
        stop_loss: Decimal | None = None,
        expires_at: datetime | None = None,
    ) -> dict:
        """User-approved amendment of pending LIMIT/STOP; validates revised exits/size/risk."""
        return clean(
            await service.modify_order(order_id, entry_price, take_profit, stop_loss, expires_at)
        )

    @app.tool(annotations=write)
    async def cancel_order(
        order_id: str | None = None,
        all_orders: bool = False,
        instrument: str | None = None,
    ) -> dict:
        """User-approved cancel; exactly one ID OR explicit all_orders=true (optional filter)."""
        return clean(await service.cancel_order(order_id, all_orders, instrument))

    @app.tool(annotations=write)
    async def modify_position(
        instrument: str,
        stop_loss: Decimal | None = None,
        take_profit: Decimal | None = None,
        side: Literal["long", "short"] | None = None,
    ) -> dict:
        """User-approved protective price updates through trade-level dependent order endpoints."""
        return clean(await service.modify_position(instrument, stop_loss, take_profit, side))

    @app.tool(annotations=write)
    async def close_position(
        instrument: str,
        side: Literal["long", "short", "both"],
        units: str = "ALL",
    ) -> dict:
        """User-approved close: units ALL, explicit positive quantity, or percent e.g. 50%."""
        return clean(await service.close_position(instrument, side, units))

    return app


def main():
    configure_logging()
    create_server().run(transport="stdio")


if __name__ == "__main__":
    main()
