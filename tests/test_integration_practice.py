"""Opt-in read-only practice smoke check. Never submits/cancels/amends/closes."""

import os

import pytest

from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.service import TradingService


@pytest.mark.integration
async def test_practice_read_only():
    if os.getenv("RUN_PRACTICE_TESTS") != "1":
        pytest.skip("Practice test not requested; no credentialed test was run")
    if not os.getenv("OANDA_API_TOKEN") or not os.getenv("OANDA_ACCOUNT_ID"):
        pytest.skip("Practice credentials not provided")
    if os.getenv("OANDA_ENV", "practice") != "practice":
        pytest.skip("Live account access is prohibited in integration tests")
    client = OANDAClient(Settings.from_env())
    try:
        service = TradingService(client)
        account = await service.get_account()
        assert account["currency"]
        instruments = (await service.get_instruments())["instruments"]
        assert instruments
        # Verify v3 trailing-stop distance metadata from live practice instrument specs.
        assert any(
            item.get("minimum_trailing_stop_distance")
            and item.get("maximum_trailing_stop_distance")
            for item in instruments
        )
        assert (await service.get_price())["timestamp"]
        # Verify v3 read-only risk snapshot and action journal tools.
        snapshot = await service.get_risk_snapshot()
        assert snapshot["currency"] == account["currency"]
        assert "total_open_risk" in snapshot
        assert "unprotected_trades" in snapshot
        journal = await service.get_action_journal(limit=10)
        assert isinstance(journal["entries"], list)
    finally:
        await client.close()
