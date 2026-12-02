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
        assert (await service.get_account())["currency"]
        assert (await service.get_instruments())["instruments"]
        assert (await service.get_price())["timestamp"]
    finally:
        await client.close()
