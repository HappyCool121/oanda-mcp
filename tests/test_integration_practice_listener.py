"""Opt-in, read-only practice check of the listener's OANDA endpoints.

RUN_PRACTICE_LISTENER_TEST=1 .venv/bin/pytest -q tests/test_integration_practice_listener.py

Credentials come from the environment or ~/.config/oanda-mcp/practice.env (read only).
Reads the real transaction stream for ~30s and makes exactly one sinceid call. It never
sends a write request, never delivers to Orca, and never prints the token.
"""

import os
import time
from pathlib import Path

import httpx
import pytest

from oanda_mcp.config import Settings
from oanda_mcp.realtime.config import PRACTICE_STREAM
from oanda_mcp.realtime.events import classify
from oanda_mcp.realtime.streaming import ReadOnlyClient, StaleStream, stream_messages

CREDENTIALS = Path.home() / ".config" / "oanda-mcp" / "practice.env"
READ_SECONDS = 30


def practice_credentials():
    values = {}
    if CREDENTIALS.is_file():
        for line in CREDENTIALS.read_text().splitlines():
            key, sep, value = line.strip().partition("=")
            if sep and key in {"OANDA_API_TOKEN", "OANDA_ACCOUNT_ID"}:
                values[key] = value.strip().strip("'\"")
    for key in ("OANDA_API_TOKEN", "OANDA_ACCOUNT_ID"):
        values[key] = os.getenv(key) or values.get(key, "")
    return values


@pytest.mark.integration
async def test_practice_transaction_stream_and_sinceid():
    if os.getenv("RUN_PRACTICE_LISTENER_TEST") != "1":
        pytest.skip("Set RUN_PRACTICE_LISTENER_TEST=1 to run the read-only practice check")
    if os.getenv("OANDA_ENV", "practice") != "practice":
        pytest.skip("Practice only")
    creds = practice_credentials()
    if not creds["OANDA_API_TOKEN"] or not creds["OANDA_ACCOUNT_ID"]:
        pytest.skip("Practice credentials not available")
    settings = Settings(
        api_token=creds["OANDA_API_TOKEN"],
        account_id=creds["OANDA_ACCOUNT_ID"],
        environment="practice",
    )
    assert "fxpractice" in settings.base_url
    rest = ReadOnlyClient(settings)
    http = httpx.AsyncClient(
        timeout=httpx.Timeout(10.0, read=None), follow_redirects=False, trust_env=False
    )
    heartbeats, transactions = [], []
    try:
        url = PRACTICE_STREAM + rest.account_path + "/transactions/stream"
        headers = {
            "Authorization": f"Bearer {creds['OANDA_API_TOKEN']}",
            "Accept-Datetime-Format": "RFC3339",
        }
        deadline = time.monotonic() + READ_SECONDS
        async with http.stream("GET", url, headers=headers) as response:
            assert response.status_code == 200, f"stream HTTP {response.status_code}"
            async for message in stream_messages(response.aiter_lines(), 15):
                if message.get("type") == "HEARTBEAT":
                    heartbeats.append(message)
                else:
                    transactions.append(message)
                if time.monotonic() >= deadline:
                    break
        assert len(heartbeats) >= 3, "expected a heartbeat about every 5 seconds"
        last_id = heartbeats[-1]["lastTransactionID"]
        assert last_id.isdigit()
        # Exactly one sinceid call, a few transactions back so it returns real rows.
        page = await rest.get("/transactions/sinceid", id=str(max(1, int(last_id) - 5)))
        assert page["lastTransactionID"].isdigit()
        assert isinstance(page.get("transactions"), list)
        for tx in page["transactions"] + transactions:
            classify(tx)  # must not raise on real transaction shapes
        print(
            f"practice stream ok: {len(heartbeats)} heartbeats, {len(transactions)} live "
            f"transactions, sinceid returned {len(page['transactions'])} rows"
        )
    except StaleStream:
        pytest.fail("no heartbeat for 15s on the practice transaction stream")
    finally:
        await rest.close()
        await http.aclose()
