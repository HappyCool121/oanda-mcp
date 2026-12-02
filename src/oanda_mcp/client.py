"""Small asynchronous OANDA client. Only reads retry; writes never retry."""

import asyncio
import logging
import re

import httpx

from .config import Settings
from .safety import SafetyError, mutation_allowed

log = logging.getLogger(__name__)


class BrokerError(RuntimeError):
    pass


class OANDAClient:
    def __init__(self, settings: Settings, http: httpx.AsyncClient | None = None):
        self.settings = settings
        self.http = http or httpx.AsyncClient(timeout=15, follow_redirects=False, trust_env=False)

    @property
    def account_path(self):
        # Account identifiers are environment-only but still validate before URL interpolation.
        if not re.fullmatch(r"[A-Za-z0-9-]+", self.settings.account_id):
            raise SafetyError("Set a valid OANDA_ACCOUNT_ID in the environment")
        return f"/v3/accounts/{self.settings.account_id}"

    async def request(self, method: str, path: str, *, params=None, body=None):
        if not self.settings.api_token.get_secret_value():
            raise SafetyError("Set OANDA_API_TOKEN in the environment")
        if method != "GET":
            mutation_allowed(self.settings)
        attempts = 3 if method == "GET" else 1
        for attempt in range(attempts):
            try:
                response = await self.http.request(
                    method,
                    self.settings.base_url + path,
                    params=params,
                    json=body,
                    headers={
                        "Authorization": f"Bearer {self.settings.api_token.get_secret_value()}",
                        "Accept-Datetime-Format": "RFC3339",
                    },
                )
            except httpx.TransportError:
                if attempt + 1 < attempts:
                    await asyncio.sleep(0.1 * (2**attempt))
                    continue
                message = "Broker transport failed"
                if method != "GET":
                    message += "; outcome unknown: reconcile account before any new action"
                raise BrokerError(message) from None
            if response.status_code in {429, 500, 502, 503, 504} and attempt + 1 < attempts:
                await asyncio.sleep(0.1 * (2**attempt))
                continue
            if response.is_error:
                # Do not echo untrusted broker text (which may contain secrets/headers).
                log.warning(
                    "broker_request_failed method=%s status=%s", method, response.status_code
                )
                raise BrokerError(
                    f"OANDA HTTP {response.status_code}; inspect broker/account status"
                )
            try:
                result = response.json()
                if not isinstance(result, dict):
                    raise ValueError
                return result
            except ValueError:
                raise BrokerError(
                    "Invalid broker JSON; reconcile before repeating mutations"
                ) from None
        raise BrokerError("Broker request failed")

    async def get(self, suffix: str, **params):
        return await self.request("GET", self.account_path + suffix, params=params or None)

    async def mutate(self, method: str, suffix: str, body=None):
        return await self.request(method, self.account_path + suffix, body=body)

    async def close(self):
        await self.http.aclose()
