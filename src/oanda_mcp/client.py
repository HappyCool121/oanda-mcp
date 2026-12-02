"""Small asynchronous OANDA client. Only reads retry; writes never retry."""

import asyncio
import logging
import re

import httpx

from .config import Settings
from .safety import SafetyError, mutation_allowed

log = logging.getLogger(__name__)


class BrokerError(RuntimeError):
    def __init__(self, message="", status=None):
        super().__init__(message)
        self.status = status


RECONCILE = (
    "Reconcile broker transaction history, pending orders and open positions before "
    "a new mutation. Use available request and transaction IDs."
)


class UnknownMutation(BrokerError):
    def __init__(self, reason, identifiers=None):
        self.status = "unknown"
        self.identifiers = identifiers or {}
        details = ", ".join(f"{key}={value}" for key, value in self.identifiers.items())
        super().__init__(
            f"{reason}; outcome unknown. {RECONCILE}" + (f" {details}" if details else "")
        )


def transaction_id(value):
    return value if isinstance(value, str) and re.fullmatch(r"[0-9]{1,32}", value) else None


def mutation_ids(raw):
    related = raw.get("relatedTransactionIDs")
    return {
        "request_id": raw.get("_request_id"),
        "last_transaction_id": transaction_id(raw.get("lastTransactionID")),
        "related_transaction_ids": (
            [id_ for value in related if (id_ := transaction_id(value))]
            if isinstance(related, list)
            else []
        ),
    }


def redact(value, token):
    if isinstance(value, str):
        return value.replace(token, "[redacted]")
    if isinstance(value, dict):
        return {redact(key, token): redact(item, token) for key, item in value.items()}
    if isinstance(value, list):
        return [redact(item, token) for item in value]
    return value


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
        token = self.settings.api_token.get_secret_value()
        if not token:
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
                        "Authorization": f"Bearer {token}",
                        "Accept-Datetime-Format": "RFC3339",
                    },
                )
            except httpx.RequestError:
                if attempt + 1 < attempts:
                    await asyncio.sleep(0.1 * (2**attempt))
                    continue
                if method != "GET":
                    raise UnknownMutation("Broker transport failed") from None
                raise BrokerError("Broker transport failed") from None
            if response.status_code in {429, 500, 502, 503, 504} and attempt + 1 < attempts:
                await asyncio.sleep(0.1 * (2**attempt))
                continue
            is_write = method != "GET"
            request_id = response.headers.get("RequestID", "")
            if not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", request_id) or (token in request_id):
                request_id = None
            try:
                result = response.json()
            except ValueError:
                result = None
            if is_write and isinstance(result, dict):
                result = redact(result, token)
                result["_request_id"] = request_id
            ids = mutation_ids(result) if isinstance(result, dict) else {"request_id": request_id}
            ids = {key: value for key, value in ids.items() if value}
            if is_write and (
                response.status_code >= 500 or response.is_redirect or response.status_code == 408
            ):
                raise UnknownMutation(f"OANDA HTTP {response.status_code}", ids)
            if response.is_error:
                # Do not echo untrusted broker text (which may contain secrets/headers).
                log.warning(
                    "broker_request_failed method=%s status=%s", method, response.status_code
                )
                # Documented 4xx responses can include rejection transactions.
                if is_write and response.status_code in {400, 404} and isinstance(result, dict):
                    rejected = any(
                        key.endswith("RejectTransaction")
                        and isinstance(value, dict)
                        and transaction_id(value.get("id"))
                        for key, value in result.items()
                    )
                    if rejected:
                        result.pop("errorMessage", None)
                        return result
                details = (
                    ", ".join(f"{key}={value}" for key, value in ids.items()) if is_write else ""
                )
                raise BrokerError(
                    f"OANDA HTTP {response.status_code}; inspect broker/account status"
                    + (f" ({details})" if details else ""),
                    status=response.status_code,
                )
            if isinstance(result, dict):
                return result
            if is_write:
                raise UnknownMutation("Invalid broker JSON", ids)
            raise BrokerError("Invalid broker JSON")
        raise BrokerError("Broker request failed")

    async def get(self, suffix: str, **params):
        return await self.request("GET", self.account_path + suffix, params=params or None)

    async def mutate(self, method: str, suffix: str, body=None):
        return await self.request(method, self.account_path + suffix, body=body)

    async def close(self):
        await self.http.aclose()
