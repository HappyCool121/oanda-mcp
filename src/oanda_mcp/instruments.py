"""Account-specific instrument catalog and exact-or-error aliases."""

import re
import time

from .client import OANDAClient
from .models import InstrumentSpec
from .safety import SafetyError


class Instruments:
    def __init__(self, client: OANDAClient):
        self.client = client
        self._specs: dict[str, InstrumentSpec] = {}
        self._loaded = 0.0

    async def all(self):
        if not self._specs or time.monotonic() - self._loaded > 300:
            raw = await self.client.get("/instruments")
            specs = [InstrumentSpec.from_broker(item) for item in raw["instruments"]]
            self._specs = {spec.name: spec for spec in specs}
            self._loaded = time.monotonic()
        return list(self._specs.values())

    async def resolve(self, requested: str | None):
        await self.all()
        name = requested or self.client.settings.default_instrument
        aliases = self.client.settings.instrument_aliases
        if name in self._specs:
            note = None
            if name in aliases and aliases[name] != name:
                note = f"{name} is a real OANDA instrument; preferred over conflicting alias"
            return self._specs[name], note
        target = aliases.get(name)
        if target in self._specs:
            return self._specs[target], f"Alias {name} resolved exactly to {target}"
        # No slash normalization, prefix search, fuzzy match, or synthetic symbol substitution.
        raise SafetyError(f"Unknown/unavailable instrument or alias: {name}")


def instrument_path(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9]+_[A-Za-z0-9]+", name):
        raise SafetyError("Invalid broker instrument name")
    return f"/v3/instruments/{name}/candles"
