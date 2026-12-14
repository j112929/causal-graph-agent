"""External adapters must explicitly guarantee provider-side key deduplication.

The provider must atomically associate key, request and result with its effect,
reject reuse with different input, and retain keys throughout the recovery window.
A client-side result cache alone cannot close the crash-after-effect window.
"""
from dataclasses import dataclass
from typing import Awaitable, Callable


@dataclass(frozen=True)
class ExternalAction:
    execute: Callable[[dict, str], Awaitable[dict]]
    contract_version: str
    provider_deduplicates: bool = False

    def __post_init__(self):
        if not self.provider_deduplicates or not self.contract_version:
            raise ValueError('external actions require an explicit provider idempotency contract')

    async def invoke(self, inputs, idempotency_key):
        if not idempotency_key:
            raise ValueError('missing idempotency key')
        return await self.execute(inputs, idempotency_key)
