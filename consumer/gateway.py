import asyncio
import random

from app.config import get_settings

settings = get_settings()


class GatewayResult:
    def __init__(self, success: bool, gateway_reference: str | None = None, error: str | None = None):
        self.success = success
        self.gateway_reference = gateway_reference
        self.error = error


async def process_payment_via_gateway(payment_id: str) -> GatewayResult:
    """Emulates calling an external payment gateway: takes 2-5 seconds and
    succeeds ~90% of the time."""
    delay = random.uniform(settings.gateway_min_delay_seconds, settings.gateway_max_delay_seconds)
    await asyncio.sleep(delay)

    if random.random() < settings.gateway_success_rate:
        return GatewayResult(success=True, gateway_reference=f"gw_{payment_id[:8]}")
    return GatewayResult(success=False, error="Gateway declined the payment")
