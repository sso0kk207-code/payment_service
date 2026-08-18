import logging

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from app.config import get_settings

settings = get_settings()
logger = logging.getLogger("consumer.webhook")


class WebhookDeliveryError(Exception):
    pass


@retry(
    reraise=True,
    stop=stop_after_attempt(settings.webhook_max_attempts),
    wait=wait_exponential(multiplier=1, min=1, max=10),
    retry=retry_if_exception_type(WebhookDeliveryError),
)
async def send_webhook(webhook_url: str, payload: dict) -> None:
    """POSTs the payment result to the client's webhook_url.

    Retries up to `webhook_max_attempts` times with exponential backoff
    (1s, 2s, 4s, ...) on network errors or non-2xx responses. After the last
    attempt fails, WebhookDeliveryError propagates to the caller, which lets
    the message-level retry/DLQ mechanism take over.
    """
    try:
        async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as client:
            response = await client.post(webhook_url, json=payload)
        if response.status_code >= 400:
            raise WebhookDeliveryError(
                f"Webhook endpoint returned HTTP {response.status_code}"
            )
        logger.info("Webhook delivered to %s for payment %s", webhook_url, payload.get("payment_id"))
    except httpx.HTTPError as exc:
        raise WebhookDeliveryError(f"HTTP error while calling webhook: {exc}") from exc
