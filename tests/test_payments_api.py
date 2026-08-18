import pytest
from httpx import AsyncClient

from app.config import get_settings

settings = get_settings()

AUTH_HEADERS = {"X-API-Key": settings.api_key}


def payment_payload(webhook_url: str = "https://example.com/webhook") -> dict:
    return {
        "amount": "42.00",
        "currency": "USD",
        "description": "unit test payment",
        "metadata": {"source": "pytest"},
        "webhook_url": webhook_url,
    }


@pytest.mark.asyncio
async def test_create_payment_requires_idempotency_key(client: AsyncClient):
    response = await client.post(
        "/api/v1/payments", json=payment_payload(), headers=AUTH_HEADERS
    )
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_create_payment_requires_api_key(client: AsyncClient):
    response = await client.post(
        "/api/v1/payments",
        json=payment_payload(),
        headers={"Idempotency-Key": "k-no-auth"},
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_create_payment_success(client: AsyncClient):
    headers = {**AUTH_HEADERS, "Idempotency-Key": "k-create-1"}
    response = await client.post("/api/v1/payments", json=payment_payload(), headers=headers)

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "pending"
    assert "payment_id" in body
    assert "created_at" in body


@pytest.mark.asyncio
async def test_create_payment_is_idempotent(client: AsyncClient):
    headers = {**AUTH_HEADERS, "Idempotency-Key": "k-idem-1"}
    payload = payment_payload()

    first = await client.post("/api/v1/payments", json=payload, headers=headers)
    assert first.status_code == 202
    first_id = first.json()["payment_id"]

    second = await client.post("/api/v1/payments", json=payload, headers=headers)
    assert second.status_code == 200
    assert second.json()["payment_id"] == first_id


@pytest.mark.asyncio
async def test_different_idempotency_keys_create_different_payments(client: AsyncClient):
    payload = payment_payload()

    r1 = await client.post(
        "/api/v1/payments",
        json=payload,
        headers={**AUTH_HEADERS, "Idempotency-Key": "k-diff-1"},
    )
    r2 = await client.post(
        "/api/v1/payments",
        json=payload,
        headers={**AUTH_HEADERS, "Idempotency-Key": "k-diff-2"},
    )
    assert r1.json()["payment_id"] != r2.json()["payment_id"]


@pytest.mark.asyncio
async def test_get_payment_returns_created_payment(client: AsyncClient):
    headers = {**AUTH_HEADERS, "Idempotency-Key": "k-get-1"}
    create = await client.post("/api/v1/payments", json=payment_payload(), headers=headers)
    payment_id = create.json()["payment_id"]

    get_resp = await client.get(f"/api/v1/payments/{payment_id}", headers=AUTH_HEADERS)

    assert get_resp.status_code == 200
    body = get_resp.json()
    assert body["payment_id"] == payment_id
    assert body["status"] == "pending"
    assert body["amount"] == "42.00"
    assert body["currency"] == "USD"
    assert body["metadata"] == {"source": "pytest"}


@pytest.mark.asyncio
async def test_get_nonexistent_payment_returns_404(client: AsyncClient):
    response = await client.get(
        "/api/v1/payments/00000000-0000-0000-0000-000000000000", headers=AUTH_HEADERS
    )
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_create_payment_rejects_non_positive_amount(client: AsyncClient):
    payload = payment_payload()
    payload["amount"] = "0"
    response = await client.post(
        "/api/v1/payments",
        json=payload,
        headers={**AUTH_HEADERS, "Idempotency-Key": "k-negative"},
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_create_payment_rejects_invalid_currency(client: AsyncClient):
    payload = payment_payload()
    payload["currency"] = "GBP"
    response = await client.post(
        "/api/v1/payments",
        json=payload,
        headers={**AUTH_HEADERS, "Idempotency-Key": "k-bad-currency"},
    )
    assert response.status_code == 422
