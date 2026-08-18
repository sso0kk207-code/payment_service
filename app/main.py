import logging

from fastapi import FastAPI

from app.api.v1.payments import router as payments_router

logging.basicConfig(level=logging.INFO)

app = FastAPI(
    title="Async Payment Processing Service",
    description="Микросервис асинхронной обработки платежей",
    version="1.0.0",
)

app.include_router(payments_router)


@app.get("/health", tags=["health"])
async def health() -> dict:
    return {"status": "ok"}
