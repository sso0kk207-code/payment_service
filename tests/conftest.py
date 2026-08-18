import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.database import Base, engine
from app.main import app


@pytest_asyncio.fixture(scope="session", loop_scope="session", autouse=True)
async def _prepare_schema():
    """Tests run against a real Postgres instance (DATABASE_URL in .env)
    since the models use Postgres-only types (UUID, JSONB, native ENUM).
    Schema is recreated fresh for the test session; each test uses a unique
    Idempotency-Key so tests don't need per-test transactional isolation."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)


@pytest_asyncio.fixture(loop_scope="session")
async def client() -> AsyncClient:
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
