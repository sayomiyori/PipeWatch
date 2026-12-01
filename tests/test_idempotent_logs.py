"""Idempotent log storage: a client log id identifies one stored row."""

import asyncio
import os
import sys
import time
from uuid import uuid4

import httpx
import pytest

THIS_DIR = os.path.dirname(__file__)
REPO_ROOT = os.path.abspath(os.path.join(THIS_DIR, ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)


@pytest.fixture(scope="session")
def clickhouse_service():
    from app.services.clickhouse import ClickHouseService

    try:
        service = ClickHouseService()
        service.ensure_tables()
    except Exception:
        pytest.skip("ClickHouse is not reachable for this test run.")
    return service


async def _wait_for_count(service, name: str, expected: int, timeout: float = 15.0) -> int:
    deadline = time.monotonic() + timeout
    count = service.count_logs(service=name)
    while count < expected and time.monotonic() < deadline:
        await asyncio.sleep(0.2)
        count = service.count_logs(service=name)
    return count


async def _post(client, body: dict) -> httpx.Response:
    return await client.post("/api/v1/logs", json=body)


@pytest.mark.asyncio
async def test_duplicate_log_id_is_stored_once(clickhouse_service, isolated_prefix):
    from app.main import app as fastapi_app

    transport = httpx.ASGITransport(app=fastapi_app)
    async with fastapi_app.router.lifespan_context(fastapi_app), httpx.AsyncClient(
        transport=transport, base_url="http://test"
    ) as client:
        name = f"idem-{uuid4().hex}"
        identifier = str(uuid4())
        body = {"service": name, "level": "info", "message": "same",
                "trace_id": "trace-idem", "metadata": {"k": "v"}, "log_id": identifier}

        first = await _post(client, body)
        second = await _post(client, body)
        assert first.status_code == second.status_code == 200
        assert first.json() == {"status": "accepted", "count": 1}

        assert await _wait_for_count(clickhouse_service, name, 1) == 1
        # Give a second flush the chance to add a duplicate row.
        await asyncio.sleep(1.5)
        assert clickhouse_service.count_logs(service=name) == 1


@pytest.mark.asyncio
async def test_same_log_id_with_different_content_keeps_the_first_row(clickhouse_service, isolated_prefix):
    from app.main import app as fastapi_app

    transport = httpx.ASGITransport(app=fastapi_app)
    async with fastapi_app.router.lifespan_context(fastapi_app), httpx.AsyncClient(
        transport=transport, base_url="http://test"
    ) as client:
        name = f"conflict-{uuid4().hex}"
        identifier = str(uuid4())
        original = {"service": name, "level": "info", "message": "first",
                    "trace_id": "trace-conflict", "metadata": {}, "log_id": identifier}
        changed = dict(original, message="second")

        assert (await _post(client, original)).status_code == 200
        assert await _wait_for_count(clickhouse_service, name, 1) == 1
        assert (await _post(client, changed)).status_code == 200
        await asyncio.sleep(1.5)

        rows = clickhouse_service.query_logs(service=name)
        assert len(rows) == 1
        assert rows[0]["message"] == "first"


@pytest.mark.asyncio
async def test_logs_without_an_id_are_not_deduplicated(clickhouse_service, isolated_prefix):
    from app.main import app as fastapi_app

    transport = httpx.ASGITransport(app=fastapi_app)
    async with fastapi_app.router.lifespan_context(fastapi_app), httpx.AsyncClient(
        transport=transport, base_url="http://test"
    ) as client:
        name = f"plain-{uuid4().hex}"
        body = {"service": name, "level": "info", "message": "repeat", "metadata": {}}
        await _post(client, body)
        await _post(client, body)
        assert await _wait_for_count(clickhouse_service, name, 2) == 2


@pytest.mark.asyncio
async def test_invalid_log_id_is_rejected_before_enqueue(isolated_prefix):
    from app.main import app as fastapi_app

    transport = httpx.ASGITransport(app=fastapi_app)
    async with fastapi_app.router.lifespan_context(fastapi_app), httpx.AsyncClient(
        transport=transport, base_url="http://test"
    ) as client:
        response = await _post(client, {"service": "x", "level": "info", "message": "m",
                                        "log_id": "not-a-uuid"})
        assert response.status_code == 422
