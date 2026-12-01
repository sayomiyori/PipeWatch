"""Poison-batch quarantine: a batch that never flushes must not block the pipeline."""

import asyncio
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from app.config import settings
from app.main import _flush_loop


class FailingClickHouse:
    def __init__(self) -> None:
        self.calls = 0

    def insert_logs(self, rows):
        self.calls += 1
        raise RuntimeError("clickhouse unavailable")


class RecordingPublisher:
    def __init__(self) -> None:
        self.published = []

    async def publish_logs(self, rows):
        self.published.append(len(rows))


def record(tenant: str = "") -> dict:
    return {
        "log_id": str(uuid4()),
        "content_hash": "hash",
        "timestamp": datetime.now(timezone.utc),
        "service": "svc",
        "level": 2,
        "message": "private-message-body",
        "trace_id": "",
        "span_id": "",
        "metadata": "{}",
        "host": "",
        "tenant_id": tenant,
    }


@pytest.mark.asyncio
async def test_quarantine_moves_the_batch_and_frees_processing(redis_state, isolated_prefix):
    await redis_state.enqueue([record("tenant-a"), record("tenant-b")])
    token = uuid4().hex
    await redis_state.redis.set(redis_state.lease, token, px=30000)
    batch = await redis_state.claim(token)
    assert len(batch) == 2

    assert await redis_state.quarantine(token, batch, "clickhouse_insert_failed") is True

    assert await redis_state.redis.llen(redis_state.processing) == 0
    raw = await redis_state.redis.lindex(redis_state.dead_letters, 0)
    entry = json.loads(raw)
    assert entry["code"] == "clickhouse_insert_failed"
    assert entry["count"] == 2
    assert entry["tenants"] == ["tenant-a", "tenant-b"]
    assert "private-message-body" not in raw
    assert await redis_state.redis.ttl(redis_state.dead_letters) > 0


@pytest.mark.asyncio
async def test_quarantine_requires_the_current_lease(redis_state, isolated_prefix):
    await redis_state.enqueue([record()])
    token = uuid4().hex
    await redis_state.redis.set(redis_state.lease, token, px=30000)
    batch = await redis_state.claim(token)

    assert await redis_state.quarantine(uuid4().hex, batch, "clickhouse_insert_failed") is False
    assert await redis_state.redis.llen(redis_state.processing) == 1


@pytest.mark.asyncio
async def test_flush_loop_quarantines_and_keeps_going(redis_state, isolated_prefix, monkeypatch):
    monkeypatch.setattr(settings, "APP_FLUSH_MAX_ATTEMPTS", 2)
    monkeypatch.setattr(settings, "APP_BATCH_FLUSH_INTERVAL_SECONDS", 0.01)
    clickhouse = FailingClickHouse()
    publisher = RecordingPublisher()
    app = SimpleNamespace(state=SimpleNamespace(
        store=redis_state, clickhouse=clickhouse, redis_publisher=publisher,
    ))
    await redis_state.enqueue([record("tenant-a")])

    task = asyncio.create_task(_flush_loop(app))
    try:
        for _ in range(200):
            if await redis_state.redis.llen(redis_state.dead_letters):
                break
            await asyncio.sleep(0.02)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert await redis_state.redis.llen(redis_state.dead_letters) == 1
    assert await redis_state.redis.llen(redis_state.processing) == 0
    assert clickhouse.calls >= 2
    assert publisher.published == []
