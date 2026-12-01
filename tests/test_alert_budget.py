"""Per-tenant and global alert budgets, and window-level deduplication."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from app.config import settings
from app.services.state import RedisState

TENANT_A = "11111111-1111-4111-8111-111111111111"
TENANT_B = "22222222-2222-4222-8222-222222222222"
TENANT_C = "33333333-3333-4333-8333-333333333333"


def make_rule(window_minutes: int = 1, cooldown_minutes: int = 5) -> dict:
    return {
        "name": "budget",
        "service_filter": "svc",
        "level_filter": None,
        "condition": "count_gt",
        "threshold": 1,
        "window_minutes": window_minutes,
        "cooldown_minutes": cooldown_minutes,
        "notification_channel": None,
        "notification_target": None,
    }


def make_event(rule_id: str) -> dict:
    return {
        "event_id": str(uuid4()),
        "rule_id": rule_id,
        "rule_name": "budget",
        "ts": datetime.now(timezone.utc).isoformat(),
        "count": 1,
        "threshold": 1,
        "window_seconds": 60,
        "service": "svc",
        "min_level": None,
        "delivery_status": "not_requested",
    }


async def fire(state: RedisState, tenant: str, rule_id: str) -> int:
    rule = make_rule()
    await state.save_rule(tenant, rule_id, rule)
    return await state.begin_event(tenant, rule_id, make_event(rule_id), 300, rule)


@pytest.mark.asyncio
async def test_tenant_budget_stops_at_the_cap(redis_state, isolated_prefix, monkeypatch):
    monkeypatch.setattr(settings, "ALERT_TENANT_BUDGET", 3)
    outcomes = [await fire(redis_state, TENANT_A, str(uuid4())) for _ in range(5)]
    assert outcomes == [1, 1, 1, 2, 2]
    # Suppressed firings never become stored events.
    assert len(await redis_state.events(TENANT_A)) == 3


@pytest.mark.asyncio
async def test_tenant_budgets_are_independent(redis_state, isolated_prefix, monkeypatch):
    monkeypatch.setattr(settings, "ALERT_TENANT_BUDGET", 1)
    assert await fire(redis_state, TENANT_A, str(uuid4())) == 1
    assert await fire(redis_state, TENANT_A, str(uuid4())) == 2
    assert await fire(redis_state, TENANT_B, str(uuid4())) == 1


@pytest.mark.asyncio
async def test_global_budget_blocks_and_refunds_the_tenant_charge(redis_state, isolated_prefix, monkeypatch):
    monkeypatch.setattr(settings, "ALERT_TENANT_BUDGET", 100)
    monkeypatch.setattr(settings, "ALERT_GLOBAL_BUDGET", 2)
    assert await fire(redis_state, TENANT_A, str(uuid4())) == 1
    assert await fire(redis_state, TENANT_B, str(uuid4())) == 1
    assert await fire(redis_state, TENANT_C, str(uuid4())) == 3
    # The blocked firing refunded its tenant charge, so the tenant budget is untouched.
    key = f"{isolated_prefix}:alerts:budget:tenant:{TENANT_C}"
    assert await redis_state.redis.exists(key) == 0


@pytest.mark.asyncio
async def test_window_dedup_blocks_a_second_firing_even_with_a_short_cooldown(redis_state, isolated_prefix):
    rule_id = str(uuid4())
    rule = make_rule(window_minutes=5, cooldown_minutes=1)
    await redis_state.save_rule(TENANT_A, rule_id, rule)
    first = await redis_state.begin_event(TENANT_A, rule_id, make_event(rule_id), 1, rule)
    second = await redis_state.begin_event(TENANT_A, rule_id, make_event(rule_id), 1, rule)
    assert (first, second) == (1, 0)
    assert len(await redis_state.events(TENANT_A)) == 1


@pytest.mark.asyncio
async def test_changed_rule_identity_is_ignored(redis_state, isolated_prefix):
    rule_id = str(uuid4())
    original = make_rule()
    await redis_state.save_rule(TENANT_A, rule_id, original)
    assert await redis_state.begin_event(TENANT_A, rule_id, make_event(rule_id), 1, original) == 1
    changed = dict(make_rule(), threshold=5)
    assert await redis_state.begin_event(TENANT_A, rule_id, make_event(rule_id), 1, changed) == 0
