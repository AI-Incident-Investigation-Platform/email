import asyncio
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from src.core.config import cfg
from src.core.resend.client import ResendClient
from src.core.resend.dto import OutgoingEmail
from src.core.resend.enums import EmailPriority
from src.core.resend.exc import (
    ResendExpiredError,
    ResendQuotaExhaustedError,
    ResendRateLimitedError,
    ResendRejectedError,
    ResendTimeoutError,
    ResendUnavailableError,
)
from src.core.resend.quota import ResendQuota
from src.core.resend.service import ResendService
from tests.support.letters import FakeResend, usage_body

EMAIL = OutgoingEmail(
    to="user@example.com", subject="s", text="t", html="<p>h</p>", idempotency_key="msg-1"
)


@pytest.mark.case(id="RESEND-001")
async def test_email_is_sent_with_idempotency_key_and_sender() -> None:
    resend = FakeResend()

    provider_id = await resend.service().send(EMAIL)

    assert provider_id == "re_1"
    request = resend.requests[0]
    assert request.url.path == "/emails"
    assert request.headers["idempotency-key"] == "msg-1"
    assert resend.payloads()[0] == {
        "from": cfg.resend.from_address,
        "to": ["user@example.com"],
        "subject": "s",
        "text": "t",
        "html": "<p>h</p>",
    }


@pytest.mark.case(id="RESEND-002")
@pytest.mark.parametrize(
    ("status", "error"),
    [
        (429, ResendRateLimitedError),
        (500, ResendUnavailableError),
        (503, ResendUnavailableError),
        (403, ResendRejectedError),
        (422, ResendRejectedError),
    ],
)
async def test_provider_statuses_map_to_temporary_and_permanent_errors(
    status: int, error: type[Exception]
) -> None:
    with pytest.raises(error):
        await FakeResend(statuses=[status]).service().send(EMAIL)


@pytest.mark.case(id="RESEND-003")
async def test_provider_timeout_is_timeout_error() -> None:
    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    http = httpx.AsyncClient(base_url="https://x", transport=httpx.MockTransport(timeout))

    with pytest.raises(ResendTimeoutError):
        await ResendService(ResendClient(http), ResendQuota()).send(EMAIL)


@pytest.mark.case(id="RESEND-QUOTA-001")
async def test_daily_quota_from_provider_stops_sending_without_request() -> None:
    resend = FakeResend(usage=usage_body(daily_used=99))
    service = resend.service()

    await service.send(EMAIL)
    with pytest.raises(ResendQuotaExhaustedError):
        await service.send(EMAIL)

    assert len(resend.requests) == 1
    assert len(resend.usage_requests) == 1


@pytest.mark.case(id="RESEND-QUOTA-002")
async def test_configured_quota_below_provider_limit_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cfg.resend, "daily_quota", 2)
    resend = FakeResend()
    service = resend.service()

    await service.send(EMAIL)
    await service.send(EMAIL)
    with pytest.raises(ResendQuotaExhaustedError):
        await service.send(EMAIL)

    assert len(resend.requests) == 2


@pytest.mark.case(id="RESEND-QUOTA-003")
@pytest.mark.parametrize("name", ["daily_quota_exceeded", "monthly_quota_exceeded"])
async def test_provider_quota_refusal_stops_further_requests(name: str) -> None:
    resend = FakeResend(statuses=[429], error_name=name)
    service = resend.service()

    with pytest.raises(ResendQuotaExhaustedError):
        await service.send(EMAIL)
    with pytest.raises(ResendQuotaExhaustedError):
        await service.send(EMAIL)

    assert len(resend.requests) == 1


@pytest.mark.case(id="RESEND-QUOTA-004")
async def test_requests_are_spaced_by_rate_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cfg.resend, "requests_per_second", 20)
    resend = FakeResend()
    service = resend.service()
    started = time.monotonic()

    await asyncio.gather(*(service.send(EMAIL) for _ in range(4)))

    # 4 письма и сверка квот — 5 запросов с интервалом 50 мс
    assert time.monotonic() - started >= 0.2
    assert len(resend.requests) == 4


@pytest.mark.case(id="RESEND-QUOTA-005")
async def test_concurrent_sends_wait_for_usage_and_respect_single_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cfg.resend, "daily_quota", 1)
    usage_started = asyncio.Event()
    release_usage = asyncio.Event()
    requests: list[str] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        if request.url.path == "/usage":
            usage_started.set()
            await release_usage.wait()
            return httpx.Response(200, json=usage_body())
        return httpx.Response(200, json={"id": "sent"})

    async with httpx.AsyncClient(
        base_url="https://resend.test", transport=httpx.MockTransport(respond)
    ) as http:
        service = ResendService(ResendClient(http), ResendQuota())
        first = asyncio.create_task(service.send(EMAIL))
        await asyncio.wait_for(usage_started.wait(), timeout=1)
        second = asyncio.create_task(service.send(EMAIL))
        await asyncio.sleep(0)
        assert requests == ["/usage"]
        release_usage.set()
        results = await asyncio.gather(first, second, return_exceptions=True)

    assert results[0] == "sent"
    assert isinstance(results[1], ResendQuotaExhaustedError)
    assert requests == ["/usage", "/emails"]


@pytest.mark.case(id="RESEND-PRIORITY-001")
async def test_waiting_code_precedes_transactional_and_bulk_mail() -> None:
    sending = asyncio.Event()
    release = asyncio.Event()
    order: list[str] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/usage":
            return httpx.Response(200, json=usage_body())
        key = request.headers["idempotency-key"]
        order.append(key)
        if key == "in-flight":
            sending.set()
            await release.wait()
        return httpx.Response(200, json={"id": key})

    async with httpx.AsyncClient(
        base_url="https://resend.test", transport=httpx.MockTransport(respond)
    ) as http:
        service = ResendService(ResendClient(http), ResendQuota())
        first = asyncio.create_task(service.send(replace(EMAIL, idempotency_key="in-flight")))
        await asyncio.wait_for(sending.wait(), timeout=1)
        pending = [
            asyncio.create_task(
                service.send(replace(EMAIL, idempotency_key=key, priority=priority))
            )
            for key, priority in (
                ("bulk", EmailPriority.BULK),
                ("transactional", EmailPriority.TRANSACTIONAL),
                ("code", EmailPriority.CODE),
            )
        ]
        await asyncio.sleep(0)
        release.set()
        await asyncio.gather(first, *pending)

    assert order == ["in-flight", "code", "transactional", "bulk"]


@pytest.mark.case(id="RESEND-PRIORITY-002")
async def test_cancelled_waiter_does_not_block_delivery() -> None:
    sending = asyncio.Event()
    release = asyncio.Event()
    order: list[str] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/usage":
            return httpx.Response(200, json=usage_body())
        key = request.headers["idempotency-key"]
        order.append(key)
        if key == "first":
            sending.set()
            await release.wait()
        return httpx.Response(200, json={"id": key})

    async with httpx.AsyncClient(
        base_url="https://resend.test", transport=httpx.MockTransport(respond)
    ) as http:
        service = ResendService(ResendClient(http), ResendQuota())
        first = asyncio.create_task(service.send(replace(EMAIL, idempotency_key="first")))
        await asyncio.wait_for(sending.wait(), timeout=1)
        cancelled = asyncio.create_task(service.send(EMAIL))
        following = asyncio.create_task(service.send(replace(EMAIL, idempotency_key="following")))
        await asyncio.sleep(0)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        release.set()
        await asyncio.wait_for(asyncio.gather(first, following), timeout=1)

    assert order == ["first", "following"]


@pytest.mark.case(id="RESEND-EXPIRY-001")
async def test_expired_letter_does_not_consume_quota_or_reach_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cfg.resend, "daily_quota", 1)
    resend = FakeResend()
    service = resend.service()
    with pytest.raises(ResendExpiredError):
        await service.send(replace(EMAIL, expires_at=datetime.now(UTC) - timedelta(seconds=1)))
    assert resend.requests == []
    assert await service.send(EMAIL) == "re_1"
