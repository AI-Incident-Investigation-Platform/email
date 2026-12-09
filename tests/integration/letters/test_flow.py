import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from uuid import uuid4

import aio_pika
import httpx
import pytest
from aiip_kit.messaging.amqp import to_amqp
from aiip_kit.messaging.message import MessageV1
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from aio_pika.abc import AbstractChannel
from dishka import Provider, Scope, make_async_container, provide

from src.core.config import cfg
from src.core.di import RabbitmqProvider
from src.core.rabbitmq.connection import RabbitmqConnection
from src.core.users.client import UsersEmailClient
from src.worker.letters.consumer import LettersConsumer
from src.worker.letters.enums import LetterQueue
from src.worker.letters.latest import LatestLetters
from src.worker.letters.service import LettersService
from tests.support.letters import FakeResend, letter_body, unused_recipients


@pytest.fixture
async def channel() -> AsyncIterator[AbstractChannel]:
    connection = await aio_pika.connect(cfg.rabbitmq.url)
    yield await connection.channel()
    await connection.close()


@pytest.fixture
async def start_worker() -> AsyncIterator[Callable[[FakeResend], Awaitable[None]]]:
    containers = []

    async def start(resend: FakeResend) -> None:
        class TestResendProvider(Provider):
            latest = provide(LatestLetters, scope=Scope.APP)

            @provide(scope=Scope.REQUEST)
            def get_letters(self, latest: LatestLetters) -> LettersService:
                return LettersService(resend.service(), latest, unused_recipients())

        container = make_async_container(RabbitmqProvider(), TestResendProvider())
        containers.append(container)
        await LettersConsumer(
            container, await container.get(RabbitmqConnection), LetterQueue.TRANSACTIONAL
        ).start()

    yield start
    for container in containers:
        await container.close()


async def publish(channel: AbstractChannel, body: dict[str, object]) -> None:
    exchange = await channel.declare_exchange(
        cfg.letters.exchange, aio_pika.ExchangeType.DIRECT, durable=True
    )
    await exchange.publish(
        aio_pika.Message(json.dumps(body).encode(), message_id=str(body["message_id"])),
        routing_key=cfg.letters.transactional.routing_key,
    )


async def wait_for(condition: Callable[[], bool], timeout: float = 10) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        if asyncio.get_running_loop().time() > deadline:
            raise TimeoutError
        await asyncio.sleep(0.05)


@pytest.mark.case(id="LETTERS-FLOW-001")
async def test_letter_reaches_provider_and_is_acknowledged(
    channel: AbstractChannel, start_worker: Callable[[FakeResend], Awaitable[None]]
) -> None:
    resend = FakeResend()
    await start_worker(resend)

    await publish(channel, letter_body(message_id="flow-1"))
    await wait_for(lambda: len(resend.requests) == 1)

    queue = await channel.declare_queue(cfg.letters.transactional.queue, passive=True)
    await asyncio.sleep(0.2)
    assert queue.declaration_result.message_count == 0
    assert resend.requests[0].headers["idempotency-key"] == "flow-1"
    assert resend.payloads()[0]["to"] == ["user@example.com"]


@pytest.mark.case(id="LETTERS-FLOW-002")
async def test_temporary_failures_are_retried_then_dropped(
    channel: AbstractChannel,
    start_worker: Callable[[FakeResend], Awaitable[None]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cfg.letters, "max_attempts", 2)
    resend = FakeResend(statuses=[503])
    await start_worker(resend)

    await publish(channel, letter_body(message_id="flow-2"))
    await wait_for(lambda: len(resend.requests) == 2)

    # исчерпавшая попытки задача удаляется: redelivery не случается
    await asyncio.sleep(0.5)
    queue = await channel.declare_queue(cfg.letters.transactional.queue, passive=True)
    assert queue.declaration_result.message_count == 0
    assert len(resend.requests) == 2


@pytest.mark.case(id="LETTERS-FLOW-004")
async def test_missing_retry_queue_preserves_original_delivery(
    channel: AbstractChannel,
    start_worker: Callable[[FakeResend], Awaitable[None]],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(cfg.letters, "retry_delay_seconds", 1)
    resend = FakeResend(statuses=[503, 200])
    await start_worker(resend)
    retry = await channel.declare_queue(f"{cfg.letters.transactional.queue}.retry", passive=True)
    assert retry.declaration_result.message_count == 0
    await retry.delete(if_unused=False, if_empty=False)

    await publish(channel, letter_body(message_id="unroutable-retry"))
    await wait_for(lambda: len(resend.requests) == 2)
    assert any(getattr(record, "event", None) == "letter.retry_failed" for record in caplog.records)
    assert [request.headers["idempotency-key"] for request in resend.requests] == [
        "unroutable-retry",
        "unroutable-retry",
    ]


@pytest.mark.case(id="LETTERS-FLOW-003")
async def test_bulk_notification_resolves_recipient_and_reaches_provider(
    channel: AbstractChannel,
) -> None:
    user_id = uuid4()
    resend = FakeResend()

    def lookup(request: httpx.Request) -> httpx.Response:
        if request.url.host == "auth.test":
            assert request.url.path == "/internal/v1/oauth/token"
            assert b"scope=users.email.read" in request.content
            return httpx.Response(200, json={"access_token": "email-token", "expires_in": 300})
        assert request.url.path == f"/internal/v1/users/{user_id}/email"
        assert request.headers["Authorization"] == "Bearer email-token"
        return httpx.Response(200, json={"email": "recipient@example.com"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(lookup)) as http:
        tokens = AuthServiceTokenProvider(http, "http://auth.test", "email", "test")
        async with httpx.AsyncClient(
            base_url="http://users.test", transport=httpx.MockTransport(lookup)
        ) as users_http:
            recipients = UsersEmailClient(users_http, tokens)

            class TestLettersProvider(Provider):
                @provide(scope=Scope.REQUEST)
                def get_letters(self) -> LettersService:
                    return LettersService(resend.service(), LatestLetters(), recipients)

            container = make_async_container(RabbitmqProvider(), TestLettersProvider())
            try:
                worker = LettersConsumer(
                    container, await container.get(RabbitmqConnection), LetterQueue.BULK
                )
                await worker.start()
                exchange = await channel.get_exchange(cfg.letters.exchange)
                message = MessageV1.command(
                    "send.bulk",
                    "notifications",
                    {
                        "user_id": str(user_id),
                        "kind": "incident.created",
                        "title": "New incident",
                        "body": "Rate > threshold",
                        "target": {"type": "incident", "id": str(uuid4())},
                    },
                )
                await exchange.publish(
                    to_amqp(message), routing_key=cfg.letters.bulk.routing_key, mandatory=True
                )
                await wait_for(lambda: len(resend.requests) == 1)
                assert resend.requests[0].headers["idempotency-key"] == str(message.message_id)
                assert resend.payloads()[0]["to"] == ["recipient@example.com"]
                assert resend.payloads()[0]["subject"] == "New incident"
            finally:
                await container.close()
