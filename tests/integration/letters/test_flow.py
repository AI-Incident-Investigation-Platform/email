import asyncio
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import uuid4

import aio_pika
import httpx
import pytest
from aiip_kit.messaging.amqp import to_amqp
from aiip_kit.messaging.message import MessageV1
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage
from dishka import Provider, Scope, make_async_container, provide

from src.core.config import cfg
from src.core.di import RabbitmqProvider
from src.core.rabbitmq.connection import RabbitmqConnection
from src.core.resend.client import ResendClient
from src.core.resend.quota import ResendQuota
from src.core.resend.service import ResendService
from src.core.users.client import UsersEmailClient
from src.main import app
from src.main import container as app_container
from src.worker.letters.consumer import LettersConsumer
from src.worker.letters.enums import LetterQueue
from src.worker.letters.latest import LatestLetters
from src.worker.letters.service import LettersService
from tests.support.letters import FakeResend, letter_body, unused_recipients, usage_body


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
@pytest.mark.parametrize("broken_first", [False, True])
async def test_bulk_notification_resolves_recipient_and_reaches_provider(
    channel: AbstractChannel,
    broken_first: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="src.worker.letters.consumer")
    user_id = uuid4()
    resend = FakeResend()
    lookups = 0

    def lookup(request: httpx.Request) -> httpx.Response:
        nonlocal lookups
        if request.url.host == "auth.test":
            assert request.url.path == "/internal/v1/oauth/token"
            assert b"scope=users.email.read" in request.content
            return httpx.Response(200, json={"access_token": "email-token", "expires_in": 300})
        assert request.url.path == f"/internal/v1/users/{user_id}/email"
        assert request.headers["Authorization"] == "Bearer email-token"
        lookups += 1
        if broken_first and lookups == 1:
            return httpx.Response(200, content=b"{")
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
                await wait_for(
                    lambda: any(getattr(r, "event", None) == "letter.sent" for r in caplog.records)
                )
                outcomes = [
                    vars(r)["letter"]["attempt"]
                    for r in caplog.records
                    if getattr(r, "event", None) in {"letter.retried", "letter.sent"}
                ]
                assert outcomes == ([1, 2] if broken_first else [1])
                assert lookups == len(outcomes) and len(resend.requests) == 1
                assert resend.requests[0].headers["idempotency-key"] == str(message.message_id)
                assert resend.payloads()[0]["to"] == ["recipient@example.com"]
                assert resend.payloads()[0]["subject"] == "New incident"
            finally:
                await container.close()


@pytest.mark.case(id="LETTERS-FLOW-005")
async def test_ready_during_broker_reconnect() -> None:
    broker = await app_container.get(RabbitmqConnection)
    connection = await broker.connect()
    restored = asyncio.Event()
    statuses: list[tuple[int, str]] = []
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://email.test"
    ) as client:

        async def disconnected(*args: object) -> None:
            response = await client.get("/ready")
            statuses.append(
                (response.status_code, response.json().get("error", {}).get("code", ""))
            )

        def reconnected(*args: object) -> None:
            restored.set()

        connection.close_callbacks.add(disconnected)
        connection.reconnect_callbacks.add(reconnected)
        try:
            assert (await client.get("/ready")).status_code == 200
            assert connection.transport is not None
            await connection.transport.connection.close()
            await asyncio.wait_for(restored.wait(), timeout=15)
            assert statuses == [(503, "rabbitmq.unavailable")]
            assert (await client.get("/ready")).status_code == 200
        finally:
            connection.close_callbacks.discard(disconnected)
            connection.reconnect_callbacks.discard(reconnected)
            await app_container.close()


@pytest.mark.case(id="LETTERS-FLOW-006")
async def test_redelivery_after_lost_response(channel: AbstractChannel) -> None:
    accepted = asyncio.Event()
    attempts: list[str] = []
    receipts: dict[str, str] = {}

    async def sent_count() -> float:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://email.test"
        ) as client:
            metrics = await client.get("/metrics")
            return sum(
                float(line.split()[-1])
                for line in metrics.text.splitlines()
                if line.startswith('email_letters_total{outcome="sent",template="auth.login_code"}')
            )

    async def sink(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/usage":
            return httpx.Response(200, json=usage_body())
        key = request.headers["idempotency-key"]
        attempts.append(key)
        receipt = receipts.setdefault(key, "accepted")
        if len(attempts) == 1:
            accepted.set()
            await asyncio.Event().wait()
        return httpx.Response(200, json={"id": receipt})

    async with (
        asyncio.timeout(10),
        httpx.AsyncClient(base_url="http://sink.test", transport=httpx.MockTransport(sink)) as http,
    ):

        class Worker(Provider):
            @provide(scope=Scope.APP)
            def letters(self) -> LettersService:
                provider = ResendService(ResendClient(http), ResendQuota())
                return LettersService(provider, LatestLetters(), unused_recipients())

        before = await sent_count()
        async with make_async_container(Worker()) as first:
            worker = LettersConsumer(first, RabbitmqConnection(), LetterQueue.URGENT)
            queue = await worker._declare_topology(channel)
            exchange = await channel.get_exchange(cfg.letters.exchange)
            await exchange.publish(
                aio_pika.Message(
                    json.dumps(letter_body(message_id="lost")).encode(), message_id="lost"
                ),
                routing_key=cfg.letters.urgent.routing_key,
                mandatory=True,
            )
            async with queue.iterator() as stream:
                original = await anext(stream)
                task = asyncio.create_task(worker.handle(original))
                await accepted.wait()
                await channel.close()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert not original.processed
                assert await sent_count() == before

        async with (
            await aio_pika.connect(cfg.rabbitmq.url) as connection,
            make_async_container(Worker()) as second,
        ):
            worker = LettersConsumer(second, RabbitmqConnection(), LetterQueue.URGENT)
            queue = await worker._declare_topology(await connection.channel())
            async with queue.iterator() as stream:
                duplicate = await anext(stream)
                assert duplicate.redelivered
                await worker.handle(duplicate)
                assert duplicate.processed
        assert attempts == ["lost", "lost"] and len(receipts) == 1
        assert await sent_count() == before + 1


@pytest.mark.case(id="LETTERS-FLOW-007")
@pytest.mark.parametrize("pause", ["provider", "confirm"])
async def test_cancel_releases_prefetch(pause: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cfg.letters.transactional, "queue", f"email.cancel.{pause}")
    monkeypatch.setattr(cfg.letters.transactional, "routing_key", f"cancel.{pause}")
    entered = asyncio.Event()
    attempts: list[str] = []
    receipts: set[str] = set()

    async def sink(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/usage":
            return httpx.Response(200, json=usage_body())
        key = request.headers["idempotency-key"]
        attempts.append(key)
        if len(attempts) == 1 and pause == "confirm":
            return httpx.Response(503)
        receipts.add(key)
        if len(attempts) == 1:
            entered.set()
            await asyncio.Event().wait()
        return httpx.Response(200, json={"id": key})

    async with (
        asyncio.timeout(10),
        httpx.AsyncClient(base_url="http://sink.test", transport=httpx.MockTransport(sink)) as http,
        await aio_pika.connect(cfg.rabbitmq.url) as connection,
    ):

        class Worker(Provider):
            @provide(scope=Scope.APP)
            def letters(self) -> LettersService:
                provider = ResendService(ResendClient(http), ResendQuota())
                return LettersService(provider, LatestLetters(), unused_recipients())

        async with make_async_container(Worker()) as container:
            worker = LettersConsumer(container, RabbitmqConnection(), LetterQueue.TRANSACTIONAL)
            channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
            await channel.set_qos(prefetch_count=1)
            queue = await worker._declare_topology(channel)
            assert worker._retry_exchange is not None
            publish_retry = worker._retry_exchange.publish

            async def delay_confirm(*args: Any, **kwargs: Any) -> None:
                # Брокер получил копию, результат ещё не вернулся обработчику.
                await publish_retry(*args, **kwargs)
                entered.set()
                await asyncio.Event().wait()

            monkeypatch.setattr(worker._retry_exchange, "publish", delay_confirm)
            async with queue.iterator() as stream:
                await publish(channel, letter_body(message_id="original"))
                original = await anext(stream)
                task = asyncio.create_task(worker.handle(original))
                await entered.wait()
                assert not original.processed
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert original.processed and not channel.is_closed
                seen = []
                for _ in range(2 if pause == "confirm" else 1):
                    delivery = await anext(stream)
                    seen.append((delivery.redelivered, delivery.headers.get("x-attempt", 1)))
                    await worker.handle(delivery)
                    assert delivery.processed
                assert (True, 1) in seen
                if pause == "confirm":
                    assert (False, 2) in seen
                await publish(channel, letter_body(message_id="next"))
                await worker.handle(await anext(stream))
                assert not channel.is_closed
                assert attempts == ["original"] * (1 + len(seen)) + ["next"]
                assert receipts == {"original", "next"}


@pytest.mark.case(id="LETTERS-FLOW-008")
@pytest.mark.parametrize("lost", ["connection", "reject"])
async def test_late_reject_preserves_recovered_connection(
    channel: AbstractChannel, monkeypatch: pytest.MonkeyPatch, lost: str
) -> None:
    entered, release, restored = asyncio.Event(), asyncio.Event(), asyncio.Event()
    progress: asyncio.Queue[str | None] = asyncio.Queue()
    resend = FakeResend(statuses=[503, 200])

    class Worker(Provider):
        @provide(scope=Scope.APP)
        def letters(self) -> LettersService:
            return LettersService(resend.service(), LatestLetters(), unused_recipients())

    async def fail_publish(*args: Any, **kwargs: Any) -> None:
        entered.set()
        await release.wait()
        raise TimeoutError

    async def sibling(message: AbstractIncomingMessage) -> None:
        await message.ack()
        progress.put_nowait(message.message_id)

    async with asyncio.timeout(25), make_async_container(RabbitmqProvider(), Worker()) as container:
        broker = await container.get(RabbitmqConnection)
        connection = await broker.connect()
        connection.reconnect_callbacks.add(lambda *_: restored.set())
        worker = LettersConsumer(container, broker, LetterQueue.TRANSACTIONAL)
        primary = await connection.channel(publisher_confirms=True, on_return_raises=True)
        queue = await worker._declare_topology(primary)
        assert worker._retry_exchange is not None
        monkeypatch.setattr(worker._retry_exchange, "publish", fail_publish)
        other = await connection.channel()
        urgent = await LettersConsumer(container, broker, LetterQueue.URGENT)._declare_topology(
            other
        )
        await urgent.consume(sibling)
        await publish(channel, letter_body(message_id="old"))
        original = await queue.get()
        task = asyncio.create_task(worker.handle(original))
        await entered.wait()
        if lost == "connection":
            assert connection.transport is not None
            await connection.transport.connection.close()
            await restored.wait()
        else:
            original_channel = original.channel
            reject = type(original_channel).basic_reject

            async def fail_reject(self: Any, *args: Any, **kwargs: Any) -> None:
                if self is original_channel:
                    raise OSError
                await reject(self, *args, **kwargs)

            monkeypatch.setattr(type(original_channel), "basic_reject", fail_reject)
            primary.reopen_callbacks.add(lambda *_: restored.set())
        recovered = connection.transport
        exchange = await channel.get_exchange(cfg.letters.exchange)
        for key in ("before", "after"):
            await exchange.publish(
                aio_pika.Message(b"probe", message_id=key),
                routing_key=cfg.letters.urgent.routing_key,
                mandatory=True,
            )
            assert await progress.get() == key
            if key == "before":
                if lost == "reject":
                    release.set()
                    await task
                    assert original_channel.is_closed
                    await restored.wait()
                duplicate = await queue.get()
                assert duplicate.redelivered
                await worker.handle(duplicate)
                if lost == "connection":
                    release.set()
                    await task
        assert connection.transport is recovered
        assert [r.headers["idempotency-key"] for r in resend.requests] == ["old", "old"]
