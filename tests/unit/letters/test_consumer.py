import asyncio
import json
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import patch

import pytest
from aiip_kit.messaging.message import MessageV1
from aio_pika.abc import AbstractExchange, AbstractIncomingMessage
from dishka import Provider, Scope, make_async_container, provide

from src.core.config import cfg
from src.core.rabbitmq.connection import RabbitmqConnection
from src.core.resend.enums import EmailPriority
from src.worker.exc.letters import LetterExpiredError, LetterSupersededError
from src.worker.letters.consumer import ATTEMPT_HEADER, LettersConsumer
from src.worker.letters.dto import Letter
from src.worker.letters.enums import LetterQueue, LetterTemplate
from src.worker.letters.latest import LatestLetters
from src.worker.letters.service import LettersService
from tests.support.letters import FakeResend, letter_body, unused_recipients


@dataclass
class StubMessage:
    """Сообщение брокера: тест видит, чем consumer его закрыл."""

    body: bytes
    headers: dict[str, Any] = field(default_factory=dict)
    message_id: str = "msg-1"
    content_type: str = "application/json"
    acked: bool = False
    rejected: bool = False
    requeued: bool = False

    @property
    def processed(self) -> bool:
        return self.acked or self.rejected or self.requeued

    async def ack(self) -> None:
        self.acked = True

    async def reject(self, requeue: bool = False) -> None:
        self.requeued = requeue
        self.rejected = not requeue


@dataclass
class StubExchange:
    published: list[Any] = field(default_factory=list)
    failure: bool = False

    async def publish(
        self, message: Any, routing_key: str, *, timeout: float | None = None
    ) -> None:
        if self.failure:
            raise TimeoutError
        self.published.append((message, routing_key))


@pytest.fixture
async def consumer_for() -> AsyncIterator[Any]:
    containers = []

    def build(
        resend: FakeResend, kind: LetterQueue = LetterQueue.TRANSACTIONAL
    ) -> tuple[LettersConsumer, StubExchange]:
        class TestProvider(Provider):
            latest = provide(LatestLetters, scope=Scope.APP)

            @provide(scope=Scope.REQUEST)
            def get_letters(self, latest: LatestLetters) -> LettersService:
                return LettersService(resend.service(), latest, unused_recipients())

        container = make_async_container(TestProvider())
        containers.append(container)
        consumer = LettersConsumer(container, RabbitmqConnection(), kind)
        retry = StubExchange()
        consumer._retry_exchange = cast(AbstractExchange, retry)
        return consumer, retry

    yield build
    for container in containers:
        await container.close()


async def handle(consumer: LettersConsumer, message: StubMessage) -> None:
    await consumer.handle(cast(AbstractIncomingMessage, message))


@pytest.mark.case(id="LETTERS-001")
async def test_expired_letter_is_not_sent() -> None:
    resend = FakeResend()
    letter = Letter(
        message_id="m",
        template=LetterTemplate.AUTH_LOGIN_CODE,
        to="user@example.com",
        locale="ru",
        params={"code": "004271", "expires_in": 300},
        expires_at=datetime.now(UTC) - timedelta(seconds=1),
    )

    with pytest.raises(LetterExpiredError):
        await LettersService(resend.service(), LatestLetters(), unused_recipients()).deliver(letter)
    assert resend.requests == []


@pytest.mark.case(id="LETTERS-CONSUMER-001")
async def test_outcome_decides_ack_retry_or_dead_letter(consumer_for: Any) -> None:
    sent_consumer, _ = consumer_for(FakeResend(statuses=[200]))
    sent = StubMessage(json.dumps(letter_body()).encode())
    await handle(sent_consumer, sent)

    retry_consumer, retry = consumer_for(FakeResend(statuses=[503]))
    temporary = StubMessage(json.dumps(letter_body()).encode())
    await handle(retry_consumer, temporary)
    exhausted = StubMessage(
        json.dumps(letter_body()).encode(), headers={ATTEMPT_HEADER: cfg.letters.max_attempts}
    )
    await handle(retry_consumer, exhausted)

    rejected_consumer, _ = consumer_for(FakeResend(statuses=[422]))
    rejected = StubMessage(json.dumps(letter_body()).encode())
    await handle(rejected_consumer, rejected)
    malformed = StubMessage(b"{not json")
    await handle(rejected_consumer, malformed)
    expired = StubMessage(
        json.dumps(
            letter_body(expires_at=(datetime.now(UTC) - timedelta(seconds=1)).isoformat())
        ).encode()
    )
    await handle(rejected_consumer, expired)

    assert sent.acked and not sent.rejected
    assert temporary.acked and not temporary.rejected
    assert len(retry.published) == 1
    retried, routing_key = retry.published[0]
    assert routing_key == cfg.letters.transactional.routing_key
    assert retried.headers[ATTEMPT_HEADER] == 2
    assert retried.body == temporary.body
    assert exhausted.rejected and not exhausted.acked
    assert rejected.rejected and malformed.rejected
    assert expired.acked and not expired.rejected


@pytest.mark.case(id="LETTERS-CONSUMER-002")
async def test_code_never_reaches_logs(consumer_for: Any, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    for statuses in ([200], [503], [422]):
        consumer, _ = consumer_for(FakeResend(statuses=statuses))
        await handle(consumer, StubMessage(json.dumps(letter_body()).encode()))

    logged = " ".join(f"{record.getMessage()} {record.__dict__}" for record in caplog.records)
    assert "004271" not in logged
    assert any(record.message == "Письмо отправлено" for record in caplog.records)


@pytest.mark.case(id="LETTERS-CONSUMER-003")
async def test_exhausted_quota_defers_letter_without_spending_attempt(consumer_for: Any) -> None:
    consumer, retry = consumer_for(FakeResend(statuses=[429], error_name="daily_quota_exceeded"))
    first = StubMessage(json.dumps(letter_body()).encode(), headers={ATTEMPT_HEADER: 3})
    await handle(consumer, first)
    second = StubMessage(json.dumps(letter_body()).encode(), headers={ATTEMPT_HEADER: 3})
    await handle(consumer, second)

    assert first.acked and second.acked
    assert not first.rejected and not second.rejected
    assert [message.headers[ATTEMPT_HEADER] for message, _ in retry.published] == [3, 3]


@pytest.mark.case(id="LETTERS-CONSUMER-005")
async def test_urgent_stream_retries_into_its_own_queue(consumer_for: Any) -> None:
    consumer, retry = consumer_for(FakeResend(statuses=[503]), LetterQueue.URGENT)
    urgent = StubMessage(json.dumps(letter_body(template="auth.login_code")).encode())
    await handle(consumer, urgent)

    assert urgent.acked and not urgent.rejected
    assert [routing_key for _, routing_key in retry.published] == [cfg.letters.urgent.routing_key]


@pytest.mark.case(id="LETTERS-002")
async def test_newer_letter_with_same_collapse_key_supersedes_older(consumer_for: Any) -> None:
    resend = FakeResend(statuses=[429, 200], error_name="rate_limit_exceeded")
    consumer, retry = consumer_for(resend)
    now = datetime.now(UTC)

    def task(message_id: str, created_at: datetime) -> StubMessage:
        body = letter_body(
            message_id=message_id,
            collapse_key="auth.login_code:user@example.com",
            created_at=created_at.isoformat(),
        )
        return StubMessage(json.dumps(body).encode(), message_id=message_id)

    old = task("old", now - timedelta(minutes=3))
    await handle(consumer, old)
    new = task("new", now)
    await handle(consumer, new)
    old_again = task("old", now - timedelta(minutes=3))
    await handle(consumer, old_again)

    assert [message.message_id for message, _ in retry.published] == ["old"]
    assert new.acked and old_again.acked
    assert [request.headers["idempotency-key"] for request in resend.requests] == ["old", "new"]


@pytest.mark.case(id="LETTERS-CONSUMER-004")
async def test_letter_from_outbox_envelope_is_sent(consumer_for: Any) -> None:
    resend = FakeResend(statuses=[200])
    consumer, _ = consumer_for(resend)
    task = letter_body(
        template="projects.invitation",
        to="oleg@example.com",
        params={
            "inviter_name": "Юрий",
            "project_name": "Shop",
            "role_name": "Разработчик",
            "accept_url": "http://localhost/invitations",
            "expires_in_days": 7,
        },
    )
    envelope = MessageV1.command("letter.send", "projects", task)
    message = StubMessage(envelope.model_dump_json().encode())

    await handle(consumer, message)

    assert message.acked and not message.rejected
    assert [str(request.url) for request in resend.requests]


@pytest.mark.case(id="LETTERS-CONSUMER-006")
@pytest.mark.parametrize("attempt", ["bad", 0, -1, 999, None])
async def test_invalid_attempt_is_removed_without_delivery(consumer_for: Any, attempt: Any) -> None:
    resend = FakeResend()
    consumer, _ = consumer_for(resend)
    message = StubMessage(json.dumps(letter_body()).encode(), headers={ATTEMPT_HEADER: attempt})
    await handle(consumer, message)
    assert message.rejected and not message.acked
    assert not resend.requests


@pytest.mark.case(id="LETTERS-CONSUMER-007")
async def test_retry_publication_failure_requeues_original_without_ack(
    consumer_for: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cfg.letters, "retry_delay_seconds", 0)
    consumer, retry = consumer_for(FakeResend(statuses=[503]))
    retry.failure = True
    message = StubMessage(json.dumps(letter_body()).encode())
    await handle(consumer, message)
    assert message.requeued and not message.acked and not message.rejected
    assert retry.published == []


@pytest.mark.case(id="LETTERS-003")
async def test_code_superseded_while_waiting_does_not_reach_provider() -> None:
    resend = FakeResend()
    provider = resend.service()
    service = LettersService(provider, LatestLetters(), unused_recipients())
    now = datetime.now(UTC)
    old = Letter(
        message_id="old",
        template=LetterTemplate.AUTH_LOGIN_CODE,
        to="user@example.com",
        locale="ru",
        params={"code": "004271", "expires_in": 300},
        expires_at=now + timedelta(minutes=5),
        created_at=now,
        collapse_key="login:user",
    )
    new = replace(old, message_id="new", created_at=now + timedelta(seconds=1))
    async with provider.delivery_slot(EmailPriority.TRANSACTIONAL):
        old_task = asyncio.create_task(service.deliver(old))
        new_task = asyncio.create_task(service.deliver(new))
        await asyncio.sleep(0)
    results = await asyncio.gather(old_task, new_task, return_exceptions=True)
    assert isinstance(results[0], LetterSupersededError)
    assert results[1] == "re_1"
    assert [request.headers["idempotency-key"] for request in resend.requests] == ["new"]


@pytest.mark.case(id="LETTERS-004")
def test_replaced_deadline_does_not_remove_newer_code() -> None:
    latest = LatestLetters()
    now = datetime.now(UTC)
    old = Letter(
        message_id="old",
        template=LetterTemplate.AUTH_LOGIN_CODE,
        to="user@example.com",
        locale="ru",
        params={},
        expires_at=now + timedelta(minutes=1),
        created_at=now,
        collapse_key="login:user",
    )
    new = replace(
        old,
        message_id="new",
        created_at=now + timedelta(seconds=1),
        expires_at=now + timedelta(minutes=2),
    )
    delayed = replace(old, message_id="delayed", expires_at=now + timedelta(minutes=3))
    with patch("src.worker.letters.latest.datetime") as clock:
        clock.now.return_value = now + timedelta(seconds=2)
        assert not latest.is_superseded(old)
        assert not latest.is_superseded(new)
        clock.now.return_value = old.expires_at
        assert latest.is_superseded(delayed)
        clock.now.return_value = new.expires_at
        assert not latest.is_superseded(delayed)
