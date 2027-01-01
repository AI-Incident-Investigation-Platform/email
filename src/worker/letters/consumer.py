import asyncio
import logging
import time
from collections.abc import Coroutine
from datetime import UTC, datetime, timedelta
from typing import Any

import aio_pika
from aiip_kit.messaging.message import MessageV1
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractIncomingMessage
from dishka import AsyncContainer
from opentelemetry import context, propagate, trace

from src.core.config import cfg
from src.core.errors import (
    AppError,
    ErrorReport,
    IntegrationTimeoutError,
    IntegrationUnavailableError,
)
from src.core.rabbitmq.connection import RabbitmqConnection
from src.worker.exc.letters import LetterDeferredError, LetterExpiredError, LetterSupersededError
from src.worker.letters.dto import Letter
from src.worker.letters.enums import LetterOutcome, LetterQueue, LetterTemplate
from src.worker.letters.metrics import DELIVERY_DURATION, LETTERS
from src.worker.letters.schemas import LetterTask, NotificationLetterData
from src.worker.letters.service import LettersService

log = logging.getLogger(__name__)

ATTEMPT_HEADER = "x-attempt"


class LettersConsumer:
    """Принимает задачи из одного потока писем и решает их судьбу по исходу доставки.

    Временный отказ провайдера — копия задачи в retry-очередь с задержкой и ack
    оригинала, пока не исчерпан лимит попыток; квота или частота провайдера — та же
    копия без траты попытки; битая задача, отказ провайдера и исчерпанные попытки —
    удаление; устаревшая или вытесненная задача — ack без отправки.
    """

    def __init__(
        self, container: AsyncContainer, connection: RabbitmqConnection, kind: LetterQueue
    ) -> None:
        self._container = container
        self._connection = connection
        self._kind = kind
        match kind:
            case LetterQueue.URGENT:
                stream = cfg.letters.urgent
            case LetterQueue.TRANSACTIONAL:
                stream = cfg.letters.transactional
            case LetterQueue.BULK:
                stream = cfg.letters.bulk
        self._routing_key = stream.routing_key
        self._queue_name = stream.queue
        self._prefetch = stream.prefetch
        self._retry_exchange: AbstractExchange | None = None
        self._tracer = trace.get_tracer(__name__)

    async def start(self) -> None:
        connection = await self._connection.connect()
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await channel.set_qos(prefetch_count=self._prefetch)
        queue = await self._declare_topology(channel)
        await queue.consume(self.handle)
        log.info(
            "Начат приём задач на письма",
            extra={"event": "letter.consuming_started", "queue": self._queue_name},
        )

    async def handle(self, message: AbstractIncomingMessage) -> None:
        try:
            attempt = int(str((message.headers or {}).get(ATTEMPT_HEADER, 1)))
            if not 1 <= attempt <= cfg.letters.max_attempts:
                raise ValueError
        except ValueError:
            await self._settle(message.reject(requeue=False))
            self._record(
                LetterOutcome.DEAD,
                0,
                message.message_id,
                event="letter.malformed",
                message="Задача с некорректным номером попытки удалена",
            )
            return
        parent = propagate.extract({k: str(v) for k, v in (message.headers or {}).items()})
        token = context.attach(parent)
        started = time.perf_counter()
        try:
            with self._tracer.start_as_current_span("letters.deliver"):
                await self._process(message, attempt, started)
        finally:
            context.detach(token)

    async def _process(
        self, message: AbstractIncomingMessage, attempt: int, started: float
    ) -> None:
        try:
            letter = self._parse(message.body)
        except ValueError, OverflowError:
            await self._settle(message.reject(requeue=False))
            self._record(
                LetterOutcome.DEAD,
                attempt,
                message.message_id,
                event="letter.malformed",
                message="Битая задача на письмо удалена",
            )
            return

        try:
            async with self._container() as request:
                service = await request.get(LettersService)
                provider_id = await service.deliver(letter)
        except asyncio.CancelledError:
            await self._requeue(message)
            raise
        except LetterExpiredError as exc:
            await self._settle(message.ack())
            self._record(LetterOutcome.EXPIRED, attempt, letter.message_id, letter, exc)
        except LetterSupersededError as exc:
            await self._settle(message.ack())
            self._record(LetterOutcome.SUPERSEDED, attempt, letter.message_id, letter, exc)
        except LetterDeferredError as exc:
            if await self._retry(message, letter, attempt):
                await self._settle(message.ack())
                self._record(LetterOutcome.DEFERRED, attempt, letter.message_id, letter, exc)
        except (IntegrationUnavailableError, IntegrationTimeoutError) as exc:
            if attempt < cfg.letters.max_attempts:
                if await self._retry(message, letter, attempt + 1):
                    await self._settle(message.ack())
                    self._record(LetterOutcome.RETRIED, attempt, letter.message_id, letter, exc)
            else:
                await self._settle(message.reject(requeue=False))
                self._record(LetterOutcome.DEAD, attempt, letter.message_id, letter, exc)
        except Exception as exc:
            await self._settle(message.reject(requeue=False))
            self._record(LetterOutcome.DEAD, attempt, letter.message_id, letter, exc)
        else:
            await self._settle(message.ack())
            LETTERS.labels(letter.template.value, LetterOutcome.SENT.value).inc()
            log.info(
                "Письмо отправлено",
                extra={
                    "event": "letter.sent",
                    "letter": {
                        "message_id": letter.message_id,
                        "template": letter.template.value,
                        "provider_id": provider_id,
                        "attempt": attempt,
                    },
                },
            )
        finally:
            template = letter.template.value
            DELIVERY_DURATION.labels(template).observe(time.perf_counter() - started)

    def _parse(self, body: bytes) -> Letter:
        if self._kind is LetterQueue.BULK:
            message = MessageV1.model_validate_json(body)
            if (
                message.kind != "command"
                or message.type != "send.bulk"
                or message.producer != "notifications"
            ):
                raise ValueError("Неизвестный тип или отправитель массового письма")
            # Значения по умолчанию в kit при повторном разборе сменят ключ и продлят срок.
            if not {"message_id", "occurred_at"} <= message.model_fields_set:
                raise ValueError("Не задан идентификатор или время массового письма")
            data = NotificationLetterData.model_validate(message.data)
            max_expiry = message.occurred_at + timedelta(hours=cfg.letters.bulk_expiry_hours)
            return Letter(
                message_id=str(message.message_id),
                template=LetterTemplate.PROJECT_NOTIFICATION,
                to=data.user_id,
                locale="ru",
                params={"title": data.title, "body": data.body},
                expires_at=min(message.expires_at or max_expiry, max_expiry),
                created_at=message.occurred_at,
            )

        try:
            task = LetterTask.model_validate_json(body)
        except ValueError:
            task = self._task_from_message(body)
        return Letter(
            message_id=task.message_id,
            template=task.template,
            to=str(task.to),
            locale=task.locale,
            params=task.params,
            expires_at=task.expires_at,
            collapse_key=task.collapse_key,
            created_at=task.created_at,
        )

    @staticmethod
    def _task_from_message(body: bytes) -> LetterTask:
        """Письмо из outbox другого сервиса: конверт MessageV1 с LetterTask в data."""
        message = MessageV1.model_validate_json(body)
        if message.kind != "command" or message.type != "letter.send":
            raise ValueError("Неизвестный тип письма в конверте MessageV1")
        return LetterTask.model_validate(message.data)

    async def _retry(self, message: AbstractIncomingMessage, letter: Letter, attempt: int) -> bool:
        try:
            confirmed = await self._publish_retry(message, letter, attempt)
        except asyncio.CancelledError:
            await self._requeue(message)
            raise
        if not confirmed:
            await self._requeue(message)
        return confirmed

    async def _publish_retry(
        self, message: AbstractIncomingMessage, letter: Letter, attempt: int
    ) -> bool:
        if self._retry_exchange is None:
            raise RuntimeError("consumer is not started")
        remaining = (letter.expires_at - datetime.now(UTC)).total_seconds()
        try:
            await self._retry_exchange.publish(
                aio_pika.Message(
                    message.body,
                    message_id=message.message_id,
                    content_type=message.content_type,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    expiration=max(int(remaining), 1),
                    headers={**(message.headers or {}), ATTEMPT_HEADER: attempt},
                ),
                routing_key=self._routing_key,
                mandatory=True,
                timeout=cfg.rabbitmq.connect_timeout_seconds,
            )
        except (
            aio_pika.exceptions.AMQPError,
            aio_pika.exceptions.ChannelInvalidStateError,
            OSError,
        ) as exc:
            log.warning(
                "Не удалось поставить письмо на повтор, исходная задача возвращается в очередь",
                extra={
                    "event": "letter.retry_failed",
                    "message_id": letter.message_id,
                    "error": ErrorReport.from_exception(exc).to_log(),
                },
            )
            # Пауза до requeue не даёт исправному каналу крутить задачу без задержки.
            await asyncio.sleep(cfg.letters.retry_delay_seconds)
            return False
        return True

    @staticmethod
    async def _settle(action: Coroutine[Any, Any, None]) -> None:
        # aio-pika ставит processed только после drain: кадр уже мог уйти в сокет.
        decision = asyncio.create_task(action)
        try:
            await asyncio.shield(decision)
        except asyncio.CancelledError:
            try:
                await decision
            except (
                aio_pika.exceptions.AMQPError,
                aio_pika.exceptions.ChannelInvalidStateError,
                OSError,
            ):
                log.warning(
                    "Канал потерян при завершении доставки", extra={"event": "letter.settle_failed"}
                )
            raise

    async def _requeue(self, message: AbstractIncomingMessage) -> None:
        if message.processed:
            return
        try:
            await self._settle(message.reject(requeue=True))
        except aio_pika.exceptions.ChannelInvalidStateError:
            # За закрытый канал отвечает брокер. Общая связь уже могла восстановиться.
            return
        except (aio_pika.exceptions.AMQPError, OSError) as exc:
            log.warning(
                "Не удалось вернуть задачу в очередь",
                extra={
                    "event": "letter.requeue_failed",
                    "error": ErrorReport.from_exception(exc).to_log(),
                },
            )
            # У доставки свой физический канал. Закрываем только его, чтобы освободить prefetch.
            try:
                await message.channel.close(exc)
            except aio_pika.exceptions.ChannelInvalidStateError:
                return

    @staticmethod
    def _record(
        outcome: LetterOutcome,
        attempt: int,
        message_id: str | None,
        letter: Letter | None = None,
        exc: Exception | None = None,
        event: str | None = None,
        message: str | None = None,
    ) -> None:
        template = letter.template.value if letter else "unknown"
        LETTERS.labels(template, outcome.value).inc()
        fields: dict[str, object] = {
            "event": event or f"letter.{outcome.value}",
            "letter": {
                "message_id": message_id,
                "template": template,
                "attempt": attempt,
                "outcome": outcome.value,
            },
        }
        if exc is not None:
            fields["error"] = ErrorReport.from_exception(exc).to_log()
        level = logging.ERROR if outcome == LetterOutcome.DEAD else logging.WARNING
        log.log(
            level,
            message or LettersConsumer._describe(outcome),
            exc_info=exc if level >= logging.ERROR and not isinstance(exc, AppError) else None,
            extra=fields,
        )

    @staticmethod
    def _describe(outcome: LetterOutcome) -> str:
        match outcome:
            case LetterOutcome.RETRIED:
                return "Провайдер временно не принял письмо, задача отложена на повтор"
            case LetterOutcome.DEAD:
                return "Письмо не отправлено, задача удалена"
            case LetterOutcome.EXPIRED:
                return "Срок письма истёк, задача отброшена без отправки"
            case LetterOutcome.DEFERRED:
                return (
                    "Квота провайдера не позволяет отправить письмо, задача ждёт без траты попытки"
                )
            case LetterOutcome.SUPERSEDED:
                return "Есть более новое письмо с тем же ключом, задача отброшена без отправки"
            case LetterOutcome.SENT:
                return "Письмо отправлено"

    async def _declare_topology(self, channel: AbstractChannel) -> aio_pika.abc.AbstractQueue:
        letters = cfg.letters
        exchange = await channel.declare_exchange(
            letters.exchange, aio_pika.ExchangeType.DIRECT, durable=True
        )
        self._retry_exchange = await channel.declare_exchange(
            letters.retry_exchange, aio_pika.ExchangeType.DIRECT, durable=True
        )
        retry_queue = await channel.declare_queue(
            f"{self._queue_name}.retry",
            durable=True,
            arguments={
                "x-queue-type": "quorum",
                "x-message-ttl": letters.retry_delay_seconds * 1000,
                "x-dead-letter-exchange": letters.exchange,
                "x-dead-letter-routing-key": self._routing_key,
            },
        )
        await retry_queue.bind(self._retry_exchange, routing_key=self._routing_key)
        # dead-letter хранилища нет: reject удаляет письмо, исход остаётся в логах и метриках
        queue = await channel.declare_queue(
            self._queue_name,
            durable=True,
            arguments={"x-queue-type": "quorum"},
        )
        await queue.bind(exchange, routing_key=self._routing_key)
        return queue
