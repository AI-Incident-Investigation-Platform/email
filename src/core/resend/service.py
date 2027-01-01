import asyncio
import heapq
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from functools import partial
from http import HTTPStatus
from itertools import count

import httpx
from pydantic import ValidationError

from src.core.config import cfg
from src.core.errors import ErrorReport
from src.core.resend.client import ResendClient
from src.core.resend.dto import OutgoingEmail
from src.core.resend.enums import QuotaPeriod
from src.core.resend.exc import (
    ResendExpiredError,
    ResendQuotaExhaustedError,
    ResendRateLimitedError,
    ResendRejectedError,
    ResendTimeoutError,
    ResendUnavailableError,
)
from src.core.resend.quota import ResendQuota
from src.core.resend.schemas import UsageResponse

log = logging.getLogger(__name__)


class ResendService:
    def __init__(self, client: ResendClient, quota: ResendQuota) -> None:
        self._client = client
        self._quota = quota
        self._condition = asyncio.Condition()
        self._waiting: list[tuple[int, int]] = []
        self._sequence = count()
        self._sending = False

    async def send(self, email: OutgoingEmail) -> str:
        """Отправляет письмо в пределах квот; повтор с тем же idempotency_key Resend не дублирует.

        Returns:
            id письма у провайдера.

        Raises:
            ResendQuotaExhaustedError: суточная или месячная квота исчерпана — ждать сброса.
            ResendRateLimitedError: провайдер ограничил частоту — повторить чуть позже.
            ResendUnavailableError: 5xx или сеть — можно повторить позже.
            ResendTimeoutError: провайдер не ответил; письмо могло уйти.
            ResendRejectedError: 4xx — повтор не поможет.
        """
        async with self.delivery_slot(email.priority) as send:
            return await send(email)

    @asynccontextmanager
    async def delivery_slot(
        self, priority: int, *, before_send: Callable[[], None] | None = None
    ) -> AsyncIterator[Callable[[OutgoingEmail], Awaitable[str]]]:
        """Даёт отправку под блокировкой: вызывающий повторно проверяет актуальность задачи."""
        ticket = (priority, next(self._sequence))
        acquired = False
        async with self._condition:
            heapq.heappush(self._waiting, ticket)
            try:
                await self._condition.wait_for(
                    lambda: not self._sending and self._waiting[0] == ticket
                )
                heapq.heappop(self._waiting)
                self._sending = True
                acquired = True
            finally:
                if not acquired:
                    self._waiting.remove(ticket)
                    heapq.heapify(self._waiting)
                    self._condition.notify_all()
        try:
            yield partial(self._send, before_send=before_send)
        finally:
            async with self._condition:
                self._sending = False
                self._condition.notify_all()

    async def _send(self, email: OutgoingEmail, *, before_send: Callable[[], None] | None) -> str:
        await self._refresh_usage()
        await self._quota.wait_turn()
        if email.expires_at is not None and email.expires_at <= datetime.now(UTC):
            raise ResendExpiredError
        if before_send is not None:
            before_send()
        self._quota.reserve()
        try:
            response = await self._client.post_email(
                {
                    "from": cfg.resend.from_address,
                    "to": [email.to],
                    "subject": email.subject,
                    "text": email.text,
                    "html": email.html,
                },
                email.idempotency_key,
            )
        except ResendUnavailableError:
            self._quota.release()
            raise
        status = response.status_code
        body = self._json(response)
        if status == HTTPStatus.TOO_MANY_REQUESTS:
            raise self._limited(body.get("name"))
        if status >= HTTPStatus.BAD_REQUEST:
            self._quota.release()
            if status >= HTTPStatus.INTERNAL_SERVER_ERROR:
                raise ResendUnavailableError({"status": status})
            raise ResendRejectedError({"status": status, "name": body.get("name")})
        if not response.is_success:
            raise ResendUnavailableError({"status": status})
        self._quota.observe(response.headers)
        provider_id = body.get("id")
        if not isinstance(provider_id, str) or not provider_id.strip():
            raise ResendUnavailableError({"status": status, "reason": "no_id"})
        return provider_id

    def _limited(self, name: object) -> ResendQuotaExhaustedError | ResendRateLimitedError:
        match name:
            case "daily_quota_exceeded":
                period = QuotaPeriod.DAILY
            case "monthly_quota_exceeded":
                period = QuotaPeriod.MONTHLY
            case _:
                self._quota.release()
                return ResendRateLimitedError({"name": name})
        self._quota.exhaust(period)
        return ResendQuotaExhaustedError({"period": period.value})

    async def _refresh_usage(self) -> None:
        """Сверяет расход квот с провайдером; сбой сверки не мешает отправке."""
        if not self._quota.claim_refresh():
            return
        await self._quota.wait_turn()
        try:
            response = await self._client.get_usage()
        except (ResendUnavailableError, ResendTimeoutError) as exc:
            log.warning(
                "Не удалось сверить расход квот с провайдером",
                extra={
                    "event": "resend.usage_request_failed",
                    "error": ErrorReport.from_exception(exc).to_log(),
                },
            )
            return
        if response.status_code != HTTPStatus.OK:
            log.warning(
                "Провайдер не отдал расход квот",
                extra={
                    "event": "resend.usage_rejected",
                    "resend": {"status": response.status_code},
                },
            )
            return
        try:
            usage = UsageResponse.model_validate_json(response.content).emails
        except ValidationError:
            log.warning(
                "Провайдер вернул расход квот в неизвестном формате",
                extra={"event": "resend.usage_malformed"},
            )
            return
        if usage.daily is not None:
            daily = usage.daily
            self._quota.apply_usage(QuotaPeriod.DAILY, daily.used, daily.limit, daily.resets_at)
        monthly = usage.monthly
        self._quota.apply_usage(QuotaPeriod.MONTHLY, monthly.used, monthly.limit, monthly.resets_at)

    @staticmethod
    def _json(response: httpx.Response) -> dict[str, object]:
        try:
            body = response.json()
        except ValueError:
            return {}
        return body if isinstance(body, dict) else {}
