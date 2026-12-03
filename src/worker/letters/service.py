from datetime import UTC, datetime

from src.core.resend.dto import OutgoingEmail
from src.core.resend.enums import EmailPriority
from src.core.resend.exc import (
    ResendExpiredError,
    ResendQuotaExhaustedError,
    ResendRateLimitedError,
    ResendRejectedError,
)
from src.core.resend.service import ResendService
from src.core.users.client import UsersEmailClient
from src.worker.exc.letters import (
    LetterDeferredError,
    LetterExpiredError,
    LetterRejectedError,
    LetterSupersededError,
)
from src.worker.letters.dto import Letter
from src.worker.letters.enums import LetterTemplate
from src.worker.letters.latest import LatestLetters
from src.worker.letters.renderer import LetterRenderer


class LettersService:
    def __init__(
        self,
        resend: ResendService,
        latest: LatestLetters,
        recipients: UsersEmailClient,
    ) -> None:
        self._resend = resend
        self._latest = latest
        self._recipients = recipients

    async def deliver(self, letter: Letter) -> str:
        """Отправляет письмо через Resend; message_id — ключ идемпотентности у провайдера.

        Returns:
            id письма у провайдера.

        Raises:
            LetterExpiredError: срок письма истёк.
            LetterSupersededError: есть более новое письмо с тем же ключом вытеснения.
            LetterDeferredError: квота или частота провайдера — письмо ждёт.
            LetterRejectedError: провайдер отклонил письмо.
        """
        if letter.expires_at <= datetime.now(UTC):
            raise LetterExpiredError({"message_id": letter.message_id})
        if self._latest.is_superseded(letter):
            raise LetterSupersededError({"message_id": letter.message_id})
        rendered = LetterRenderer.render(letter.template, letter.locale, letter.params)
        address = letter.to
        if not isinstance(address, str):
            address = await self._recipients.get(address)
            if letter.expires_at <= datetime.now(UTC):
                raise LetterExpiredError({"message_id": letter.message_id})
        try:
            priority = self._priority(letter.template)
            async with self._resend.delivery_slot(priority) as send:
                if self._latest.is_superseded(letter):
                    raise LetterSupersededError({"message_id": letter.message_id})
                return await send(
                    OutgoingEmail(
                        to=address,
                        subject=rendered.subject,
                        text=rendered.text,
                        html=rendered.html,
                        idempotency_key=letter.message_id,
                        priority=priority,
                        expires_at=letter.expires_at,
                    )
                )
        except (ResendQuotaExhaustedError, ResendRateLimitedError) as exc:
            raise LetterDeferredError(exc.context) from exc
        except ResendRejectedError as exc:
            raise LetterRejectedError(exc.context) from exc
        except ResendExpiredError as exc:
            raise LetterExpiredError({"message_id": letter.message_id}) from exc

    @staticmethod
    def _priority(template: LetterTemplate) -> EmailPriority:
        match template:
            case (
                LetterTemplate.AUTH_LOGIN_CODE
                | LetterTemplate.AUTH_REGISTER_CODE
                | LetterTemplate.AUTH_EMAIL_CHANGE_CURRENT_CODE
                | LetterTemplate.AUTH_EMAIL_CHANGE_NEW_CODE
            ):
                return EmailPriority.CODE
            case LetterTemplate.PROJECT_NOTIFICATION:
                return EmailPriority.BULK
            case _:
                return EmailPriority.TRANSACTIONAL
