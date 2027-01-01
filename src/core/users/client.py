from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.service_auth.provider import ServiceTokenProvider
from pydantic import BaseModel, EmailStr, ValidationError

from src.core.users.exc import RecipientUnavailableError


class _Recipient(BaseModel):
    email: EmailStr


class UsersEmailClient:
    """Адрес получателя по его id: служебный эндпоинт `users` со scope `users.email.read`."""

    def __init__(self, http: httpx.AsyncClient, tokens: ServiceTokenProvider) -> None:
        self._http = http
        self._tokens = tokens

    async def get(self, user_id: UUID) -> str:
        try:
            token = await self._tokens.token("users", ["users.email.read"])
            response = await self._http.get(
                f"/internal/v1/users/{user_id}/email",
                headers={"Authorization": f"Bearer {token}"},
            )
            response.raise_for_status()
            return _Recipient.model_validate_json(response.content).email
        except (DependencyUnavailableError, httpx.HTTPError, ValidationError) as exc:
            # Профиль может ещё ждать событие регистрации; 404 тоже повторяется с лимитом.
            raise RecipientUnavailableError from exc
