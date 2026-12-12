from collections.abc import AsyncIterator

import httpx
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from dishka import Provider, Scope, provide

from src.core.config import cfg
from src.core.users.client import UsersEmailClient


class UsersProvider(Provider):
    @provide(scope=Scope.APP)
    async def get_users_email_client(self) -> AsyncIterator[UsersEmailClient]:
        # Свой httpx-клиент с общим жизненным циклом токенов: фабрик типа
        # httpx.AsyncClient в контейнере быть не должно — уже занят ResendProvider.
        async with httpx.AsyncClient(
            base_url=cfg.users.url,
            timeout=cfg.users.email_timeout_seconds,
            limits=httpx.Limits(keepalive_expiry=cfg.users.http_keepalive_seconds),
        ) as http:
            tokens = AuthServiceTokenProvider(
                http, cfg.auth.url, cfg.auth.client_id, cfg.auth.client_secret
            )
            yield UsersEmailClient(http, tokens)
