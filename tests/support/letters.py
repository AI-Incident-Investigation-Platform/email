import json
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from src.core.resend.client import ResendClient
from src.core.resend.quota import ResendQuota
from src.core.resend.service import ResendService
from src.core.users.client import UsersEmailClient


def letter_body(**overrides: object) -> dict[str, Any]:
    body: dict[str, Any] = {
        "message_id": "0196f2c4-6f0e-7a51-9c3e-1d2b3a4c5d6e",
        "template": "auth.login_code",
        "to": "user@example.com",
        "locale": "ru",
        "params": {"code": "004271", "expires_in": 300},
        "expires_at": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
    }
    body.update(overrides)
    return body


def usage_body(daily_used: int = 0, daily_limit: int = 100) -> dict[str, Any]:
    resets_at = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    return {
        "object": "usage",
        "emails": {
            "daily": {"used": daily_used, "limit": daily_limit, "resets_at": resets_at},
            "monthly": {"used": daily_used, "limit": 3000, "resets_at": resets_at},
        },
    }


@dataclass
class FakeResend:
    """Подменяет HTTP-транспорт к Resend: на письма отвечает по очереди заданными статусами.

    Статус 429 приходит с именем ошибки `error_name`, `GET /usage` отвечает `usage`.
    """

    statuses: list[int] = field(default_factory=lambda: [200])
    error_name: str = "test_error"
    usage: dict[str, Any] = field(default_factory=usage_body)
    requests: list[httpx.Request] = field(default_factory=list)
    usage_requests: list[httpx.Request] = field(default_factory=list)

    def handler(self) -> Callable[[httpx.Request], httpx.Response]:
        def respond(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/usage":
                self.usage_requests.append(request)
                return httpx.Response(200, json=self.usage)
            self.requests.append(request)
            status = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
            if status == 200:
                return httpx.Response(200, json={"id": f"re_{len(self.requests)}"})
            return httpx.Response(status, json={"name": self.error_name, "message": "x"})

        return respond

    def payloads(self) -> list[dict[str, Any]]:
        return [json.loads(request.content) for request in self.requests]

    def service(self) -> ResendService:
        http = httpx.AsyncClient(
            base_url="https://api.resend.test", transport=httpx.MockTransport(self.handler())
        )
        return ResendService(ResendClient(http), ResendQuota())


def unused_recipients() -> UsersEmailClient:
    """Клиент адресов, чей вызов роняет тест: срочные письма адрес не запрашивают."""

    class NoTokens:
        async def token(self, audience: str, scopes: Collection[str]) -> str:
            raise AssertionError("адрес получателя не запрашивался")

    def refuse(request: httpx.Request) -> httpx.Response:
        raise AssertionError("адрес получателя не запрашивался")

    http = httpx.AsyncClient(transport=httpx.MockTransport(refuse))
    return UsersEmailClient(http, NoTokens())
