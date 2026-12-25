import tomllib
from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel, Field
from pydantic_settings import (
    BaseSettings,
    EnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    TomlConfigSettingsSource,
)

BASE_DIR = Path(__file__).parent.parent.parent.parent
TOML_SETTINGS_PATH = BASE_DIR / "config.toml"

PATHS_SOURCES: list[tuple[Path, type[PydanticBaseSettingsSource]]] = [
    (TOML_SETTINGS_PATH, TomlConfigSettingsSource),
]


class Service(BaseModel):
    name: str = "email"
    version: ClassVar[str] = tomllib.loads(
        (BASE_DIR / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]["version"]
    port: int = 8002
    bind_host: str = "127.0.0.1"


class Rabbitmq(BaseModel):
    url: str = ""
    connect_timeout_seconds: float = Field(default=5, gt=0)
    reconnect_delay_seconds: float = Field(default=5, gt=0)


class Stream(BaseModel):
    """Поток писем: очередь, routing key и задачи в работе на под."""

    routing_key: str
    queue: str
    prefetch: int = Field(default=1, ge=1)


class Letters(BaseModel):
    exchange: str = "email"
    retry_exchange: str = "email.retry"
    # поток писем: очередь, routing key и задачи в работе на под.
    # У кодов prefetch больше — брокер всегда готов дать им слот, остальные
    # потоки при этом текут по одному: так коды обгоняют очередь приглашений.
    urgent: Stream = Stream(routing_key="send.urgent", queue="email.urgent", prefetch=8)
    transactional: Stream = Stream(
        routing_key="send.transactional", queue="email.transactional", prefetch=1
    )
    bulk: Stream = Stream(routing_key="send.bulk", queue="email.bulk", prefetch=1)
    max_attempts: int = Field(default=5, ge=1)
    retry_delay_seconds: int = Field(default=10, ge=1)
    # срок жизни массового уведомления: неактуальное письмо не отправляется
    bulk_expiry_hours: int = Field(default=1, ge=1)


class Resend(BaseModel):
    api_key: str = ""
    base_url: str = "https://api.resend.com"
    timeout_seconds: float = Field(default=10, gt=0)
    from_address: str = ""
    # квоты аккаунта Resend; воркер не превышает ни свои, ни лимиты из ответа провайдера
    requests_per_second: float = Field(default=10, gt=0)
    daily_quota: int = Field(default=100, ge=1)
    monthly_quota: int = Field(default=3000, ge=1)
    usage_refresh_seconds: float = Field(default=60, gt=0)


class Auth(BaseModel):
    url: str = "http://auth.apps:8001"
    # client_credentials воркера email, выписанные реестром служебных клиентов auth
    client_id: str = "email"
    client_secret: str = ""


class Users(BaseModel):
    url: str = "http://users.apps:8004"
    email_timeout_seconds: float = Field(default=2, gt=0)
    http_keepalive_seconds: float = Field(default=30, gt=0)


class Tracing(BaseModel):
    enabled: bool = True
    otlp_endpoint: str = ""


class Logging(BaseModel):
    level: str = "INFO"


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore",
        toml_file=TOML_SETTINGS_PATH,
        env_nested_delimiter="__",
    )

    service: Service = Service()
    rabbitmq: Rabbitmq = Rabbitmq()
    letters: Letters = Letters()
    resend: Resend = Resend()
    auth: Auth = Auth()
    users: Users = Users()
    tracing: Tracing = Tracing()
    logging: Logging = Logging()

    def missing_required(self) -> list[str]:
        required = {
            "rabbitmq.url": self.rabbitmq.url,
            "resend.api_key": self.resend.api_key,
            "resend.from_address": self.resend.from_address,
        }
        if self.tracing.enabled:
            required["tracing.otlp_endpoint"] = self.tracing.otlp_endpoint
        return [name for name, value in required.items() if not value]

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        active_sources = [method(settings_cls) for path, method in PATHS_SOURCES if path.exists()]
        return EnvSettingsSource(settings_cls), *active_sources


cfg = Config()
