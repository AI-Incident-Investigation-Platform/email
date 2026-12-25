# email

Воркер писем AIIP. Берёт задачи из RabbitMQ (exchange `email`), собирает
письмо по шаблону и отправляет через [Resend](https://resend.com). Сам письма
не придумывает: что и кому отправить, решает сервис, который поставил
задачу (`auth` и `projects` — срочные письма, `notifications` — уведомления).

Публичного API нет: из HTTP только `/health`, `/ready` и `/metrics`, без
Ingress. Работает в namespace `apps` кластера `aiip` одним подом. Все потоки
делят квоту провайдера и общий планировщик отправки.

## Документация

- [docs/endpoints.md](docs/endpoints.md) — формат задачи на письмо, очереди,
  служебные роуты.
- [docs/design.md](docs/design.md) — потоки, повторы, шаблоны,
  масштабирование, решения.
- [docs/requirements.md](docs/requirements.md) — что требует документация
  продукта и что из этого реализовано.

## Стек

Python 3.14, uv, FastAPI (только служебные роуты), dishka, aio-pika к
RabbitMQ, httpx к Resend, pydantic-settings, OpenTelemetry,
prometheus-client.

## Запуск

Нужны Docker, `k3d`, `kubectl` и поднятая инфра (`make -C ../infra up`).

```bash
make config          # первый раз: config.toml из примера и выдачи инфры
                     # затем впиши resend.api_key и resend.from_address
make up              # образ → кластер, секрет, Recreate с откатом
make ps              # под и его нагрузка
make logs
make down            # убрать Deployment; секрет остаётся
```

На хосте: `make -C ../infra forward` в соседнем терминале, затем
`make run`.

Для очереди уведомлений добавьте секцию `[auth]` (учётные данные `email`,
выданные `make -C ../auth client name=email` после применения реестра
служебных клиентов). `cfg.auth.url` и `cfg.users.url` должны быть доступны
из воркера. На хосте укажите доступные адреса в `auth.url` и `users.url`.
Пока `client_secret` не задан, работают `email.urgent` и
`email.transactional`, но не запускается `email.bulk`.

Без подтверждённого домена Resend отправляет письма только на почту
владельца аккаунта Resend с адреса `onboarding@resend.dev`. Воркер
соблюдает квоты Resend (`resend.requests_per_second`, `daily_quota`,
`monthly_quota`) для всех писем: сверх квоты письмо ждёт в очереди, пока
не истечёт его срок. Подробности — «Квоты провайдера» в
[docs/design.md](docs/design.md).

Ожидающие коды получают слот отправки раньше приглашений и уведомлений.
Текущий запрос к провайдеру не прерывается. Окончательно отклонённые,
битые и просроченные задачи удаляются; отдельного хранилища мёртвых писем нет.

## Проверка

```bash
make check             # ruff format --check + ruff check + mypy
make test              # unit, без Docker
make test-integration  # RabbitMQ в Testcontainers, Resend подменён
make test-all
```

## Конфиг и секреты

`config.toml` (не в git) собирается из `config.toml.example` и блоков
`[rabbitmq]` и `[tracing]`, которые печатает
`make -C ../infra service name=email`. Переменные окружения перекрывают его
(вложенность через `__`). В кластере он лежит в Secret `email` и
монтируется файлом. Ключ Resend — `resend.api_key`, в git не попадает.

## Версия сервиса

Версия сервиса берётся из `[project].version` в `pyproject.toml` при запуске.
Тег релиза — `v` и эта версия.
