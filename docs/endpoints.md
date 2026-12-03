# Входы email

Публичного HTTP API нет. Работа приходит задачами из RabbitMQ.

## Задача на письмо

Отправитель публикует в exchange `email` (direct, durable), с `mandatory`
и подтверждением брокера. Routing key для кодов входа, регистрации и
смены почты — `send.urgent`; для остальных транзакционных писем —
`send.transactional`. Тело — JSON задачи ниже.

Задача из outbox другого сервиса приходит конвертом `MessageV1` с командой
`letter.send`; в `data` — та же `LetterTask`. Воркер принимает и голый
`LetterTask`, и конверт.

```json
{
  "message_id": "0196f2c4-6f0e-7a51-9c3e-1d2b3a4c5d6e",
  "template": "auth.login_code",
  "to": "user@example.com",
  "locale": "ru",
  "params": {"code": "004271", "expires_in": 300},
  "created_at": "2026-10-27T12:00:00Z",
  "expires_at": "2026-10-27T12:05:00Z",
  "collapse_key": "auth.login_code:user@example.com"
}
```

| Поле | Что |
|---|---|
| `message_id` | ключ идемпотентности: повтор задачи не даёт второго письма (`Idempotency-Key` у Resend) |
| `template` | имя шаблона, см. таблицу ниже |
| `to` | один адрес |
| `locale` | язык шаблона, двухбуквенный |
| `params` | подстановки шаблона; в логи не пишутся |
| `expires_at` | после этого момента письмо не отправляется |
| `created_at` | когда отправитель поставил задачу; нужен вместе с `collapse_key` |
| `collapse_key` | необязательный ключ вытеснения: из ждущих писем с одним ключом уходит только самое новое по `created_at`. Не логируется |

Свойства AMQP: `message_id`, `content_type: application/json`, persistent,
`expiration` — оставшийся срок, `traceparent` в заголовках. Заголовок
`x-attempt` ставит сам воркер при повторе.

| Шаблон | Кто ставит | `params` |
|---|---|---|
| `auth.login_code` | `auth`, вход | `code` — 6 цифр, `expires_in` — секунды |
| `auth.register_code` | `auth`, регистрация | `code`, `expires_in` |
| `auth.email_change_current_code` | `auth`, смена почты — на текущую почту | `code`, `expires_in`, `new_email` — на какую почту меняют |
| `auth.email_change_new_code` | `auth`, смена почты — на новую почту | `code`, `expires_in` |
| `auth.email_changed` | `auth`, почта сменена — на старую почту | `new_email` |
| `projects.invitation` | `projects`, приглашение в проект | `inviter_name`, `project_name`, `role_name`, `accept_url`, `expires_in_days` |
| `projects.owner_transferred` | `projects`, передача владения проектом — новому владельцу | `previous_owner_name`, `project_name` |

## Уведомления

`notifications` отправляет команду `send.bulk` в exchange `email`. В
`MessageV1.data` передаются `user_id`, `kind`, `title`, `body`, `target`.
Воркер получает адрес отдельным HTTP-запросом к `users` со служебным
scope `users.email.read` и использует шаблон `notifications.project_event`.
Срок доставки ограничен `letters.bulk_expiry_hours` (по умолчанию час)
и `expires_at` конверта, если он задан; `message_id` остаётся ключом
идемпотентности. Временно недоступный адрес повторяется по тем же правилам,
что и временный отказ провайдера.

## Очереди

| Очередь | Что в ней |
|---|---|
| `email.urgent`, `email.urgent.retry` | коды входа, регистрации и смены почты; quorum, prefetch `letters.urgent.prefetch` |
| `email.transactional`, `email.transactional.retry` | остальные срочные письма (приглашения, смена владельца); quorum, prefetch `letters.transactional.prefetch` |
| `email.bulk`, `email.bulk.retry` | уведомления из `notifications`; quorum, prefetch `letters.bulk.prefetch` |

Retry-очередь у каждого потока своя. Dead-letter хранилища нет: `reject`
удаляет письмо, а исход остаётся в логах и метриках
(`letter.dead`, `email_letters_total{outcome="dead"}`).
Каждый поток — свой канал и свой prefetch. Prefetch ограничивает число
взятых в работу сообщений, но не определяет порядок отправки. Общий
планировщик выбирает среди ожидающих: коды → транзакционные письма →
массовые уведомления; внутри одного приоритета — порядок постановки
на отправку. Уже занятый слот не прерывается.

Повтор публикуется с подтверждением брокера до ack исходной задачи.
Если публикация повтора не удалась, воркер после паузы возвращает исходную
задачу в очередь; при потере канала неподтверждённое сообщение возвращает
сам брокер. Повторная доставка безопасна за счёт неизменного ключа
идемпотентности. Некорректный `x-attempt` удаляет задачу без отправки.

Топологию объявляет воркер при старте; отправитель объявляет только
exchange `email`.

## Служебные роуты

| Метод и путь | Кто зовёт | Ответ |
|---|---|---|
| `GET /health` | kubelet: liveness, startup | `200 {status: "ok"}`, зависимостей не проверяет |
| `GET /ready` | kubelet: readiness | `200`, если соединение с RabbitMQ живо; иначе `503` `rabbitmq.unavailable` |
| `GET /metrics` | Alloy | `email_letters_total{template, outcome}`, `email_delivery_duration_seconds`, `email_resend_quota_used{period}` и `email_resend_quota_limit{period}` (`daily`, `monthly`), метрики процесса |
