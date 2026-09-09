# Notification Service

Сервис отправляет email- и push-уведомления:

- синхронно через HTTP API;
- асинхронно, читая сообщения из очереди RabbitMQ.

Email отправляется через SMTP. Push sender пока является mock-реализацией.

## Конфигурация и запуск

Настройки приложения находятся в `configs/config.yaml`. Для отправки email заполните секцию:

```yaml
emailer:
  host: smtp.mail.ru
  port: 587
  username: user@mail.ru
  password: application-password
  from_email: user@mail.ru
  from_name: notification_service
```

Для Mail.ru в `password` нужно передать пароль приложения.

PostgreSQL и inbox настраиваются секциями `database` и `inbox`. Схема создаётся из `migrations/001_create_notification_inbox.sql` при первом запуске PostgreSQL-контейнера.

Запуск notification service, RabbitMQ и тестового producer:

```bash
docker compose up --build
```

После запуска доступны:

- Notification API: `http://localhost:8080`;
- Test producer: `http://localhost:8081`;
- RabbitMQ Management UI: `http://localhost:15672`.

## Синхронная отправка через HTTP

Email:

```bash
curl -i \
  -X POST http://localhost:8080/v1/notifications/email \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 8d66a4dd-e47e-451d-a993-9c53f1df2747' \
  -d '{"to":["recipient@example.com"],"subject":"Test","body":"<h1>Hello</h1><p>Test email</p>"}'
```

Успешный ответ: `204 No Content`.

Push:

```bash
curl -i \
  -X POST http://localhost:8080/v1/notifications/push \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: c2a08373-e707-48e9-b6cb-37b11c6e8d19' \
  -d '{"to":["test-device-token"],"title":"Test","body":"Hello","photo_link":"https://example.com/image.png"}'
```

Push реально не отправляется: ручка проверяет HTTP- и сервисный слои с mock sender.

## Асинхронная отправка через RabbitMQ

Тестовый producer рендерит многострочный HTML-шаблон и публикует email в очередь `notifications`:

```bash
curl --get http://localhost:8081/send-test-email \
  --data-urlencode 'to=recipient@example.com' \
  --data-urlencode 'sender=Тест Тестович' \
  --data-urlencode 'topic=Тестовая тема' \
  --data-urlencode 'description=Тестовое описание'
```

Успешный ответ producer: `202 Accepted`. После публикации notification service читает сообщение из RabbitMQ и отправляет письмо через SMTP.
