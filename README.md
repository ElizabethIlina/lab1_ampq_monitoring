# AMQP ML Quality Monitoring (финальный проект)

Упрощённая система мониторинга качества модели ML в режиме «почти реального времени» на микросервисах, которые общаются через AMQP (RabbitMQ).

## Архитектура

features ──▶ очередь X ──▶ model ──▶ очередь y_pred ──┐
features ──▶ очередь y_true ──────────────────────────┤
                                                       ▼
                                                   metric
                                                       │
                                                       ▼
                                                logs/metric_log.csv
                                                       │
                                                       ▼
                                                     plot
                                                       │
                                                       ▼
                                         logs/error_distribution.png

## Сервисы

- **features**: бесконечно генерирует поток данных: случайная строка из датасета → `X` и `y_true`.
- **model**: читает `X` → делает предсказание → пишет в `y_pred`.
- **metric**: читает `y_true` и `y_pred`, сопоставляет по `id`, считает `absolute_error`, пишет в `logs/metric_log.csv`.
- **plot**: периодически читает `logs/metric_log.csv` и обновляет `logs/error_distribution.png`.

## Формат сообщений

Все сообщения — JSON-словарь вида:

- для признаков: `{"id": <timestamp>, "body": [x1, x2, ...]}`
- для истинного ответа: `{"id": <timestamp>, "body": <y_true>}`
- для предсказания: `{"id": <timestamp>, "body": <y_pred>}`

`id` одинаковый для признаков / y_true / y_pred одного наблюдения.

## Запуск

Требования: установлен Docker + Docker Compose.

```bash
# из корня проекта
mkdir -p logs
docker compose up --build
```

### Что должно происходить

- `features` бесконечно отправляет сообщения, с задержкой **10 секунд** (можно менять переменной `SLEEP_SECONDS`).
- В `logs/metric_log.csv` строки добавляются в реальном времени.
- В `logs/error_distribution.png` гистограмма регулярно обновляется (по умолчанию раз в 15 секунд).

### RabbitMQ UI (опционально)

Открыть `http://localhost:15672`  
Логин/пароль: `user` / `password`

## Настройка частоты

- Задержка в генерации: `features: SLEEP_SECONDS`
- Частота обновления гистограммы: `plot: PLOT_INTERVAL_SECONDS`
