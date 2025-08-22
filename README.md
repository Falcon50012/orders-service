# orders-service

Микросервис для приема, хранения, кэширования и предоставления информации о заказах с использованием PostgreSQL, Kafka и LRU-кэша.

## Архитектура

- **PostgreSQL** — основное хранилище заказов.
- **Kafka** — очередь сообщений для приема новых заказов.
- **LRU-кэш** — ускоряет доступ к часто запрашиваемым заказам.
- **REST API** — предоставляет HTTP-интерфейс для получения информации о заказах.

## Основные компоненты

- `cmd/main.go` — точка входа, инициализация сервисов, запуск сервера и обработка сигналов завершения.
- `internal/config` — загрузка конфигурации из `.env`.
- `internal/model` — структуры данных для заказов, доставки, оплаты и товаров.
- `internal/repositories/database` — работа с PostgreSQL (чтение/запись заказов).
- `internal/repositories/cache` — LRU-кэш для заказов.
- `internal/services/consumer` — обработка сообщений из Kafka.
- `internal/services/server` — HTTP сервер на базе Gin.
- `producer/producer.go` — генератор тестовых заказов и отправка их в Kafka.

## Быстрый старт

1. Скопируйте `.env-example` в `.env` и при необходимости измените параметры.
2. Запустите инфраструктуру через `docker-compose up`.
3. Соберите и запустите сервис:
   ```
   go build -o orders-service ./cmd
   ./orders-service
   ```
4. Для генерации тестовых заказов запустите `producer/producer.go`.

## REST API

- `GET /get-order?order-uid=<uid>` — получить заказ по UID.

## Переменные окружения

См. файл `.env-example` для всех поддерживаемых переменных.

## Тестирование

Для тестирования кэша:
```
go test ./internal/repositories/cache
```

## Зависимости

- Go 1.20+
- PostgreSQL 15+
- Kafka 4.0+
- [Gin](https://github.com/gin-gonic/gin)
- [golang-lru](https://github.com/hashicorp/golang-lru)
- [segmentio/kafka-go](https://github.com/segmentio/kafka-go)