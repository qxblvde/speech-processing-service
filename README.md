# Speech Processing Service

Go-воркер DictAI превращает аудиозапись в текст с разделением по спикерам. Он получает задачи через NATS JetStream, читает аудио по gRPC и запускает Python-процесс для работы с моделями.

## Что происходит при сбое

Сервис сохраняет результаты подготовки аудио, распознавания речи и диаризации. Если упал этап разделения по спикерам, при повторе воркер может использовать уже готовую расшифровку. Перед повторным использованием проверяются входные данные и версия обработки.

[Конвейер](services/speech-processing-service/internal/infrastructure/messaging/pipeline.go) · [Восстановление после SIGKILL](services/speech-processing-service/internal/infrastructure/messaging/crash_test.go) · [Python-процесс](services/speech-runtime/README.md)

## Запуск

Для обработки нужны PostgreSQL, NATS JetStream, доступ к сервису загрузки по mTLS, пространство для артефактов и локальные файлы моделей. Переменные окружения перечислены в [точке входа](services/speech-processing-service/cmd/speech/main.go).

```sh
docker build -f services/speech-processing-service/Dockerfile -t speech-processing-service .
```

Код загрузки аудио включён для интеграционных тестов. Образ запускает только воркер обработки речи.

## Сборка и тесты

В репозитории сохранены пути из DictAI, общие контракты и SQL-миграции. Для сборки нужен Go 1.25.4 или новее.

```sh
cd services/speech-processing-service
go build ./...
go test ./...
```

Для тестов с PostgreSQL задайте `DICTAI_TEST_DATABASE_URL` для отдельной тестовой базы. Проверки с внешними зависимостями могут пропускаться без соответствующей настройки.

[Исходный проект DictAI](https://github.com/DictAI/Microservices)
