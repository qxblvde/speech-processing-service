# Speech Processing Service

Go-воркер DictAI превращает аудиозапись в текст с разделением по спикерам. Он получает задачи через NATS JetStream, читает аудио по gRPC и запускает Python-процесс для работы с моделями.

## Запуск

Для обработки нужны PostgreSQL, NATS JetStream, доступ к сервису загрузки по mTLS, пространство для артефактов и локальные файлы моделей.

```sh
docker build -f services/speech-processing-service/Dockerfile -t speech-processing-service .
```

## Сборка и тесты

Для сборки нужен Go 1.25.4 или новее.

```sh
cd services/speech-processing-service
go build ./...
go test ./...
```
