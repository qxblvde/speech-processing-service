FROM golang:1.25-alpine AS builder

RUN apk add --no-cache git ca-certificates

WORKDIR /app

COPY go.mod go.sum ./
COPY --from=identity_contracts / /contracts/identity
COPY --from=audio_contracts / /contracts/audio
COPY --from=speech_contracts / /contracts/speech
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /audio-ingest-service ./cmd

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata

COPY --from=builder /audio-ingest-service /audio-ingest-service

EXPOSE 8080

ENTRYPOINT ["/audio-ingest-service"]
