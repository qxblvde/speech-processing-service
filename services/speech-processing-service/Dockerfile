# syntax=docker/dockerfile:1.7
FROM golang:1.25.4-bookworm AS build
WORKDIR /src
COPY contracts/identity contracts/identity
COPY contracts/audio contracts/audio
COPY contracts/speech contracts/speech
COPY services/audio-ingest-service services/audio-ingest-service
COPY services/speech-processing-service services/speech-processing-service
WORKDIR /src/services/speech-processing-service
RUN go mod download && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /speech ./cmd/speech

FROM python:3.12.5-slim-bookworm AS runtime
ARG SPEECH_DEVICE=cpu
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libgomp1 ffmpeg && rm -rf /var/lib/apt/lists/*
COPY evaluation/speech/local_cpu_spike/requirements.lock /runtime/requirements.lock
COPY services/speech-runtime/cuda.constraints.txt /runtime/cuda.constraints.txt
# CPU remains the default. CUDA adds exact constraints to the unchanged .04 lock;
# the build fails on conflicts rather than upgrading the accepted model stack.
RUN case "$SPEECH_DEVICE" in \
      cpu) pip install --no-cache-dir torch==2.11.0 torchaudio==2.11.0 --index-url https://download.pytorch.org/whl/cpu && pip install --no-cache-dir -r /runtime/requirements.lock ;; \
      cuda) pip install --no-cache-dir -c /runtime/cuda.constraints.txt torch==2.11.0+cu128 torchaudio==2.11.0+cu128 --index-url https://download.pytorch.org/whl/cu128 && pip install --no-cache-dir -c /runtime/cuda.constraints.txt -r /runtime/requirements.lock ;; \
      *) exit 1 ;; \
    esac && pip check
COPY services/speech-runtime /runtime
COPY --from=build /speech /usr/local/bin/speech
RUN useradd --uid 10001 --create-home speech && mkdir -p /data/speech /scratch && chown -R speech:speech /data/speech /scratch
USER 10001:10001
ENV SPEECH_PYTHON=/usr/local/bin/python SPEECH_WORKER=/runtime/worker.py HF_HUB_OFFLINE=1 PYTHONDONTWRITEBYTECODE=1 TMPDIR=/scratch OMP_NUM_THREADS=4
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/speech"]
