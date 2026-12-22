FROM debian:trixie-slim AS runtime-base

ENV PYTHONUNBUFFERED=1
ENV UV_COMPILE_BYTECODE=1
ENV UV_LINK_MODE=copy
ENV UV_NO_DEV=1

COPY --from=ghcr.io/astral-sh/uv:0.11.24 /uv /uvx /bin/

RUN apt update && \
    apt install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app


# IO worker: ES search and indexing only, no torch
FROM runtime-base AS ner-io-worker
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.dist.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync -v --frozen --no-editable --no-install-project

ADD uv.dist.lock ./uv.lock
ADD pyproject.toml README.md ./
ADD ner_worker ./ner_worker/
ADD entrypoints/io_worker.sh ./entrypoints/io_worker.sh

RUN --mount=type=cache,target=/root/.cache/uv uv sync -v --frozen --no-editable

ENTRYPOINT ["entrypoints/io_worker.sh"]


FROM runtime-base AS ner-inference-builder
ARG TORCH_EXTRA=gpu
# stanza tokenizers baked in the image, set inference.downloadStanzaModels=false
ARG STANZA_LANGUAGES="en fr de es it pt nl ru ar zh"
ENV STANZA_RESOURCES_DIR=/app/stanza_resources

RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.dist.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync -v --frozen --no-editable --no-install-project --extra inference --extra ${TORCH_EXTRA}

RUN for lang in ${STANZA_LANGUAGES}; do \
      uv run --no-sync python -c "import stanza; stanza.download('${lang}', processors='tokenize', model_dir='${STANZA_RESOURCES_DIR}')"; \
    done

ADD uv.dist.lock ./uv.lock
ADD pyproject.toml README.md ./
ADD ner_worker ./ner_worker/
ADD entrypoints ./entrypoints/

RUN --mount=type=cache,target=/root/.cache/uv uv sync -v --frozen --no-editable --extra inference --extra ${TORCH_EXTRA}


FROM runtime-base AS ner-gpu-worker
ENV STANZA_RESOURCES_DIR=/app/stanza_resources
COPY --from=ner-inference-builder /app /app
COPY --from=ner-inference-builder /root/.local/share/uv/python /root/.local/share/uv/python
ENTRYPOINT ["entrypoints/gpu_worker.sh"]


# build with --build-arg TORCH_EXTRA=cpu to get the cpu torch wheels
FROM runtime-base AS ner-cpu-worker
ENV STANZA_RESOURCES_DIR=/app/stanza_resources
COPY --from=ner-inference-builder /app /app
COPY --from=ner-inference-builder /root/.local/share/uv/python /root/.local/share/uv/python
ENTRYPOINT ["entrypoints/cpu_worker.sh"]
