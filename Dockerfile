FROM public.ecr.aws/docker/library/python:3.12-alpine AS builder

COPY --from=ghcr.io/astral-sh/uv:0.13.15 /uv /usr/local/bin/uv

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never

COPY pyproject.toml uv.lock README.md LICENSE NOTICE ./
RUN uv sync --frozen --no-dev --no-install-project

COPY mwaa_mcp_server ./mwaa_mcp_server
RUN uv sync --frozen --no-dev --no-editable

FROM public.ecr.aws/docker/library/python:3.12-alpine

LABEL io.modelcontextprotocol.server.name="io.github.paschmaria/mwaa-mcp-server" \
      org.opencontainers.image.source="https://github.com/paschmaria/mwaa-mcp-server" \
      org.opencontainers.image.licenses="Apache-2.0"

RUN apk add --no-cache ca-certificates && \
    addgroup -S app && \
    adduser -S app -G app -h /home/app

COPY --from=builder --chown=app:app /app/.venv /app/.venv
COPY --chmod=755 docker-healthcheck.sh /usr/local/bin/docker-healthcheck.sh

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

USER app
WORKDIR /home/app

HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/docker-healthcheck.sh"]

ENTRYPOINT ["mwaa-mcp-server"]
