# The dock's service: the locked packages and this repository's code, run as an ordinary user, its files in /data.
FROM ghcr.io/astral-sh/uv:python3.14-trixie-slim@sha256:e77ac878fd4efce2e1def4c187ce5c96b81ad57ef7a744adb29e668650479e02 AS build
ENV UV_PROJECT_ENVIRONMENT=/app UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --locked --no-dev --no-install-project --no-cache
COPY src ./src
RUN uv sync --locked --no-dev --no-editable --no-cache

FROM python:3.14-slim-trixie@sha256:6d1ef73b35eb9aa9e2e268517bc82e2e8ec7a74dbac397b46c70b020331084d0
LABEL org.opencontainers.image.licenses="AGPL-3.0-or-later"
COPY --from=build /app /app
RUN mkdir /data && chown 1000:1000 /data
ENV PATH=/app/bin:$PATH PYTHONUNBUFFERED=1 DOCK_STORE=file:///data XDG_CACHE_HOME=/data
WORKDIR /data
USER 1000:1000
VOLUME /data
EXPOSE 8001
HEALTHCHECK --interval=30s --timeout=25s --start-period=120s --start-interval=1s --retries=3 \
    CMD ["python", "-c", "from http.client import HTTPConnection as C; c = C('127.0.0.1', 8001, timeout=24); c.request('GET', '/v1/health'); raise SystemExit(c.getresponse().status != 204)"]
ENTRYPOINT ["dock"]
CMD ["serve", "--host", "0.0.0.0"]
