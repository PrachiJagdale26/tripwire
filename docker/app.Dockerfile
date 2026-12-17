# One image for every Tripwire Python service; compose picks the command.
FROM python:3.11-slim-bookworm

# Optional: behind a TLS-intercepting proxy, put its CA at docker/certs/extra-ca.crt
# (make up EXTRA_CA_CERT=/path/to/ca.crt does this). Without it, nothing changes.
COPY docker/certs/ /tmp/certs/
RUN if [ -f /tmp/certs/extra-ca.crt ]; then \
      cp /tmp/certs/extra-ca.crt /usr/local/share/ca-certificates/extra-ca.crt \
      && update-ca-certificates; \
    fi && rm -rf /tmp/certs
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    PIP_CERT=/etc/ssl/certs/ca-certificates.crt \
    UV_SYSTEM_CERTS=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir uv==0.11.32

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev
COPY config.yaml ./
COPY sql ./sql

ENV PATH=/app/.venv/bin:$PATH
