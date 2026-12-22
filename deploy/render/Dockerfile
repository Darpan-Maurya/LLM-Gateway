# Render image for the free-tier public demo.
#
# A free Render web service runs a single container, so the gateway, the mock
# provider, and the metrics shipper — separate services in infra/compose.yaml —
# are colocated here and started by entrypoint.sh. Only the gateway binds a
# public port.
#
# Build context is the repository root; see render.yaml and
# docs/DEPLOY_RENDER.md.

# Take the Alloy binary from the official image rather than downloading a
# release archive, so the version is pinned like every image in
# infra/compose.yaml.
FROM grafana/alloy:v1.18.0 AS alloy

FROM python:3.12-slim AS runtime

# The gateway needs write access to config/teams.yaml because PolicyStore
# persists admin changes by rewriting it.
RUN useradd --create-home --uid 10001 gateway

ENV HOME=/home/gateway \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PORT=10000

# The page on Vercel gives every visitor a private gateway in this container.
# Baked in rather than set in the dashboard, so that a deploy is all it takes.
ENV GATEWAY_SITE_URL=https://llm-gateway-live.vercel.app \
    GATEWAY_SANDBOX_ENABLED=true \
    GATEWAY_CORS_ORIGINS=*

COPY --from=alloy /bin/alloy /usr/local/bin/alloy

WORKDIR /home/gateway

COPY --chown=gateway:gateway pyproject.toml README.md ./
COPY --chown=gateway:gateway app ./app
COPY --chown=gateway:gateway config ./config
COPY --chown=gateway:gateway mock_providers ./mock_providers
COPY --chown=gateway:gateway deploy/render/entrypoint.sh deploy/render/alloy.config.alloy ./

RUN pip install --upgrade pip \
    && pip install . \
    && pip install -r mock_providers/requirements.txt \
    && chmod +x entrypoint.sh

USER gateway

EXPOSE 10000

CMD ["./entrypoint.sh"]
