#!/bin/sh
# Start the colocated demo processes for the free Render web service.
#
# Only the gateway listens on a public port. The mock provider — whose
# /__control API can inject faults — and Alloy's UI stay bound to loopback, so
# they are unreachable from the internet.
#
# Render injects PORT and expects the service to bind it.
set -eu

MOCK_PORT=9001
GATEWAY_PORT="${PORT:-10000}"

# Each process resolves its own `app` package from its working directory, which
# python -m places first on sys.path. The gateway and the mock provider share
# the module path app.main:app, so this separation is what keeps them distinct.
echo "==> mock provider on 127.0.0.1:${MOCK_PORT}"
cd "${HOME}/mock_providers"
python -m uvicorn app.main:app --host 127.0.0.1 --port "${MOCK_PORT}" --log-level warning &

cd "${HOME}"

echo "==> waiting for the mock provider"
attempt=0
while [ "${attempt}" -lt 30 ]; do
  if python -c "
from urllib.request import urlopen
urlopen('http://127.0.0.1:${MOCK_PORT}/health', timeout=1)
" 2>/dev/null; then
    echo "    mock provider ready"
    break
  fi
  attempt=$((attempt + 1))
  sleep 1
done

# Metrics shipping is optional: without Grafana Cloud credentials the service
# still serves traffic and exposes /metrics locally. On the 512 MB free
# instance, leaving it off also keeps roughly 150 MB free.
if [ -n "${GRAFANA_CLOUD_PROM_URL:-}" ]; then
  echo "==> alloy shipping metrics to Grafana Cloud"
  alloy run \
    --storage.path="${HOME}/.alloy" \
    --server.http.listen-addr=127.0.0.1:12345 \
    "${HOME}/alloy.config.alloy" &
else
  echo "==> GRAFANA_CLOUD_PROM_URL unset; metrics stay local on /metrics"
fi

# exec so the gateway becomes PID 1 and receives the platform's stop signals
# directly. The background processes exit with the container.
echo "==> gateway on 0.0.0.0:${GATEWAY_PORT}"
exec python -m uvicorn app.main:app \
  --host 0.0.0.0 \
  --port "${GATEWAY_PORT}" \
  --proxy-headers
