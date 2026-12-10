#!/usr/bin/env bash
# Static validation of the deployment configuration (R12; docs/04 DoD "HAProxy config validation"). Needs Docker,
# not a running stack; uses the images pinned in compose.yaml:
#   - `docker compose config` of the default stack and of every scaling overlay;
#   - `haproxy -c` of infra/haproxy/haproxy.cfg and haproxy-single.cfg;
#   - `promtool check config` of infra/prometheus/prometheus.yml.
# (The Grafana dashboard is validated by Grafana's provisioning at start-up; R08 verification.)
#
# Usage (repository root): scripts/check-config.sh      Exit code 0 only if everything is valid.
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite container paths (no-op elsewhere)
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
# Interpolation needs the required variables; real values come from .env, a placeholder is enough to validate.
export POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-config-check}
images=$(docker compose config --images)
HAPROXY_IMAGE=$(grep -m1 '^haproxy:' <<<"$images")
PROMETHEUS_IMAGE=$(grep -m1 '^prom/prometheus:' <<<"$images")
host_path() { if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"; else echo "$1"; fi; }

failed=0
check() {
  local name=$1 out
  shift
  if out=$("$@" 2>&1); then echo "OK    $name"; else echo "FAIL  $name"; sed 's/^/      /' <<<"$out"; failed=1; fi
}

for overlay in "" compose.single.yaml compose.collector-single.yaml compose.processor-single.yaml; do
  files=(-f compose.yaml)
  [[ -z "$overlay" ]] || files+=(-f "$overlay")
  check "docker compose ${files[*]} config" docker compose "${files[@]}" config --quiet
done
for cfg in haproxy.cfg haproxy-single.cfg; do
  check "haproxy -c infra/haproxy/$cfg ($HAPROXY_IMAGE)" docker run --rm \
    -v "$(host_path "$ROOT/infra/haproxy"):/cfg:ro" "$HAPROXY_IMAGE" haproxy -c -f "/cfg/$cfg"
done
check "promtool check config infra/prometheus/prometheus.yml ($PROMETHEUS_IMAGE)" docker run --rm \
  -v "$(host_path "$ROOT/infra/prometheus"):/etc/prometheus:ro" --entrypoint promtool "$PROMETHEUS_IMAGE" \
  check config /etc/prometheus/prometheus.yml
exit $failed
