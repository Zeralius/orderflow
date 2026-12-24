#!/usr/bin/env bash
# Starts or updates the public OrderFlow demo on this server, then prepares it:
#   1. pulls the images (or builds them here with --build)
#   2. starts everything and waits until it is healthy
#   3. Keycloak: gives the demo user "admin" its own password, and lets the Swagger UI log in
#      from the public address
#   4. runs the three demo orders as a smoke test
#
# Run from anywhere: deploy/demo/setup.sh [--build]
# It is safe to run again, e.g. after `git pull` to update.
set -euo pipefail
cd "$(dirname "$0")/../.."

ENV_FILE=deploy/demo/.env
if [[ ! -f $ENV_FILE ]]; then
  echo "First copy deploy/demo/.env.example to $ENV_FILE and fill it in." >&2
  exit 1
fi
set -a
# shellcheck source=/dev/null
source "$ENV_FILE"
set +a
for name in DEMO_HOST POSTGRES_PASSWORD KEYCLOAK_ADMIN_PASSWORD DEMO_ADMIN_PASSWORD GRAFANA_ADMIN_PASSWORD; do
  if [[ -z ${!name:-} || ${!name} == change-me ]]; then
    echo "Set $name in $ENV_FILE." >&2
    exit 1
  fi
done

compose() {
  docker compose -f compose.yaml -f deploy/demo/compose.demo.yaml \
    ${DEMO_COMPOSE_EXTRA:+-f "$DEMO_COMPOSE_EXTRA"} --env-file "$ENV_FILE" --profile apps "$@"
}

echo "== 1. Images"
if [[ ${1:-} == --build ]]; then
  # No JDK needed on the server: Maven runs in a container
  docker run --rm -v "$PWD":/src -w /src eclipse-temurin:25-jdk \
    sh -c 'chmod +x mvnw && ./mvnw -q -B package -DskipTests'
  compose build
  compose pull --ignore-buildable
else
  compose pull
fi

echo "== 2. Start (first start takes a few minutes)"
compose up -d --wait --wait-timeout 600

echo "== 3. Keycloak"
kcadm() {
  compose exec -T keycloak /opt/keycloak/bin/kcadm.sh "$@" --config /tmp/kcadm.config
}
# Keycloak reports ready while it still creates its realms, and answers 503 until that is done
for attempt in {1..60}; do
  if kcadm config credentials --server http://localhost:8080/auth --realm master \
    --user admin --password "$KEYCLOAK_ADMIN_PASSWORD" 2>/tmp/kcadm.err; then
    break
  fi
  if ((attempt == 60)); then
    cat /tmp/kcadm.err >&2
    exit 1
  fi
  sleep 5
done
kcadm set-password -r orderflow --username admin --new-password "$DEMO_ADMIN_PASSWORD"
client=$(kcadm get clients -r orderflow -q clientId=orderflow-demo --fields id --format csv --noquotes)
kcadm update "clients/$client" -r orderflow \
  -s "redirectUris=[\"https://$DEMO_HOST/*\",\"http://localhost:*\"]" \
  -s 'webOrigins=["+"]'
echo "demo user admin has its new password; Swagger UI may log in from https://$DEMO_HOST"

echo "== 4. Smoke test"
if [[ $DEMO_HOST == localhost ]]; then
  CURL_OPTS=-k deploy/demo/demo.sh "https://$DEMO_HOST"
else
  deploy/demo/demo.sh "https://$DEMO_HOST"
fi

cat <<EOF

The demo is up:
  https://$DEMO_HOST/swagger-ui.html   API documentation; Authorize as alice/alice
  https://$DEMO_HOST/grafana/          dashboard
  https://$DEMO_HOST/mail/             the emails the orders sent
Private, through an SSH tunnel (ssh -L 16686:localhost:16686 ...):
  Jaeger :16686, Prometheus :9090, Kafka UI :8090, Keycloak admin console :8180/auth/admin
EOF
