#!/usr/bin/env bash
# The three outcomes of an order, end to end: log in, place an order, follow it until the saga
# has finished. Works against the local Compose system and against the public demo:
#
#   deploy/demo/demo.sh                               # local: gateway :8080, Keycloak :8180
#   deploy/demo/demo.sh https://orderflow.example.com # the public demo (Keycloak under /auth)
#   CURL_OPTS=-k deploy/demo/demo.sh https://localhost # the demo setup tested on a laptop
#
# Needs bash and curl, nothing else.
set -euo pipefail

BASE=${1:-http://localhost:8080}
BASE=${BASE%/}
if [[ $BASE == http://localhost:8080 ]]; then
  AUTH=${AUTH:-http://localhost:8180}
else
  AUTH=${AUTH:-$BASE/auth}
fi
read -r -a CURL <<< "curl -sS ${CURL_OPTS:-}"

token() {
  "${CURL[@]}" -f "$AUTH/realms/orderflow/protocol/openid-connect/token" \
    -d grant_type=password -d client_id=orderflow-demo -d username="$1" -d password="$1" \
    | sed -E 's/.*"access_token":"([^"]+)".*/\1/'
}

# Places an order and prints the order's URL from the Location header
place() {
  local token=$1 body=$2
  "${CURL[@]}" -f -o /dev/null -D - -X POST "$BASE/api/orders" \
    -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$body" \
    | tr -d '\r' | sed -n 's/^[Ll]ocation: //p'
}

field() { sed -nE "s/.*\"$1\":(\"([^\"]*)\"|([^,}]*)).*/\2\3/p"; }

# Polls the order until it is CONFIRMED or CANCELLED (at most 30 s), prints the final answer
follow() {
  local token=$1 url=$2 body status
  for _ in $(seq 1 60); do
    body=$("${CURL[@]}" -f "$url" -H "Authorization: Bearer $token")
    status=$(field status <<< "$body")
    if [[ $status == CONFIRMED || $status == CANCELLED ]]; then
      echo "$body"
      return 0
    fi
    sleep 0.5
  done
  echo "still not final after 30 s: $body" >&2
  return 1
}

run() {
  local title=$1 user=$2 body=$3 expect=$4 token url result status total reason
  token=$(token "$user")
  url=$(place "$token" "$body")
  if [[ -z $url ]]; then
    echo "  $title: no Location header, the order was not accepted" >&2
    return 1
  fi
  result=$(follow "$token" "$url")
  status=$(field status <<< "$result")
  total=$(field total <<< "$result")
  reason=$(field failureReason <<< "$result")
  [[ $total == null ]] && total=
  [[ $reason == null ]] && reason=
  printf '  %-32s %-6s %-10s total %-8s %s\n' "$title" "$user" "$status" "${total:-n/a}" \
    "${reason:+($reason)}"
  if [[ $status != "$expect" ]]; then
    echo "    expected $expect" >&2
    return 1
  fi
}

echo "OrderFlow at $BASE"
run "1. confirmed (2 books)" alice '{"lines":[{"sku":"BOOK-JAVA25","quantity":2}]}' CONFIRMED
run "2. out of stock (2 posters)" bob '{"lines":[{"sku":"LIMITED-POSTER","quantity":2}]}' CANCELLED
run "3. payment declined (5 headsets)" carol '{"lines":[{"sku":"HEADSET-PRO","quantity":5}]}' CANCELLED
echo "All three outcomes as expected."
