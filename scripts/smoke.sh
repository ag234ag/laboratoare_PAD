#!/usr/bin/env bash
# Smoke test end-to-end prin gateway: autentificare, rutare, CRUD și sincronizare între house-uri.
# Utilizare: API_KEY=... ./scripts/smoke.sh http://localhost:8080
set -euo pipefail

gateway_url=${1:-http://localhost:8080}
gateway_url=${gateway_url%/}
api_key=${API_KEY:-${LAB_API_KEY:-}}
: "${api_key:?Setează API_KEY sau LAB_API_KEY}"

fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok   $*"; }

# status <metodă> <cale> [argumente curl...] -> afișează codul HTTP
status() {
  local method=$1 path=$2; shift 2
  curl -s -o /dev/null -w '%{http_code}' -m 10 -X "$method" "$gateway_url$path" "$@"
}

expect() {
  local expected=$1 actual=$2 label=$3
  [ "$actual" = "$expected" ] || fail "$label: așteptat $expected, primit $actual"
  pass "$label ($actual)"
}

# wait_for <cod> <house> <cale> -> reîncearcă până la 60 s (sincronizarea e asincronă)
wait_for() {
  local expected=$1 house=$2 path=$3 code=""
  for _ in $(seq 1 30); do
    code=$(status GET "$path" -H "X-API-Key: $api_key" -H "X-Data-House: $house")
    [ "$code" = "$expected" ] && return 0
    sleep 2
  done
  echo "$code"
  return 1
}

auth=(-H "X-API-Key: $api_key")

expect 200 "$(status GET /healthz)" "gateway /healthz"
expect 401 "$(status GET /books -H 'X-Data-House: house-1')" "cerere fără API key"
expect 400 "$(status GET /books "${auth[@]}")" "cerere fără X-Data-House"
expect 200 "$(status GET /books "${auth[@]}" -H 'X-Data-House: house-1')" "GET /books pe house-1"

created=$(curl -s -m 10 -X POST "$gateway_url/books" "${auth[@]}" \
  -H 'X-Data-House: house-1' -H 'Content-Type: application/json' -H 'Accept: application/json' \
  -d "{\"title\":\"Smoke test $(date +%s)\",\"author\":\"CI\"}")
book_id=$(printf '%s' "$created" | sed -n 's/.*"id":"\([0-9a-f]\{24\}\)".*/\1/p')
[ -n "$book_id" ] || fail "POST /books nu a întors un id: $created"
pass "POST /books pe house-1 (id $book_id)"

expect 200 "$(status GET "/books/$book_id" "${auth[@]}" -H 'X-Data-House: house-1')" "GET cartea pe house-1"
wait_for 200 house-2 "/books/$book_id" || fail "cartea nu a ajuns pe house-2 prin sincronizare"
pass "sincronizare house-1 -> house-2"

expect 200 "$(status DELETE "/books/$book_id" "${auth[@]}" -H 'X-Data-House: house-1')" "DELETE cartea pe house-1"
wait_for 404 house-2 "/books/$book_id" || fail "ștergerea nu a ajuns pe house-2"
pass "sincronizarea ștergerii pe house-2"

echo "Smoke test reușit: $gateway_url"
