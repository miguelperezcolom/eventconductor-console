#!/bin/bash
# With the demo up: Ana sees and operates bookings, and only bookings.
A=http://127.0.0.1:8101; O=http://127.0.0.1:8102
fail() { echo "FAIL $1"; exit 1; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
id() { curl -s "$1/api/processes?text=ORDER-1234&installation=$2" | grep -oE '"processId":"[^"]+"' | cut -d'"' -f4; }
[ -z "$(id $A billing)" ] || fail "Ana sees billing"
mine=$(id $A bookings); other=$(id $O billing); [ -n "$mine" ] && [ -n "$other" ] || fail "ORDER-1234 is not in both"
P=api/installations/bookings/processes/$mine; X=api/installations/billing/processes/$other
[ "$(code $A/$X)" = 404 ] && [ "$(code -X POST $A/$X/cancel)" = 404 ] || fail "Ana reaches billing"
[ "$(code $A/$P/steps)" = 200 ] || fail "no steps from the shard"
[ "$(code -X POST $A/$P/restart)" = 403 ] || fail "Ana restarts without permission"
[ "$(code -X POST $A/$P/cancel)" = 202 ] || fail "cancel"
for i in $(seq 1 30); do curl -s "$A/api/processes?text=ORDER-1234" | grep -q '"status":"CANCELLED"' && s=1 && break; sleep 1; done; [ "$s" ] || fail "the list does not show it cancelled"
[ "$(code -X POST $A/$P/cancel)" = 202 ] || [ "$(code -X POST $A/$P/pause)" = 409 ] || fail "no refusal"
curl -s "$O/$X" | grep -q '"status":"RUNNING"' || fail "the other one was touched"
curl -s "$A/$P/operations" | grep -q '"subject":"ana","person":"ana","action":"cancel","answer":202' || fail "not noted"
echo "PASS demo"
