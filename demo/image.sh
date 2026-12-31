#!/bin/bash
# demo/image.sh <image>: it starts as the README says, with its settings in a file, and lets nobody in without a token
I=${1:?image}; N=ecc-image; D=$(mktemp -d); trap 'docker rm -f $N $N-db >/dev/null 2>&1; docker network rm $N >/dev/null 2>&1; rm -rf "$D"' EXIT
cat > "$D/application.yaml" <<'Y'
console:
  installations:
    bookings: { brokers: "nobody:9092", url: "http://nobody" }
  access: { jwk-set-uri: "http://nobody/jwks.json", issuer: gateway }
Y
chmod 755 "$D"; chmod 644 "$D/application.yaml"
docker network create $N >/dev/null || exit 1
docker run -d --name $N-db --network $N -e POSTGRES_USER=console -e POSTGRES_PASSWORD=console postgres:17-alpine >/dev/null || exit 1
for i in $(seq 1 60); do docker exec $N-db psql -h 127.0.0.1 -U console -c 'select 1' >/dev/null 2>&1 && break; sleep 1; done
docker run -d --name $N --network $N -p 127.0.0.1::8096 -v "$D:/opt/app/config:ro" \
  -e DB_URL=jdbc:postgresql://$N-db:5432/console -e DB_USERNAME=console -e DB_PASSWORD=console "$I" >/dev/null || exit 1
A=$(docker port $N 8096 | head -1); fail() { echo "FAIL $1"; docker logs --tail 40 $N; exit 1; }
for i in $(seq 1 90); do curl -sf "http://$A/actuator/health" >/dev/null && break; [ "$(docker inspect -f '{{.State.Running}}' $N)" = true ] || fail "it ended"; sleep 1; done
curl -sf "http://$A/actuator/health" | grep -q UP || fail health
c=$(curl -s -o /dev/null -w '%{http_code}' "http://$A/api/processes"); [ "$c" = 401 ] || fail "without a token: $c"
[ "$(docker exec $N id -u)" = 10001 ] || fail "user"
[ "$(docker exec $N-db psql -qtA -U console -c "select count(*) from information_schema.tables where table_name='operation'")" = 1 ] || fail tables
echo "PASS $I"
