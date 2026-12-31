#!/bin/bash
# The console with two real EventConductor installations: bookings, with two shards, and billing, without.
#   demo/demo.sh up     then http://localhost:8101 (Ana: bookings only) and http://localhost:8102 (an operator of everything)
#   demo/demo.sh down   removes it all
# There is no sign-in: a stand-in for the gateway of Modux Access gives each port its person. It listens on 127.0.0.1 only.
cd "$(dirname "$0")/.." || exit 1
L=demo/target; mkdir -p $L
down() { [ -f $L/pids ] && xargs kill < $L/pids 2>/dev/null; rm -f $L/pids; docker rm -f ecc-demo-db ecc-demo-kafka >/dev/null 2>&1; }
until_ok() { for i in $(seq 1 90); do "${@:2}" >/dev/null 2>&1 && return; [ -f $L/pids ] && ! xargs kill -0 < $L/pids 2>/dev/null && { echo "FAIL $1: a process ended, see $L"; exit 1; }; sleep 1; done; echo "FAIL $1"; exit 1; }
[ "$1" = down ] && { down; echo removed; exit; }
[ "$1" = up ] || { sed -n 2,5p "$0"; exit 1; }
down
[ -f demo/ec/target/demo-ec-0.jar ] || mvn -q -B -f demo/ec/pom.xml package || exit 1
mvn -q -B -DskipTests package && mvn -q dependency:build-classpath -Dmdep.outputFile=$L/cp || exit 1
docker run -d --name ecc-demo-db -p 127.0.0.1:5455:5432 -e POSTGRES_USER=demo -e POSTGRES_PASSWORD=demo postgres:17-alpine >/dev/null
docker run -d --name ecc-demo-kafka -p 127.0.0.1:9455:9455 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9455,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9455 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 apache/kafka:4.1.1 >/dev/null
until_ok database docker exec ecc-demo-db psql -h 127.0.0.1 -U demo -c 'select 1'
for d in bookings_s1 bookings_s2 bookings_index billing console; do docker exec ecc-demo-db psql -q -U demo -c "CREATE DATABASE $d"; done
# with shards, an installation has an index of its own, which its projector fills: here only its tables, empty
unzip -p demo/ec/target/demo-ec-0.jar 'BOOT-INF/lib/process-index-*.jar' > $L/process-index.jar
for v in 1 2 3 4 5; do unzip -p $L/process-index.jar "db/migration/processindex/V${v}__*.sql"; done | docker exec -i ecc-demo-db psql -q -U demo -d bookings_index -v ON_ERROR_STOP=1 || exit 1
until_ok kafka docker exec ecc-demo-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9455 --list
docker exec ecc-demo-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9455 --create --topic process-index --partitions 3 --config cleanup.policy=compact >/dev/null
DB=jdbc:postgresql://127.0.0.1:5455
run() { local name=$1; shift; "$@" > $L/$name.log 2>&1 & echo $! >> $L/pids; }
ec() { local id=$1 name=$2 port=$3; shift 3; run ec-$id java -Xmx400m -jar demo/ec/target/demo-ec-0.jar --server.address=127.0.0.1 --server.port=$port --ec.name=$name --ec.jwks=http://127.0.0.1:8180/ \
  --spring.datasource.url=$DB/$id --spring.datasource.username=demo --spring.datasource.password=demo --spring.cloud.stream.kafka.binder.brokers=127.0.0.1:9455 \
  --spring.cloud.stream.bindings.consumeOutbox-in-0.destination=outbox-$id --spring.cloud.stream.bindings.outbox.destination=outbox-$id --spring.cloud.stream.bindings.consumeOutbox-in-0.group=$id \
  --spring.cloud.stream.bindings.consumeUpstream-in-0.destination=upstream-$id --spring.cloud.stream.bindings.upstream.destination=upstream-$id --spring.cloud.stream.bindings.consumeUpstream-in-0.group=$id-up \
  --spring.cloud.stream.bindings.downstream.destination=downstream-$id --spring.cloud.stream.bindings.deadLetter.destination=dead-letter-$id "$@"; }
run gateway java -cp target/test-classes:target/classes:$(cat $L/cp) io.mateu.ecconsole.DemoGateway http://127.0.0.1:8096 8180 \
  8101=ana:ec:bookings/view,cancel,pause,resume 8102=operator:'*/view,start,cancel,pause,resume,retry,restart'
shard="--workflow.sharding.enabled=true --workflow.projection.mode=remote --workflow.projection.datasource.url=$DB/bookings_index --workflow.projection.datasource.username=demo --workflow.projection.datasource.password=demo"
ec bookings_s1 bookings 18811 $shard --workflow.sharding.shard-id=s1
ec bookings_s2 bookings 18812 $shard --workflow.sharding.shard-id=s2
ec billing billing 18813
I=--console.installations; run console java -Xmx400m -jar target/eventconductor-console-*.jar --server.address=127.0.0.1 --server.port=8096 --spring.datasource.url=$DB/console --spring.datasource.username=demo --spring.datasource.password=demo \
  --console.access.jwk-set-uri=http://127.0.0.1:8180/ --console.access.issuer=gateway \
  $I.bookings.brokers=127.0.0.1:9455 $I.bookings.shards.s1=http://127.0.0.1:18811 $I.bookings.shards.s2=http://127.0.0.1:18812 \
  $I.billing.brokers=127.0.0.1:9455 $I.billing.url=http://127.0.0.1:18813 $I.billing.topic=outbox-billing
until_ok console curl -sf http://127.0.0.1:8096/actuator/health
for p in 18811 18812 18813; do until_ok "EC $p" curl -s http://127.0.0.1:$p/; done
T=$(curl -sf http://127.0.0.1:8180/token)
start() { curl -sf -o /dev/null -X POST http://127.0.0.1:$1/workflow/api/processes -H "Authorization: Bearer $T" -H 'Content-Type: application/json' -d "{\"definitionId\":\"slow\",\"businessKey\":\"$2\"}" || { echo "FAIL start $2"; exit 1; }; }
for i in 1 2 3 4; do start 18811 "BOOKING-100$i"; start 18812 "BOOKING-200$i"; start 18813 "INVOICE-300$i"; done
start 18812 ORDER-1234; start 18813 ORDER-1234 # the same key in both: two processes
until_ok "the list" sh -c "curl -s 'http://127.0.0.1:8102/api/processes?size=100' | grep -o RUNNING | wc -l | grep -q 14"
echo "PASS: http://localhost:8101 (Ana) and http://localhost:8102 (operator)"
