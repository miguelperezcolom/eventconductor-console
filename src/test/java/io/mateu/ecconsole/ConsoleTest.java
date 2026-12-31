package io.mateu.ecconsole;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.*;
import io.mateu.modux.permissions.*;
import io.mateu.modux.permissions.gateway.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.*;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The whole console with a real PostgreSQL and Kafka; the two installations are doubles that note what they are asked. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ConsoleTest {
    static final PostgreSQLContainer DB = new PostgreSQLContainer("postgres:17-alpine");
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:3.8.0");
    static final SigningKeys KEYS = SigningKeys.ephemeral(), OTHER = SigningKeys.ephemeral();
    static final PermissionCatalog.Context CATALOG = PermissionCatalog.ofClasspath().context("processes").orElseThrow();
    static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 31, 10, 0);
    static final List<String> ASKED = new CopyOnWriteArrayList<>();
    static final Map<String, Integer> ANSWER = new ConcurrentHashMap<>();
    static final HttpClient HTTP = HttpClient.newHttpClient();
    static final JsonMapper JSON = JsonMapper.builder().build();
    static HttpServer keys, bookings, shard2, billing;
    static KafkaProducer<String, String> producer;

    @LocalServerPort int port;
    @Autowired JdbcClient jdbc;
    @Autowired Projection projection;
    @Autowired ProcessStore store;

    static HttpServer server(String name) throws Exception {
        var s = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        s.createContext("/", x -> {
            ASKED.add(name + " " + x.getRequestMethod() + " " + x.getRequestURI().getRawPath() + " " + x.getRequestHeaders().getFirst("Authorization"));
            try { Thread.sleep(ANSWER.getOrDefault("slow", 0)); } catch (InterruptedException e) { return; }
            int status = ANSWER.getOrDefault(name, x.getRequestMethod().equals("GET") ? 200 : 202);
            if (status == 0) { x.close(); return; } // hangs up without answering
            reply(x, status, status == 409 ? "{\"detail\":\"It is COMPLETED\"}" : "{\"id\":\"p\",\"status\":\"RUNNING\"}");
        });
        s.start();
        return s;
    }
    static void reply(HttpExchange x, int status, String body) throws java.io.IOException {
        var bytes = body.getBytes(StandardCharsets.UTF_8);
        x.getResponseHeaders().add("Content-Type", "application/json");
        x.sendResponseHeaders(status, bytes.length); x.getResponseBody().write(bytes); x.close();
    }

    @DynamicPropertySource static void settings(DynamicPropertyRegistry r) throws Exception {
        CompletableFuture.allOf(CompletableFuture.runAsync(DB::start), CompletableFuture.runAsync(KAFKA::start)).join();
        keys = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var jwks = com.nimbusds.jose.util.JSONObjectUtils.toJSONString(KEYS.jwks());
        keys.createContext("/", x -> reply(x, 200, jwks)); keys.start();
        bookings = server("bookings"); shard2 = server("bookings-s2"); billing = server("billing");
        producer = new KafkaProducer<>(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringSerializer(), new StringSerializer());
        for (var t : List.of("idx-bookings", "idx-billing")) producer.send(new ProducerRecord<>(t, "x", null)).get(); // creates it
        r.add("spring.datasource.url", DB::getJdbcUrl); r.add("spring.datasource.username", DB::getUsername); r.add("spring.datasource.password", DB::getPassword);
        r.add("console.access.jwk-set-uri", () -> "http://127.0.0.1:" + keys.getAddress().getPort() + "/"); r.add("console.access.issuer", () -> "gateway");
        r.add("console.check-every", () -> "500ms");
        for (var e : Map.of("bookings", bookings, "billing", billing).entrySet()) {
            r.add("console.installations." + e.getKey() + ".url", () -> "http://127.0.0.1:" + e.getValue().getAddress().getPort());
            r.add("console.installations." + e.getKey() + ".brokers", KAFKA::getBootstrapServers);
            r.add("console.installations." + e.getKey() + ".topic", () -> "idx-" + e.getKey());
        }
        r.add("console.installations.bookings.shards.s2", () -> "http://127.0.0.1:" + shard2.getAddress().getPort());
        r.add("console.installations.away.url", () -> "http://127.0.0.1:1"); r.add("console.installations.away.brokers", () -> "127.0.0.1:1");
        r.add("console.installations.nameless.url", () -> "http://127.0.0.1:1"); r.add("console.installations.nameless.brokers", () -> "nobody.invalid:9092"); // does not resolve
    }
    @AfterAll static void down() { keys.stop(0); bookings.stop(0); shard2.stop(0); billing.stop(0); producer.close(); }
    @BeforeEach void clean() { ASKED.clear(); ANSWER.clear(); }

    static String change(String id, String key, String status, LocalDateTime at, String shard, String attributes) {
        return """
            {"type":"process-status-changed","processId":"%s","businessKey":"%s","name":"Order","workflowDefinitionId":"order","workflowDefinitionVersion":3,"status":"%s",
             "completionPercentage":50,"created":"%s","started":null,"finished":null,"occurredAt":"%s","shardId":%s,"searchAttributes":%s,"newField":1}"""
            .formatted(id, key, status, T0, at, shard == null ? "null" : "\"" + shard + "\"", attributes);
    }
    static void send(String installation, String id, String value) throws Exception { producer.send(new ProducerRecord<>("idx-" + installation, id, value)).get(); }
    static String token(SigningKeys keys, String audience, Map<String, List<String>> grants) {
        var perm = new HashMap<String, Object>(Map.of("v", 1)); grants.forEach((scope, names) -> perm.put(scope, PermissionBits.encode(CATALOG, names)));
        return new InternalTokens(keys, "gateway", Duration.ofMinutes(1), 6000).issue("user-ana", "Ana", audience, List.of(), Map.of("processes", perm), null);
    }
    static String token(Map<String, List<String>> grants) { return token(KEYS, "eventconductor", grants); }
    HttpResponse<String> call(String method, String path, String token) throws Exception {
        var r = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api" + path)).method(method, HttpRequest.BodyPublishers.noBody());
        if (token != null) r.header("Authorization", "Bearer " + token);
        return HTTP.send(r.build(), HttpResponse.BodyHandlers.ofString());
    }
    List<String> found(String query, String token) throws Exception {
        var r = call("GET", "/processes?" + query, token); assertThat(r.statusCode()).as(r.body()).isEqualTo(200);
        var all = new ArrayList<String>(); for (JsonNode p : JSON.readTree(r.body()).path("rows")) all.add(p.path("installation").asString() + "/" + p.path("processId").asString());
        return all;
    }
    void until(String installation, String id, String status) throws Exception {
        for (int i = 0; i < 150; i++) {
            if (jdbc.sql("SELECT status FROM process WHERE installation=? AND process_id=?").params(installation, id).query(String.class).optional().equals(Optional.of(status))) return;
            Thread.sleep(100);
        }
        Assertions.fail(installation + "/" + id + " never reached " + status);
    }

    @Test void oneListOfBothAndEachPersonOnlyTheirs() throws Exception {
        // the same process id and key in both: two different processes
        send("bookings", "same", change("same", "K-100", "RUNNING", T0, "s1", "null")); send("billing", "same", change("same", "K-100", "ERROR", T0, null, "null"));
        until("bookings", "same", "RUNNING"); until("billing", "same", "ERROR");
        assertThat(found("text=k-100", token(Map.of("*", List.of("view"))))).containsExactlyInAnyOrder("bookings/same", "billing/same");
        var ana = token(Map.of("ec:bookings", List.of("view")));
        assertThat(found("text=k-100", ana)).containsExactly("bookings/same");
        assertThat(found("text=k-100&installation=billing", ana)).isEmpty();
        assertThat(found("text=k-100", token(Map.of("ec:bookings", List.of("cancel"))))).isEmpty();
        assertThat(call("GET", "/installations/billing/processes/same", ana).statusCode()).isEqualTo(404);
        assertThat(call("GET", "/installations", ana).body()).contains("bookings").doesNotContain("billing").doesNotContain("away");
        assertThat(ASKED).isEmpty();
    }
    @Test void filters() throws Exception {
        var all = token(Map.of("*", List.of("view")));
        send("bookings", "f1", change("f1", "F-1", "RUNNING", T0, null, "[{\"name\":\"customer\",\"type\":\"keyword\",\"keyword\":\"C-9\"},{\"name\":\"amount\",\"type\":\"number\",\"number\":120.0}]"));
        send("bookings", "f2", change("f2", "F-2", "ERROR", T0, null, "[{\"name\":\"customer\",\"type\":\"keyword\",\"keyword\":\"C-8\"}]"));
        until("bookings", "f1", "RUNNING"); until("bookings", "f2", "ERROR");
        assertThat(found("text=F-&status=ERROR", all)).containsExactly("bookings/f2");
        assertThat(found("attribute=customer:C-9", all)).containsExactly("bookings/f1");
        assertThat(found("attribute=customer:C-9&attribute=amount:120", all)).containsExactly("bookings/f1");
        assertThat(found("attribute=customer:C-8&attribute=amount:120", all)).isEmpty();
        assertThat(found("text=F%25", all)).as("% is a letter, not a wildcard").isEmpty();
        assertThat(found("text=F-&from=2027-01-01T00:00:00", all)).isEmpty();
        assertThat(found("text=F-&size=1&page=1", all)).hasSize(1);
        assertThat(JSON.readTree(call("GET", "/processes?text=F-&size=1", all).body()).path("total").asInt()).isEqualTo(2);
        assertThat(found("text=F-&sort=businessKey&ascending=true", all)).containsExactly("bookings/f1", "bookings/f2");
        assertThat(found("text=F-&sort=businessKey", all)).containsExactly("bookings/f2", "bookings/f1");
        assertThat(found("text=F-&sort=1;drop", all)).hasSize(2);
        assertThat(call("GET", "/processes?attribute=customer", all).statusCode()).isEqualTo(400);
    }
    @Test void lateRepeatedAndUnreadableEventsDoNotSpoilTheList() throws Exception {
        send("bookings", "o", change("o", "O-1", "COMPLETED", T0.plusSeconds(9), null, "[{\"name\":\"c\",\"keyword\":\"1\"}]")); until("bookings", "o", "COMPLETED");
        send("bookings", "o", "not json"); send("bookings", "o", "null"); send("bookings", "o", "{\"type\":\"another\",\"status\":{\"x\":1}}"); send("bookings", "o", null);
        send("bookings", "o", change("o", "O-1", "RUNNING", T0.plusSeconds(3), null, "[]")); // older
        send("bookings", "o", change("o", "O-1", "COMPLETED", T0.plusSeconds(9), null, "[]")); // repeated
        send("bookings", "nul", change("nul", "a\\u0000b", "RUNNING", T0, null, "null")); until("bookings", "nul", "RUNNING");
        until("bookings", "o", "COMPLETED");
        assertThat(jdbc.sql("SELECT count(*) FROM process_attribute WHERE process_id='o'").query(Integer.class).single()).isEqualTo(1);
    }
    @Test void operatesInTheOwnerWithTheCallersTokenAndKeepsWhoDidIt() throws Exception {
        send("bookings", "op 1", change("op 1", "P-1", "RUNNING", T0, null, "null")); until("bookings", "op 1", "RUNNING");
        var viewer = token(Map.of("ec:bookings", List.of("view"), "ec:billing", List.of("view", "cancel")));
        assertThat(call("POST", "/installations/bookings/processes/op%201/cancel", viewer).statusCode()).isEqualTo(403);
        assertThat(ASKED).isEmpty();
        var ana = token(Map.of("ec:bookings", List.of("view", "cancel")));
        assertThat(call("POST", "/installations/bookings/processes/op%201/cancel", ana).statusCode()).isEqualTo(202);
        assertThat(ASKED).containsExactly("bookings POST /workflow/api/processes/op%201/cancel Bearer " + ana);
        assertThat(call("POST", "/installations/bookings/processes/op%201/pause", ana).statusCode()).isEqualTo(403);
        ANSWER.put("bookings", 409);
        var refused = call("POST", "/installations/bookings/processes/op%201/cancel", ana);
        assertThat(refused.statusCode()).isEqualTo(409); assertThat(refused.body()).contains("It is COMPLETED");
        ANSWER.put("bookings", 504);
        assertThat(call("POST", "/installations/bookings/processes/op%201/cancel", ana).body()).contains("\"done\":null").contains("may have done it");
        ANSWER.put("bookings", 0);
        var silent = call("POST", "/installations/bookings/processes/op%201/cancel", ana);
        assertThat(silent.statusCode()).isEqualTo(502); assertThat(silent.body()).contains("\"done\":null").contains("may have done it");
        var history = JSON.readTree(call("GET", "/installations/bookings/processes/op%201/operations", ana).body());
        assertThat(history).hasSize(4); assertThat(history.get(0).path("subject").asString()).isEqualTo("user-ana");
        assertThat(history.get(0).path("answer").isNull()).isTrue(); assertThat(history.get(1).path("answer").asInt()).isEqualTo(504); assertThat(history.get(2).path("answer").asInt()).isEqualTo(409); assertThat(history.get(3).path("answer").asInt()).isEqualTo(202);
        assertThat(call("POST", "/installations/bookings/processes/unknown/cancel", ana).statusCode()).isEqualTo(404);
        assertThat(call("POST", "/installations/other/processes/x/cancel", token(Map.of("*", List.of("view", "cancel")))).statusCode()).isEqualTo(404);
    }
    @Test void severalAtOnceEachWithItsAnswer() throws Exception {
        for (var id : List.of("m1", "m2")) { send("bookings", id, change(id, id, "RUNNING", T0, null, "null")); until("bookings", id, "RUNNING"); }
        send("billing", "m3", change("m3", "m3", "RUNNING", T0, null, "null")); until("billing", "m3", "RUNNING");
        var ana = token(Map.of("ec:bookings", List.of("view", "cancel"), "ec:billing", List.of("view")));
        var r = post("/operations/cancel", ana, "[" + target("bookings", "m1") + "," + target("billing", "m3") + "," + target("bookings", "none") + "," + target("bookings", "m2") + "," + target("bookings", "m1") + "]");
        assertThat(r.statusCode()).as(r.body()).isEqualTo(200);
        var each = JSON.readTree(r.body());
        assertThat(each.valueStream().map(e -> e.path("processId").asString() + " " + e.path("outcome").path("status").asInt()).toList()).containsExactly("m1 202", "m3 403", "none 404", "m2 202");
        assertThat(ASKED).hasSize(2).allMatch(a -> a.startsWith("bookings POST"));
        assertThat(JSON.readTree(call("GET", "/installations/bookings/processes/m2/operations", ana).body()).get(0).path("person").asString()).isEqualTo("Ana");
        assertThat(post("/operations/cancel", ana, "[{}]").statusCode()).isEqualTo(400);
        assertThat(post("/operations/cancel", ana, "[" + String.join(",", Collections.nCopies(201, target("bookings", "m1"))) + "]").statusCode()).isEqualTo(400);
        assertThat(post("/operations/delete", ana, "[]").statusCode()).isEqualTo(404);
        assertThat(ASKED).hasSize(2);
    }
    @Test void whatDoesNotFitInTheLifeOfTheTokenIsNotSent() throws Exception {
        for (int i = 0; i < 12; i++) send("bookings", "t" + i, change("t" + i, "t" + i, "RUNNING", T0, null, "null"));
        until("bookings", "t11", "RUNNING"); for (int i = 0; i < 12; i++) until("bookings", "t" + i, "RUNNING");
        ANSWER.put("slow", 3000);
        var brief = new InternalTokens(KEYS, "gateway", Duration.ofSeconds(5), 6000).issue("user-ana", "Ana", "eventconductor", List.of(),
            Map.of("processes", Map.of("v", 1, "*", PermissionBits.encode(CATALOG, List.of("view", "cancel")))), null);
        var r = JSON.readTree(post("/operations/cancel", brief, "[" + String.join(",", java.util.stream.IntStream.range(0, 12).mapToObj(i -> target("bookings", "t" + i)).toList()) + "]").body());
        assertThat(r.valueStream().filter(e -> e.path("outcome").path("status").asInt() == 202)).hasSize(8);
        assertThat(r.valueStream().filter(e -> e.path("outcome").path("detail").asString().startsWith("Not sent"))).hasSize(4);
        assertThat(ASKED).hasSize(8);
    }
    static String target(String installation, String id) { return "{\"installation\":\"" + installation + "\",\"processId\":\"" + id + "\"}"; }
    HttpResponse<String> post(String path, String token, String body) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api" + path)).header("Authorization", "Bearer " + token)
            .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }
    @Test void onlyWhatEndedLongAgoIsForgotten() throws Exception {
        var now = LocalDateTime.now();
        for (var p : List.of("r-old COMPLETED 40", "r-new COMPLETED 20", "r-error ERROR 40", "r-cancelled CANCELLED 40", "r-running RUNNING -")) {
            var f = p.split(" ");
            jdbc.sql("INSERT INTO process (installation, process_id, status, finished, occurred_at) VALUES ('ended', ?, ?, ?::timestamp, now())")
                .params(f[0], f[1], f[2].equals("-") ? null : now.minusDays(Long.parseLong(f[2])).toString()).update();
        }
        jdbc.sql("INSERT INTO process_attribute VALUES ('ended', 'r-old', 'c', '1', null, null)").update();
        new Retention(store, null).clean();
        assertThat(left()).hasSize(5);
        new Retention(store, Duration.ofDays(30)).clean();
        assertThat(left()).containsExactlyInAnyOrder("r-new", "r-error", "r-running");
        jdbc.sql("INSERT INTO operation (subject, person, installation, process_id, action) VALUES ('user-ana', 'Ana', 'bookings', 'gone', 'cancel')").update();
        assertThat(call("GET", "/installations/bookings/processes/gone/operations", token(Map.of("ec:bookings", List.of("view")))).body()).contains("user-ana");
        assertThat(call("GET", "/installations/bookings/processes/gone/operations", token(Map.of("ec:billing", List.of("view")))).statusCode()).isEqualTo(404);
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Retention(store, Duration.ofHours(1)));
    }
    private List<String> left() { return jdbc.sql("SELECT process_id FROM process WHERE process_id LIKE 'r-%'").query(String.class).list(); }
    @Test void asksTheShardThatHoldsIt() throws Exception {
        send("bookings", "sh2", change("sh2", "S-2", "RUNNING", T0, "s2", "null")); until("bookings", "sh2", "RUNNING");
        var ana = token(Map.of("ec:bookings", List.of("view", "pause")));
        assertThat(call("GET", "/installations/bookings/processes/sh2/steps", ana).statusCode()).isEqualTo(200);
        assertThat(call("POST", "/installations/bookings/processes/sh2/pause", ana).statusCode()).isEqualTo(202);
        assertThat(ASKED).hasSize(2).allMatch(a -> a.startsWith("bookings-s2 "));
    }
    @Test void oneAwayIsSaidAndDoesNotStopTheRest() throws Exception {
        jdbc.sql("INSERT INTO process (installation, process_id, status, occurred_at) VALUES ('away','a1','RUNNING',now()) ON CONFLICT DO NOTHING").update();
        var all = token(Map.of("*", List.of("view", "cancel")));
        assertThat(found("installation=away", all)).containsExactly("away/a1");
        var r = call("POST", "/installations/away/processes/a1/cancel", all);
        assertThat(r.statusCode()).isEqualTo(502); assertThat(r.body()).contains("\"done\":false").contains("nothing was done");
        assertThat(call("GET", "/installations/away/processes/a1", all).statusCode()).isEqualTo(502);
        for (int i = 0; i < 150 && !projection.states().stream().anyMatch(s -> s.installation().equals("bookings") && Long.valueOf(0).equals(s.behind())); i++) Thread.sleep(100);
        assertThat(projection.states()).anySatisfy(s -> { assertThat(s.installation()).isEqualTo("bookings"); assertThat(s.behind()).isZero(); })
            .anySatisfy(s -> { assertThat(s.installation()).isEqualTo("away"); assertThat(s.behind()).isNull(); });
    }
    @Test void aReaderThatCouldNotStartIsTriedAgain() throws Exception {
        var kafka = new HashMap<>(Map.of("fetch.min.bytes", "wrong")); // as a name that does not resolve: the consumer cannot be made
        var late = new ConsoleProperties.Installation(URI.create("http://127.0.0.1:1"), Map.of(), KAFKA.getBootstrapServers(), "idx-late", "late", kafka);
        var reader = new Projection(new ConsoleProperties(Map.of("late", late), new ConsoleProperties.Access("http://x", "gateway", "eventconductor")), store, JSON);
        send("late", "l1", change("l1", "LATE-1", "RUNNING", T0, null, "null"));
        reader.start();
        try {
            kafka.clear(); reader.check(); reader.check();
            until("late", "l1", "RUNNING");
        } finally { reader.stop(); }
    }
    @Test void nobodyEntersWithoutATokenForThis() throws Exception {
        var all = Map.of("*", List.of("view"));
        assertThat(call("GET", "/processes", null).statusCode()).isEqualTo(401);
        assertThat(call("GET", "/processes", token(OTHER, "eventconductor", all)).statusCode()).isEqualTo(401);
        assertThat(call("GET", "/processes", token(KEYS, "another", all)).statusCode()).isEqualTo(401);
    }
}
