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

    static HttpServer server(String name) throws Exception {
        var s = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        s.createContext("/", x -> {
            ASKED.add(name + " " + x.getRequestMethod() + " " + x.getRequestURI().getRawPath() + " " + x.getRequestHeaders().getFirst("Authorization"));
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
    @Test void nobodyEntersWithoutATokenForThis() throws Exception {
        var all = Map.of("*", List.of("view"));
        assertThat(call("GET", "/processes", null).statusCode()).isEqualTo(401);
        assertThat(call("GET", "/processes", token(OTHER, "eventconductor", all)).statusCode()).isEqualTo(401);
        assertThat(call("GET", "/processes", token(KEYS, "another", all)).statusCode()).isEqualTo(401);
    }
}
