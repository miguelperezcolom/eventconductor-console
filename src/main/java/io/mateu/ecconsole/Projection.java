package io.mateu.ecconsole;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.*;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Reads the changes of every installation, each from its own Kafka, and says which one it read them from: the events
 * do not carry it. One installation that is away or behind holds back only its own rows.
 */
@Component
public class Projection implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(Projection.class);

    /** @param behind changes not applied yet; null when its Kafka does not answer. {@code since}: when the last one applied was sent */
    public record State(String installation, Long behind, Instant since) {}

    private final ConsoleProperties properties;
    private final ProcessStore store;
    private final JsonMapper json;
    private final Map<String, ConcurrentMessageListenerContainer<String, String>> readers = new ConcurrentHashMap<>();
    private final Map<String, Instant> applied = new ConcurrentHashMap<>();
    private final Map<String, State> states = new ConcurrentHashMap<>();
    private volatile boolean running;

    Projection(ConsoleProperties properties, ProcessStore store, JsonMapper json) {
        this.properties = properties;
        this.store = store;
        this.json = json;
    }

    @Override public void start() {
        running = true;
        properties.installations().forEach(this::read);
    }

    /** Starts its reader if it has none. The name of its Kafka may not resolve yet: then {@link #check()} tries again, and the rest go on. */
    private synchronized void read(String name, ConsoleProperties.Installation it) {
        if (!running || readers.containsKey(name)) return;
        var config = common(it);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, it.group());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        var container = new ContainerProperties(it.topic());
        container.setMissingTopicsFatal(false);
        container.setAuthExceptionRetryInterval(Duration.ofSeconds(10)); // without it, one refusal stops the reader for good
        container.setMessageListener((BatchMessageListener<String, String>) records -> apply(name, records));
        var reader = new ConcurrentMessageListenerContainer<String, String>(
            new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new StringDeserializer()), container);
        // the console's database is away: the batch is tried again until it is back, never given up
        var again = new ExponentialBackOff(200, 2);
        again.setMaxInterval(10_000);
        reader.setCommonErrorHandler(new DefaultErrorHandler(again));
        reader.setBeanName("projection-" + name);
        try {
            reader.start();
            readers.put(name, reader);
        } catch (RuntimeException e) {
            log.warn("{}: its changes cannot be read yet, it will be tried again: {}", name, (e.getCause() == null ? e : e.getCause()).toString());
            reader.stop();
        }
    }

    private void apply(String installation, List<ConsumerRecord<String, String>> records) {
        var changes = new ArrayList<StatusChange>(records.size());
        for (var record : records) {
            if (record.value() == null) continue; // a deletion mark of the compacted topic
            try {
                var event = json.readTree(record.value().replace("\\u0000", "")); // PostgreSQL cannot hold it
                // an installation without shards publishes them in its outbox topic, among its other events
                if (event.path("type").isString() && !StatusChange.TYPE.equals(event.path("type").asString())) continue;
                var change = json.treeToValue(event, StatusChange.class);
                if (change != null && change.usable()) changes.add(change);
                else log.warn("{}: {}-{}@{} is not an event, skipped", installation, record.topic(), record.partition(), record.offset());
            } catch (JacksonException e) {
                log.warn("{}: {}-{}@{} cannot be read, skipped", installation, record.topic(), record.partition(), record.offset());
            }
        }
        store.apply(installation, changes);
        if (!records.isEmpty()) applied.put(installation, Instant.ofEpochMilli(records.getLast().timestamp()));
    }

    private static Map<String, Object> common(ConsoleProperties.Installation it) {
        var config = new HashMap<String, Object>(it.kafka()); // security, for instance
        config.put("bootstrap.servers", it.brokers());
        return config;
    }

    /** How far behind each one is, asked to its Kafka; at the same time, so that one that is away does not delay the rest. */
    @Scheduled(fixedDelayString = "${console.check-every:15s}")
    void check() {
        try (var each = Executors.newVirtualThreadPerTaskExecutor()) {
            properties.installations().forEach((name, it) -> each.submit(() -> {
                if (!readers.containsKey(name)) read(name, it);
                Long behind = null;
                try { behind = behind(it); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                catch (ExecutionException e) {
                    if (e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException) behind = 0L; // nothing published yet
                    else log.warn("{}: its Kafka does not answer: {}", name, e.getCause().toString());
                }
                catch (Exception e) { log.warn("{}: its Kafka does not answer: {}", name, e.toString()); }
                states.put(name, new State(name, behind, applied.get(name)));
            }));
        }
    }

    private static long behind(ConsoleProperties.Installation it) throws Exception {
        var config = common(it);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 4000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        var admin = Admin.create(config);
        try {
            var latest = new HashMap<TopicPartition, OffsetSpec>();
            var first = new HashMap<TopicPartition, OffsetSpec>();
            admin.describeTopics(List.of(it.topic())).allTopicNames().get(6, TimeUnit.SECONDS).get(it.topic()).partitions().forEach(p -> {
                latest.put(new TopicPartition(it.topic(), p.partition()), OffsetSpec.latest());
                first.put(new TopicPartition(it.topic(), p.partition()), OffsetSpec.earliest());
            });
            var ends = admin.listOffsets(latest).all().get(6, TimeUnit.SECONDS);
            var starts = admin.listOffsets(first).all().get(6, TimeUnit.SECONDS);
            var done = admin.listConsumerGroupOffsets(it.group()).partitionsToOffsetAndMetadata().get(6, TimeUnit.SECONDS);
            long behind = 0;
            for (var end : ends.entrySet()) {
                var mine = done.get(end.getKey());
                behind += Math.max(0, end.getValue().offset() - (mine == null ? starts.get(end.getKey()).offset() : mine.offset()));
            }
            return behind;
        } finally {
            admin.close(Duration.ZERO);
        }
    }

    public List<State> states() {
        return properties.installations().keySet().stream().map(n -> states.getOrDefault(n, new State(n, null, null))).toList();
    }

    @Override public synchronized void stop() { running = false; readers.values().forEach(r -> r.stop()); readers.clear(); }
    @Override public boolean isRunning() { return running; }
}
