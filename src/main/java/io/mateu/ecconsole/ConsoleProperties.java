package io.mateu.ecconsole;

import java.net.URI;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** The installations this console covers, and whose tokens it accepts. */
@ConfigurationProperties("console")
public record ConsoleProperties(Map<String, Installation> installations, Access access) {

    /**
     * @param url     its REST API; with shards, the one for the processes whose shard has no address of its own
     * @param shards  the REST API of each shard, by its id: only the shard that holds a process knows its steps and log
     * @param brokers the Kafka where it publishes {@code ProcessStatusChanged}
     * @param group   the consumer group: a new one reads the topic from the start, which rebuilds the list
     */
    public record Installation(URI url, @DefaultValue Map<String, URI> shards, String brokers, @DefaultValue("process-index") String topic,
                               @DefaultValue("eventconductor-console") String group, @DefaultValue Map<String, String> kafka) {
        /** Where to ask about a process of this shard; null when it is not configured. */
        URI address(String shard) { return shard == null ? url : shards.getOrDefault(shard, url); }
    }

    public record Access(String jwkSetUri, String issuer, @DefaultValue("eventconductor") String audience) {}

    public ConsoleProperties {
        installations = installations == null ? Map.of() : new TreeMap<>(installations);
        installations.forEach((name, it) -> {
            if (!name.matches("[a-z0-9_-]{1,63}")) // what a scope of Modux Access can hold
                throw new IllegalArgumentException("The installation '" + name + "' needs a name of lower-case letters, digits, - and _");
            if (it.url() == null && it.shards().isEmpty() || it.brokers() == null || it.brokers().isBlank())
                throw new IllegalArgumentException("The installation '" + name + "' needs a url, or one for each shard, and its brokers");
        });
        if (access == null || access.jwkSetUri() == null || access.issuer() == null)
            throw new IllegalArgumentException("console.access.jwk-set-uri and console.access.issuer are needed: nobody enters without a token");
    }
}
