package io.mateu.ecconsole;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.springframework.stereotype.Component;

/** Speaks with the REST API of the installation that owns a process, with the caller's own token. */
@Component
public class Installations {
    /** @param status its HTTP status; null when it did not answer. {@code sent}: whether it may have got the request */
    public record Answer(Integer status, String body, boolean sent) {
        boolean ok() { return status != null && status / 100 == 2; }
    }

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(Installations.class);
    private final ConsoleProperties properties;
    // a redirect is not followed: it would take the token elsewhere
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).followRedirects(HttpClient.Redirect.NEVER).build();

    Installations(ConsoleProperties properties) { this.properties = properties; }

    Answer get(ProcessStore.Place place, String part, String token) { return call("GET", place, part, token); }

    Answer post(ProcessStore.Place place, String action, String token) { return call("POST", place, action, token); }

    private Answer call(String method, ProcessStore.Place place, String part, String token) {
        var address = properties.installations().get(place.installation()).address(place.shard());
        if (address == null) {
            log.warn("{}: the shard {} has no address in console.installations.{}.shards", place.installation(), place.shard(), place.installation());
            return new Answer(null, null, false);
        }
        var base = address.toString().replaceAll("/+$", "");
        var id = URLEncoder.encode(place.processId(), StandardCharsets.UTF_8).replace("+", "%20");
        var request = HttpRequest.newBuilder(URI.create(base + "/workflow/api/processes/" + id + (part.isEmpty() ? "" : "/" + part)))
            .timeout(Duration.ofSeconds(15)).header("Authorization", "Bearer " + token).header("Accept", "application/json, application/problem+json")
            .method(method, HttpRequest.BodyPublishers.noBody()).build();
        try {
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            return new Answer(response.statusCode(), response.body(), true);
        } catch (ConnectException | HttpConnectTimeoutException e) {
            return new Answer(null, null, false);
        } catch (IOException e) {
            return new Answer(null, null, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Answer(null, null, true);
        }
    }
}
