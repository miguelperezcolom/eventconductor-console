package io.mateu.ecconsole;

import java.net.ConnectException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.*;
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
        var answer = http.sendAsync(request, HttpResponse.BodyHandlers.ofString());
        try {
            // the timeout of the request ends with the headers: this one covers the body too
            var response = answer.get(20, TimeUnit.SECONDS);
            return new Answer(response.statusCode(), response.body(), true);
        } catch (ExecutionException e) {
            return new Answer(null, null, !(e.getCause() instanceof ConnectException || e.getCause() instanceof HttpConnectTimeoutException));
        } catch (TimeoutException e) {
            answer.cancel(true);
            return new Answer(null, null, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Answer(null, null, true);
        }
    }
}
