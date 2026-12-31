package io.mateu.ecconsole;

import io.mateu.modux.permissions.PermissionCheck;
import java.util.*;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** What a person can do here. Every door, the screens and the API, goes through it. */
@Service
public class Console {
    public static final Set<String> ACTIONS = Set.of("cancel", "pause", "resume", "retry", "restart");
    public static final int MAX_TARGETS = 200;
    private static final int AT_ONCE = 8;
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(Console.class);
    static final Set<String> PARTS = Set.of("", "steps", "logs");

    /** @param done whether the installation accepted it; null: it did not answer and may have got it */
    public record Outcome(Boolean done, Integer status, String detail) {}

    private final ConsoleProperties properties;
    private final PermissionCheck permissions;
    private final ProcessStore store;
    private final Installations installations;
    private final OperationLog operations;
    private final Projection projection;
    private final JsonMapper json;

    Console(ConsoleProperties properties, PermissionCheck permissions, ProcessStore store, Installations installations,
            OperationLog operations, Projection projection, JsonMapper json) {
        this.properties = properties;
        this.permissions = permissions;
        this.store = store;
        this.installations = installations;
        this.operations = operations;
        this.projection = projection;
        this.json = json;
    }

    /** The installations where the caller may do this. */
    public Set<String> reach(Authentication who, String action) {
        return properties.installations().keySet().stream().filter(name -> may(who, action, name)).collect(Collectors.toCollection(TreeSet::new));
    }

    private boolean may(Authentication who, String action, String installation) {
        return permissions.has(who, "processes", action, "ec:" + installation);
    }

    public ProcessStore.Page find(Authentication who, ProcessStore.Search search, ProcessStore.Sort sort, int page, int size) {
        return store.find(search, reach(who, "view"), sort, page, size);
    }

    public List<Projection.State> states(Authentication who) {
        var mine = reach(who, "view");
        return projection.states().stream().filter(s -> mine.contains(s.installation())).toList();
    }

    /** The process as its installation has it now: {@code part} is empty, {@code steps} or {@code logs}. */
    public Installations.Answer read(Authentication who, String installation, String processId, String part) {
        var place = visible(who, installation, processId);
        if (!PARTS.contains(part)) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        return installations.get(place, part, token(who));
    }

    public List<OperationLog.Entry> history(Authentication who, String installation, String processId) {
        // also of one that is no longer in the list
        if (!properties.installations().containsKey(installation) || !may(who, "view", installation)) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No such process");
        return operations.of(installation, processId);
    }

    public Outcome operate(Authentication who, String installation, String processId, String action) {
        if (!ACTIONS.contains(action)) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        var place = visible(who, installation, processId);
        if (!may(who, action, installation))
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "You may not " + action + " processes of " + installation);
        long id = operations.asked(who.getName(), person(who), installation, processId, action);
        var answer = installations.post(place, action, token(who));
        // a fault, of the installation or of something in between, does not say whether it was done
        var outcome = answer.status() != null && answer.status() >= 500 ? new Outcome(null, answer.status(), installation + " failed with HTTP " + answer.status() + ": it may have done it. Look at the process before asking again.")
            : answer.status() != null ? new Outcome(answer.ok(), answer.status(), answer.ok() ? "Accepted by " + installation : reason(answer))
            : answer.sent() ? new Outcome(null, null, installation + " did not answer: it may have done it. Look at the process before asking again.")
            : new Outcome(false, null, installation + " cannot be reached: nothing was done.");
        operations.answered(id, outcome.status(), outcome.detail());
        return outcome;
    }

    /** @param outcome what {@link #operate} said of it, its refusals too */
    public record Result(String installation, String processId, Outcome outcome) {}
    public record Target(String installation, String processId) {}

    /** The same operation on several, each with its own check, its own note and its own answer: one that fails stops no other. */
    public List<Result> operate(Authentication who, List<Target> targets, String action) {
        if (targets.size() > MAX_TARGETS) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "At most " + MAX_TARGETS + " at once");
        var expires = ((JwtAuthenticationToken) who).getToken().getExpiresAt();
        var until = expires == null ? java.time.Instant.MAX : expires.minusSeconds(2); // later, the installation would refuse the token
        var turns = new java.util.concurrent.Semaphore(AT_ONCE);
        try (var each = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var asked = targets.stream().distinct().map(t -> each.submit(() -> {
                turns.acquire();
                try {
                    if (java.time.Instant.now().isAfter(until)) return new Result(t.installation(), t.processId(), new Outcome(false, null, "Not sent: the ones before took too long. Ask again."));
                    return new Result(t.installation(), t.processId(), operate(who, t.installation(), t.processId(), action));
                }
                catch (ResponseStatusException e) { return new Result(t.installation(), t.processId(), new Outcome(false, e.getStatusCode().value(), e.getReason())); }
                catch (RuntimeException e) { // the console's own fault, after or before sending it
                    log.warn("{} {}/{}", action, t.installation(), t.processId(), e);
                    return new Result(t.installation(), t.processId(), new Outcome(null, null, "The console failed: it may have been done. Look at the process before asking again."));
                } finally { turns.release(); }
            })).toList();
            var all = new ArrayList<Result>();
            for (var one : asked) all.add(one.get());
            return all;
        } catch (InterruptedException | java.util.concurrent.ExecutionException e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** One that is not in the list, or that the caller may not see, does not exist for them. */
    private ProcessStore.Place visible(Authentication who, String installation, String processId) {
        var place = properties.installations().containsKey(installation) && may(who, "view", installation)
            ? store.place(installation, processId) : Optional.<ProcessStore.Place>empty();
        return place.orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No such process"));
    }

    private String reason(Installations.Answer answer) {
        try {
            JsonNode problem = json.readTree(answer.body());
            for (var field : List.of("detail", "message", "title"))
                if (problem.path(field).isString() && !problem.path(field).asString().isBlank()) return problem.path(field).asString();
        } catch (JacksonException | IllegalArgumentException e) { /* not a problem document */ }
        return "Refused with HTTP " + answer.status();
    }

    private static String person(Authentication who) {
        var name = ((JwtAuthenticationToken) who).getToken().getClaimAsString("name");
        return name == null ? null : name.substring(0, Math.min(80, name.length()));
    }

    private static String token(Authentication who) { return ((JwtAuthenticationToken) who).getToken().getTokenValue(); }
}
