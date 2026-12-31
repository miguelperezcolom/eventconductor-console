package io.mateu.ecconsole;

import java.time.LocalDateTime;
import java.util.*;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.*;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api")
public class ConsoleApi {
    private final Console console;

    ConsoleApi(Console console) { this.console = console; }

    @GetMapping("/installations")
    List<Projection.State> installations(Authentication who) { return console.states(who); }

    /** {@code attribute=name:value}, as many as needed. */
    @GetMapping("/processes")
    ProcessStore.Page find(Authentication who, @RequestParam(required = false) String text, @RequestParam(required = false) Set<String> installation,
                           @RequestParam(required = false) Set<String> status, @RequestParam(required = false) String definition,
                           @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime from,
                           @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime to,
                           @RequestParam(required = false) List<String> attribute,
                           @RequestParam(required = false) String sort, @RequestParam(defaultValue = "false") boolean ascending,
                           @RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "50") int size) {
        return console.find(who, new ProcessStore.Search(text, installation, status, definition, from, to, attributes(attribute)), new ProcessStore.Sort(sort, ascending), page, size);
    }

    @GetMapping({"/installations/{installation}/processes/{id}", "/installations/{installation}/processes/{id}/{part:steps|logs}"})
    ResponseEntity<String> read(Authentication who, @PathVariable String installation, @PathVariable String id, @PathVariable(required = false) String part) {
        var answer = console.read(who, installation, id, part == null ? "" : part);
        return answer.status() == null
            ? ResponseEntity.status(HttpStatus.BAD_GATEWAY).contentType(MediaType.APPLICATION_PROBLEM_JSON).body("{\"status\":502,\"detail\":\"" + installation + " does not answer\"}")
            : ResponseEntity.status(answer.status()).contentType(answer.ok() ? MediaType.APPLICATION_JSON : MediaType.APPLICATION_PROBLEM_JSON).body(answer.body());
    }

    @GetMapping("/installations/{installation}/processes/{id}/operations")
    List<OperationLog.Entry> history(Authentication who, @PathVariable String installation, @PathVariable String id) { return console.history(who, installation, id); }

    @PostMapping("/installations/{installation}/processes/{id}/{action:cancel|pause|resume|retry|restart}")
    ResponseEntity<Console.Outcome> operate(Authentication who, @PathVariable String installation, @PathVariable String id, @PathVariable String action) {
        var outcome = console.operate(who, installation, id, action);
        return ResponseEntity.status(outcome.status() == null ? 502 : outcome.status()).body(outcome);
    }

    /** The same operation on several. 200 says that each one has its answer, not that they were done. */
    @PostMapping("/operations/{action:cancel|pause|resume|retry|restart}")
    List<Console.Result> operate(Authentication who, @PathVariable String action, @RequestBody List<Console.Target> processes) {
        if (processes.stream().anyMatch(p -> p == null || p.installation() == null || p.processId() == null))
            throw new org.springframework.web.server.ResponseStatusException(HttpStatus.BAD_REQUEST, "Each one needs its installation and its processId");
        return console.operate(who, processes, action);
    }

    private static Map<String, String> attributes(List<String> asked) {
        var all = new TreeMap<String, String>();
        for (var one : asked == null ? List.<String>of() : asked) {
            int colon = one.indexOf(':');
            if (colon < 1) throw new org.springframework.web.server.ResponseStatusException(HttpStatus.BAD_REQUEST, "attribute is name:value");
            all.put(one.substring(0, colon), one.substring(colon + 1));
        }
        return all;
    }
}
