package io.mateu.ecconsole.ui;

import io.mateu.ecconsole.Console;
import io.mateu.uidl.annotations.*;
import io.mateu.uidl.annotations.Tab;
import io.mateu.uidl.data.*;
import io.mateu.uidl.data.Status;
import io.mateu.uidl.interfaces.*;
import java.util.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** A process as its installation has it now, not as the list says. */
@Service
@Scope("prototype")
@ReadOnly
@PageWidth(PageWidthStyle.FULL_WIDTH)
public class ProcessPage implements VisibilitySupplier, TitleSupplier {
    public record Step(@Label("Step") String step, @Label("Status") Status status, @Label("Attempts") int attempts, @Label("Started") String started, @Label("Finished") String finished) {}
    public record Line(@Label("When") String when, @Label("Message") String message) {}
    public record Operation(@Label("When") String when, @Label("Who") String who, @Label("What") String what, @Label("Answer") String answer) {}

    @Hidden final ObjectProvider<Console> console;
    @Hidden final ObjectProvider<JsonMapper> json;

    ProcessPage(ObjectProvider<Console> console, ObjectProvider<JsonMapper> json) { this.console = console; this.json = json; }

    @Hidden String id;
    @Label("Installation") String installation;
    @Label("Process id") String processId;
    @Label("Business key") String businessKey;
    @Label("Name") String name;
    @Label("Definition") String definition;
    @Label("Status") Status status;
    @Label("Created") String created;
    @Label("Finished") String finished;
    @Hidden String state;
    @Hidden String allowed = "";
    @Tab("Steps") @Label("") List<Step> steps;
    @Tab("Log") @Label("") List<Line> log;
    @Tab("Operations from this console") @Label("") List<Operation> operations;

    ProcessPage load(String id) {
        int dot = id.indexOf('.');
        if (dot < 1) throw new io.mateu.uidl.UserFacingException("Not found", "No such process");
        this.id = id;
        installation = id.substring(0, dot);
        processId = id.substring(dot + 1);
        var who = Refusals.caller();
        var console = this.console.getObject();
        operations = Refusals.told(() -> console.history(who, installation, processId)).stream()
            .map(o -> new Operation(Processes.text(o.askedAt().atZoneSameInstant(java.time.ZoneId.systemDefault()).toLocalDateTime()), o.person() == null ? o.subject() : o.person() + " (" + o.subject() + ")", o.action(), o.detail() == null ? "No answer noted" : o.detail())).toList();
        var process = read("");
        if (process == null) {
            state = "";
            status = new Status(StatusType.DANGER, installation + " does not answer: its state is not known");
            steps = List.of(); log = List.of();
            return this;
        }
        businessKey = text(process, "businessKey"); name = text(process, "name");
        definition = text(process, "definitionId") + " v" + process.path("definitionVersion").asInt(0);
        state = text(process, "status"); status = Processes.badge(state);
        created = moment(process, "created"); finished = moment(process, "finished");
        allowed = String.join(",", Console.ACTIONS.stream().filter(a -> console.reach(who, a).contains(installation)).sorted().toList());
        steps = list("steps").stream().map(s -> new Step(text(s, "stepId"), Processes.badge(text(s, "status")), s.path("attemptCount").asInt(0), moment(s, "startedAt"), moment(s, "finishedAt"))).toList();
        log = list("logs").stream().map(l -> new Line(moment(l, "timestamp"), text(l, "message"))).toList();
        return this;
    }

    /** What the installation answers; null when it does not. */
    private JsonNode read(String part) {
        var answer = Refusals.told(() -> console.getObject().read(Refusals.caller(), installation, processId, part));
        if (answer.status() == null) return null;
        if (answer.status() != 200) throw new io.mateu.uidl.UserFacingException(installation + " refused it", "It answered HTTP " + answer.status() + (answer.status() == 404 ? ": it no longer has this process." : "."));
        return json.getObject().readTree(answer.body());
    }
    private List<JsonNode> list(String part) {
        var all = read(part);
        return all == null || !all.isArray() ? List.of() : all.valueStream().toList();
    }
    private static String moment(JsonNode node, String field) { return text(node, field).replace('T', ' ').replaceFirst("\\.\\d+", ""); }
    @Override public String title() { return businessKey == null || businessKey.isBlank() ? "Process" : businessKey; }
    private static String text(JsonNode node, String field) { return node.path(field).isValueNode() && !node.path(field).isNull() ? node.path(field).asString() : ""; }

    @Toolbar(order = 10, buttonStyle = ButtonStyle.secondary, buttonColor = ButtonColor.error) @Label("Cancel process")
    @Action(confirmationRequired = true, confirmationMessage = "The process stops where it is and its live steps are cancelled.", confirmationDenialText = "Keep running")
    public Object cancel() { return ask("cancel"); }

    @Toolbar(order = 20, buttonStyle = ButtonStyle.secondary) @Label("Pause") @Action
    public Object pause() { return ask("pause"); }

    @Toolbar(order = 30, buttonStyle = ButtonStyle.secondary) @Label("Resume") @Action
    public Object resume() { return ask("resume"); }

    @Toolbar(order = 40, buttonStyle = ButtonStyle.secondary) @Label("Retry from failure") @Action
    public Object retry() { return ask("retry"); }

    @Toolbar(order = 50, buttonStyle = ButtonStyle.secondary) @Label("Restart from the beginning")
    @Action(confirmationRequired = true, confirmationMessage = "Every step runs again, including the ones that already succeeded. Continue?")
    public Object restart() { return ask("restart"); }

    @Toolbar(order = 60, buttonStyle = ButtonStyle.tertiary) @Label("Refresh") @Action
    public Object refresh() { return load(id); }

    private Object ask(String action) {
        int dot = id.indexOf('.');
        var outcome = Refusals.told(() -> console.getObject().operate(Refusals.caller(), id.substring(0, dot), id.substring(dot + 1), action));
        if (!Boolean.TRUE.equals(outcome.done()))
            throw new io.mateu.uidl.UserFacingException(outcome.done() == null ? "No answer" : "Not done", outcome.detail());
        // accepted is not done yet: a moment for its installation to do it, so that the page does not show the state of before
        var before = state;
        load(id);
        for (int i = 0; i < 8 && Objects.equals(before, state); i++) {
            try { Thread.sleep(250); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
            load(id);
        }
        return this;
    }

    /** Only what the person may do and the state allows; the installation checks both again. */
    @Override public boolean isHidden(String member, HttpRequest http) {
        if (member == null || !Console.ACTIONS.contains(member)) return false;
        return !List.of(allowed.split(",")).contains(member) || !switch (member) {
            case "pause" -> Set.of("PENDING", "RUNNING").contains(state);
            case "resume" -> "PAUSED".equals(state);
            case "cancel" -> Set.of("PENDING", "RUNNING", "PAUSED").contains(state);
            default -> Set.of("ERROR", "CANCELLED").contains(state);
        };
    }
}
