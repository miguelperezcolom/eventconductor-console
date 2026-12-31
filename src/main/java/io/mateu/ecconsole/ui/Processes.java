package io.mateu.ecconsole.ui;

import io.mateu.core.infra.declarative.orchestrators.crud.Crud;
import io.mateu.ecconsole.Console;
import io.mateu.ecconsole.ProcessStore;
import io.mateu.uidl.annotations.*;
import io.mateu.uidl.data.*;
import io.mateu.uidl.data.Status;
import io.mateu.uidl.data.Page;
import io.mateu.uidl.fluent.GridLayout;
import io.mateu.uidl.interfaces.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Service;

/** The processes of every installation the person may see, in one list. */
@Service
@Scope("prototype")
@Title("Processes")
@PageWidth(PageWidthStyle.FULL_WIDTH)
public class Processes extends Crud<Object, Object, Object, Processes.Filters, Processes.Row, String> {
    public enum ProcessStatus { PENDING, RUNNING, PAUSED, COMPLETED, CANCELLED, ERROR, COMPENSATED, COMPENSATION_FAILED }

    public record Row(@Hidden String id, @Label("Installation") String installation, @Label("Business key") String businessKey, @Label("Name") String name,
                      @Label("Status") Status status, @Label("%") int completion, @Label("Shard") String shard, @Label("Created") String created,
                      @Label("Finished") String finished) implements Identifiable {}

    public record Filters(@MainFilter @Label("Installation") @Help("Its name, or part of it") String installation, @MainFilter @Label("Status") Set<ProcessStatus> status,
                          @MainFilter @Label("Definition") String definition, @Label("Created from") LocalDateTime createdFrom,
                          @Label("Created to") LocalDateTime createdTo,
                          @Label("Search attribute") @Help("name=value; several, separated by commas") String attributes) {}

    final ObjectProvider<Console> console;
    final ObjectProvider<ProcessPage> page;

    Processes(ObjectProvider<Console> console, ObjectProvider<ProcessPage> page) { this.console = console; this.page = page; }

    @Override public Class<Filters> filtersClass() { return Filters.class; }
    @Override public Class<Row> rowClass() { return Row.class; }
    @Override public GridLayout gridLayout() { return GridLayout.table; }

    @Override public ListingData<Row> search(SearchRequest request, HttpRequest http) {
        var f = request.filters() instanceof Filters given ? given : http.getComponentState(Filters.class);
        int size = request.pageable() == null || request.pageable().size() < 1 ? 50 : Math.min(request.pageable().size(), ProcessStore.MAX_PAGE);
        int number = request.pageable() == null ? 0 : Math.max(0, request.pageable().page());
        var search = f == null ? new ProcessStore.Search(request.searchText(), null, null, null, null, null, null)
            : new ProcessStore.Search(request.searchText(), blank(f.installation()) ? null : named(f.installation().strip().toLowerCase(Locale.ROOT)),
                f.status() == null ? null : new HashSet<>(f.status().stream().map(Enum::name).toList()), f.definition(), f.createdFrom(), f.createdTo(), attributes(f.attributes()));
        var sorts = request.pageable() == null || request.pageable().sort() == null ? List.<Sort>of() : request.pageable().sort();
        var sort = sorts.isEmpty() ? null : new ProcessStore.Sort(sorts.getFirst().field(), sorts.getFirst().direction() != Direction.descending);
        var found = console.getObject().find(Refusals.caller(), search, sort, number, size);
        return new ListingData<>(new Page<>(request.searchText(), size, number, found.total(), found.rows().stream().map(Processes::row).toList()));
    }

    @ListToolbarButton(rowsSelectedRequired = true) @Label("Pause")
    public Object pause(List<Row> selectedRows) { return ask("pause", selectedRows); }

    @ListToolbarButton(rowsSelectedRequired = true) @Label("Resume")
    public Object resume(List<Row> selectedRows) { return ask("resume", selectedRows); }

    @ListToolbarButton(rowsSelectedRequired = true) @Label("Retry from failure")
    public Object retry(List<Row> selectedRows) { return ask("retry", selectedRows); }

    @ListToolbarButton(rowsSelectedRequired = true, confirmationRequired = true) @Label("Restart from the beginning")
    public Object restart(List<Row> selectedRows) { return ask("restart", selectedRows); }

    @ListToolbarButton(rowsSelectedRequired = true, confirmationRequired = true) @Label("Cancel")
    @Action(confirmationRequired = true, rowsSelectedRequired = true, confirmationTitle = "Cancel processes", confirmationText = "Cancel processes", confirmationDenialText = "Keep running")
    public Object cancel(List<Row> selectedRows) { return ask("cancel", selectedRows); }

    /** The rows come from the browser: only their ids are used, and each one is checked again. */
    private Message ask(String action, List<Row> rows) {
        var targets = rows.stream().map(r -> r.id().split("\\.", 2)).filter(id -> id.length == 2).map(id -> new Console.Target(id[0], id[1])).toList();
        var results = Refusals.told(() -> console.getObject().operate(Refusals.caller(), targets, action));
        var refused = results.stream().filter(r -> Boolean.FALSE.equals(r.outcome().done())).toList();
        var unknown = results.stream().filter(r -> r.outcome().done() == null).toList();
        var text = new StringBuilder("Accepted: " + action + " of " + (results.size() - refused.size() - unknown.size()) + " of " + results.size() + ".");
        if (!refused.isEmpty()) text.append(" Not done: ").append(refused.size()).append(". ").append(reasons(refused));
        if (!unknown.isEmpty()) text.append(" No answer, may be done: ").append(unknown.size()).append(". ").append(reasons(unknown));
        return refused.isEmpty() && unknown.isEmpty() ? Message.success(text.toString()) : Message.error(text.toString());
    }

    /** Each different reason once, the first three. */
    private static String reasons(List<Console.Result> results) {
        return String.join(" ", results.stream().map(r -> r.outcome().detail()).filter(Objects::nonNull).distinct().limit(3).toList());
    }

    /** The installation of that name or, if there is none, those whose name contains it. */
    private Set<String> named(String text) {
        var mine = console.getObject().reach(Refusals.caller(), "view");
        var alike = mine.contains(text) ? Set.of(text) : new TreeSet<>(mine.stream().filter(n -> n.contains(text)).toList());
        return alike.isEmpty() ? Set.of(text) : alike; // none: nothing is found, instead of everything
    }

    private static Row row(ProcessStore.Row p) {
        return new Row(p.installation() + "." + p.processId(), p.installation(), p.businessKey(), p.name() == null ? p.definitionId() : p.name(), badge(p.status()),
            p.completion(), p.shardId(), text(p.created()), text(p.finished()));
    }

    static Status badge(String status) {
        return new Status(switch (status == null ? "" : status) {
            case "COMPLETED" -> StatusType.SUCCESS;
            case "ERROR", "COMPENSATION_FAILED" -> StatusType.DANGER;
            case "PAUSED", "COMPENSATED" -> StatusType.WARNING;
            case "RUNNING", "PENDING" -> StatusType.INFO;
            default -> StatusType.NONE;
        }, status);
    }

    private static Map<String, String> attributes(String text) {
        var all = new TreeMap<String, String>();
        if (!blank(text)) for (var one : text.split(",")) {
            int equals = one.indexOf('=');
            if (equals < 1) throw new io.mateu.uidl.UserFacingException("Search attribute", "Write it as name=value");
            all.put(one.substring(0, equals).strip(), one.substring(equals + 1).strip());
        }
        return all;
    }

    static String text(LocalDateTime moment) { return moment == null ? "" : moment.withNano(0).toString().replace('T', ' '); }
    private static boolean blank(String text) { return text == null || text.isBlank(); }

    @Override public Object view(String id, HttpRequest http) { return page.getObject().load(id); }
    @Override public Object edit(String id, HttpRequest http) { return view(id, http); }
    @Override public boolean readOnly() { return true; }
    @Override public boolean canEdit() { return false; }
    @Override public boolean canCreate() { return false; }
    @Override public boolean canDelete() { return false; }
    @Override public Object creationForm(HttpRequest http) { return null; }
    @Override public String save(HttpRequest http) { throw new UnsupportedOperationException(); }
    @Override public String create(HttpRequest http) { throw new UnsupportedOperationException(); }
    @Override public void deleteAllById(List<String> ids, HttpRequest http) { throw new UnsupportedOperationException(); }
}
