package io.mateu.ecconsole.ui;

import io.mateu.core.infra.declarative.orchestrators.crud.Crud;
import io.mateu.ecconsole.Console;
import io.mateu.uidl.annotations.*;
import io.mateu.uidl.data.*;
import io.mateu.uidl.data.Status;
import io.mateu.uidl.interfaces.HttpRequest;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Service;

/** How up to date the list is, installation by installation. */
@Service
@Scope("prototype")
@Title("Installations")
public class InstallationsPage extends Crud<InstallationsPage.Row, InstallationsPage.Row, InstallationsPage.Row, NoFilters, InstallationsPage.Row, String> {
    public record Row(@Label("Installation") String id, @Label("The list is") Status list, @Label("Changes to apply") Long behind,
                      @Label("Last change applied") String last) {}

    final ObjectProvider<Console> console;

    InstallationsPage(ObjectProvider<Console> console) { this.console = console; }

    @Override public ListingData<Row> search(SearchRequest request, HttpRequest http) {
        return ListingData.of(console.getObject().states(Refusals.caller()).stream().map(s -> new Row(s.installation(),
            s.behind() == null ? new Status(StatusType.DANGER, "Not updated: its Kafka does not answer")
                : s.behind() == 0 ? new Status(StatusType.SUCCESS, "Up to date") : new Status(StatusType.WARNING, "Behind"),
            s.behind(), s.since() == null ? "" : Processes.text(java.time.LocalDateTime.ofInstant(s.since(), java.time.ZoneId.systemDefault())))).toList());
    }
    @Override public boolean readOnly() { return true; }
    @Override public boolean canView() { return false; }
    @Override public boolean canEdit() { return false; }
    @Override public boolean canCreate() { return false; }
    @Override public boolean canDelete() { return false; }
    @Override public Row view(String id, HttpRequest http) { return null; }
    @Override public Row edit(String id, HttpRequest http) { return null; }
    @Override public Row creationForm(HttpRequest http) { return null; }
    @Override public String save(HttpRequest http) { throw new UnsupportedOperationException(); }
    @Override public String create(HttpRequest http) { throw new UnsupportedOperationException(); }
    @Override public void deleteAllById(List<String> ids, HttpRequest http) { throw new UnsupportedOperationException(); }
}
