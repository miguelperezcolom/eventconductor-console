package io.mateu.ecconsole;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/** The list: written from the events, read by the searches. */
@Repository
public class ProcessStore {
    public static final int MAX_PAGE = 200;

    public record Row(String installation, String processId, String businessKey, String name, String definitionId, int definitionVersion,
                      String status, int completion, String shardId, LocalDateTime created, LocalDateTime started, LocalDateTime finished) {}

    /** What to look for; null or empty: any. {@code text} is the start of a business key, or part of a name. */
    public record Search(String text, Set<String> installations, Set<String> statuses, String definitionId,
                         LocalDateTime from, LocalDateTime to, Map<String, String> attributes) {}

    /** @param total how many there are, counted up to {@link #MAX_COUNT}: counting millions would be slower than the search */
    public record Page(List<Row> rows, long total) {}

    /** @param column of {@link #SORTABLE}; anything else sorts by the newest */
    public record Sort(String column, boolean ascending) {}

    static final int MAX_COUNT = 10_000;
    static final Map<String, String> SORTABLE = Map.of("installation", "p.installation", "businessKey", "p.business_key", "name", "p.name",
        "status", "p.status", "completion", "p.completion", "shard", "p.shard_id", "created", "p.created", "finished", "p.finished");

    private final JdbcClient jdbc;

    ProcessStore(JdbcClient jdbc) { this.jdbc = jdbc; }

    /** Applies the changes in order; one that is not newer than what the row holds changes nothing. */
    @Transactional
    public void apply(String installation, List<StatusChange> changes) {
        for (var e : changes) {
            int written = jdbc.sql("""
                INSERT INTO process AS p (installation, process_id, business_key, name, definition_id, definition_version, status,
                    completion, shard_id, created, started, finished, occurred_at)
                VALUES (:installation, :id, :key, :name, :definition, :version, :status, :completion, :shard, :created, :started, :finished, :at)
                ON CONFLICT (installation, process_id) DO UPDATE SET business_key = excluded.business_key,
                    name = coalesce(excluded.name, p.name), definition_id = excluded.definition_id,
                    definition_version = excluded.definition_version, status = excluded.status, completion = excluded.completion,
                    shard_id = excluded.shard_id, created = excluded.created, started = excluded.started,
                    finished = excluded.finished, occurred_at = excluded.occurred_at
                WHERE p.occurred_at < excluded.occurred_at""")
                .param("installation", installation).param("id", e.processId()).param("key", e.businessKey()).param("name", e.name())
                .param("definition", e.workflowDefinitionId()).param("version", e.workflowDefinitionVersion()).param("status", e.status())
                .param("completion", e.completionPercentage()).param("shard", e.shardId()).param("created", at(e.created()), java.sql.Types.TIMESTAMP)
                .param("started", at(e.started()), java.sql.Types.TIMESTAMP).param("finished", at(e.finished()), java.sql.Types.TIMESTAMP)
                .param("at", at(e.occurredAt())).update();
            if (written == 1 && e.searchAttributes() != null) attributes(installation, e); // null: the event says nothing about them
        }
    }

    private void attributes(String installation, StatusChange e) {
        jdbc.sql("DELETE FROM process_attribute WHERE installation = ? AND process_id = ?").params(installation, e.processId()).update();
        for (var a : e.searchAttributes())
            jdbc.sql("INSERT INTO process_attribute VALUES (:i, :p, :name, :text, :number, :date)")
                .param("i", installation).param("p", e.processId()).param("name", a.name()).param("text", a.keyword())
                .param("number", a.number(), java.sql.Types.DOUBLE).param("date", at(a.date()), java.sql.Types.TIMESTAMP).update();
    }

    /**
     * @param reach the installations the caller may see: always applied, whatever is asked for
     */
    public Page find(Search search, Set<String> reach, Sort sort, int page, int size) {
        var where = new ArrayList<String>();
        var params = new HashMap<String, Object>();
        var installations = new TreeSet<>(reach);
        if (search.installations() != null && !search.installations().isEmpty()) installations.retainAll(search.installations());
        if (installations.isEmpty()) return new Page(List.of(), 0);
        where.add("p.installation IN (:installations)");
        params.put("installations", installations);
        if (search.text() != null && !search.text().isBlank()) {
            var text = search.text().strip().toLowerCase(Locale.ROOT).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
            where.add("(lower(p.business_key) LIKE :start OR lower(p.name) LIKE :part OR p.process_id = :exact)");
            params.put("start", text + "%");
            params.put("part", "%" + text + "%");
            params.put("exact", search.text().strip());
        }
        if (search.statuses() != null && !search.statuses().isEmpty()) {
            where.add("p.status IN (:statuses)");
            params.put("statuses", search.statuses());
        }
        if (search.definitionId() != null && !search.definitionId().isBlank()) {
            where.add("p.definition_id = :definition");
            params.put("definition", search.definitionId());
        }
        if (search.from() != null) { where.add("p.created >= :from"); params.put("from", at(search.from())); }
        if (search.to() != null) { where.add("p.created <= :to"); params.put("to", at(search.to())); }
        int n = 0;
        for (var a : (search.attributes() == null ? Map.<String, String>of() : search.attributes()).entrySet()) {
            n++;
            var number = number(a.getValue());
            where.add("EXISTS (SELECT 1 FROM process_attribute a WHERE a.installation = p.installation AND a.process_id = p.process_id"
                + " AND a.name = :an" + n + " AND (a.text_value = :av" + n + (number == null ? "" : " OR a.number_value = :ad" + n) + "))");
            params.put("an" + n, a.getKey());
            params.put("av" + n, a.getValue());
            if (number != null) params.put("ad" + n, number);
        }
        size = Math.clamp(size, 1, MAX_PAGE);
        params.put("limit", size);
        params.put("offset", (long) Math.max(page, 0) * size);
        var from = " FROM process p WHERE " + String.join(" AND ", where);
        var column = sort == null || sort.column() == null ? null : SORTABLE.get(sort.column());
        var order = column == null ? "p.created DESC NULLS LAST" : column + (sort.ascending() ? " ASC" : " DESC") + " NULLS LAST";
        var rows = jdbc.sql("SELECT installation, process_id, business_key, name, definition_id, definition_version, status, completion,"
                + " shard_id, created, started, finished" + from
                + " ORDER BY " + order + ", p.installation, p.process_id LIMIT :limit OFFSET :offset")
            .params(params).query(Row.class).list();
        params.put("most", MAX_COUNT);
        return new Page(rows, jdbc.sql("SELECT count(*) FROM (SELECT 1" + from + " LIMIT :most) found").params(params).query(Long.class).single());
    }

    /** Where a process is; {@code shard} is null when its installation has none. */
    public record Place(String installation, String processId, String shard) {}

    Optional<Place> place(String installation, String processId) {
        return jdbc.sql("SELECT installation, process_id, shard_id AS shard FROM process WHERE installation = ? AND process_id = ?")
            .params(installation, processId).query(Place.class).optional();
    }

    /**
     * Removes some of the processes that ended before a moment. One in error is not one of them: it waits for somebody.
     * @return how many
     */
    int forgetEnded(LocalDateTime before, int most) {
        return jdbc.sql("""
            DELETE FROM process WHERE (installation, process_id) IN (SELECT installation, process_id FROM process
                WHERE finished < :before AND status IN ('COMPLETED', 'CANCELLED', 'COMPENSATED') LIMIT :most)
              AND finished < :before AND status IN ('COMPLETED', 'CANCELLED', 'COMPENSATED')""") // again: it may have been restarted meanwhile
            .param("before", at(before)).param("most", most).update();
    }

    private static Double number(String text) {
        try { return Double.valueOf(text); } catch (NumberFormatException e) { return null; }
    }

    private static Timestamp at(LocalDateTime moment) { return moment == null ? null : Timestamp.valueOf(moment); }
}
