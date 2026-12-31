package io.mateu.ecconsole;

import java.time.OffsetDateTime;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Who asked for what: {@code person} is how the token called them, and nothing is decided by it. Written before it is sent: an operation that cannot be recorded is not sent. */
@Repository
public class OperationLog {
    public record Entry(OffsetDateTime askedAt, String subject, String person, String action, Integer answer, String detail) {}

    private final JdbcClient jdbc;

    OperationLog(JdbcClient jdbc) { this.jdbc = jdbc; }

    long asked(String subject, String person, String installation, String processId, String action) {
        return jdbc.sql("INSERT INTO operation (subject, person, installation, process_id, action) VALUES (?, ?, ?, ?, ?) RETURNING id")
            .params(java.util.Arrays.asList(subject, person, installation, processId, action)).query(Long.class).single();
    }

    void answered(long id, Integer status, String detail) {
        jdbc.sql("UPDATE operation SET answered_at = now(), answer = :status, detail = :detail WHERE id = :id")
            .param("status", status, java.sql.Types.INTEGER).param("detail", detail == null ? null : detail.substring(0, Math.min(1000, detail.length())))
            .param("id", id).update();
    }

    List<Entry> of(String installation, String processId) {
        return jdbc.sql("SELECT asked_at, subject, person, action, answer, detail FROM operation WHERE installation = ? AND process_id = ? ORDER BY asked_at DESC LIMIT 200")
            .params(installation, processId).query(Entry.class).list();
    }
}
