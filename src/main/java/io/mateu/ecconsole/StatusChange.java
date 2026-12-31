package io.mateu.ecconsole;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.LocalDateTime;
import java.util.List;

/**
 * An engine's {@code ProcessStatusChanged}, with only what the list needs. Unknown fields are ignored, so that
 * installations of different versions can be read at the same time.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record StatusChange(String type, String processId, String businessKey, String name, String workflowDefinitionId,
                           int workflowDefinitionVersion, String status, int completionPercentage, LocalDateTime created,
                           LocalDateTime started, LocalDateTime finished, LocalDateTime occurredAt, String shardId,
                           List<Attribute> searchAttributes) {
    static final String TYPE = "process-status-changed";

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Attribute(String name, String keyword, Double number, LocalDateTime date) {}

    boolean usable() { return TYPE.equals(type) && processId != null && occurredAt != null; }
}
