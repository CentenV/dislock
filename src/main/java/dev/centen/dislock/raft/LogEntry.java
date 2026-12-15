package dev.centen.dislock.raft;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.Map;
import java.util.Objects;
import tools.jackson.databind.JsonNode;

/**
 * One entry of the replicated log.
 *
 * @param term    term in which the leader created the entry
 * @param index   position in the log (1-based)
 * @param type    no-op or command
 * @param command the state machine command, opaque to Raft ({@code null} for no-ops)
 * @param trace   W3C trace context of the request that proposed the entry, so that followers can attach
 *                their replication/apply spans to the original request's trace ({@code null} if not traced)
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record LogEntry(long term, long index, EntryType type, JsonNode command, Map<String, String> trace) {

    public LogEntry {
        Objects.requireNonNull(type, "type");
        if (term < 1 || index < 1) {
            throw new IllegalArgumentException("term and index must be positive: term=" + term + ", index=" + index);
        }
        trace = trace == null || trace.isEmpty() ? null : Map.copyOf(trace);
    }

    public static LogEntry noop(long term, long index) {
        return new LogEntry(term, index, EntryType.NOOP, null, null);
    }
}
