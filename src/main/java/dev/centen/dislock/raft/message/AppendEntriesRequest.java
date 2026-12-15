package dev.centen.dislock.raft.message;

import dev.centen.dislock.raft.LogEntry;
import java.util.List;

/**
 * AppendEntries (Raft §5.3), sent as {@code POST /raft/entries}. An empty {@code entries} list is a heartbeat.
 */
public record AppendEntriesRequest(
        long term,
        String leaderId,
        long prevLogIndex,
        long prevLogTerm,
        List<LogEntry> entries,
        long leaderCommit) {

    public AppendEntriesRequest {
        entries = entries == null ? List.of() : List.copyOf(entries);
    }
}
