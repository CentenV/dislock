package dev.centen.dislock.raft;

import tools.jackson.databind.JsonNode;

/**
 * A state machine snapshot replacing every log entry up to and including {@code lastIncludedIndex} (Raft §7).
 */
public record Snapshot(long lastIncludedIndex, long lastIncludedTerm, JsonNode data) {

    public Snapshot {
        if (lastIncludedIndex < 1 || lastIncludedTerm < 1) {
            throw new IllegalArgumentException("snapshot must cover at least one entry");
        }
    }
}
