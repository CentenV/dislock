package dev.centen.dislock.raft.message;

import tools.jackson.databind.JsonNode;

/**
 * InstallSnapshot (Raft §7), sent as {@code PUT /raft/snapshot} to followers whose next entry was already compacted
 * away on the leader. Lock state is small, so the snapshot travels in one request instead of chunks.
 */
public record InstallSnapshotRequest(
        long term,
        String leaderId,
        long lastIncludedIndex,
        long lastIncludedTerm,
        JsonNode data) {
}
