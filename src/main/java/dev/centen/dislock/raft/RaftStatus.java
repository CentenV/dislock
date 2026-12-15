package dev.centen.dislock.raft;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/** Point-in-time view of a node, served at {@code GET /raft/status}. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record RaftStatus(
        String nodeId,
        Role role,
        long term,
        String leaderId,
        String leaderUrl,
        String votedFor,
        long commitIndex,
        long lastApplied,
        long lastLogIndex,
        long lastLogTerm,
        long snapshotIndex,
        List<PeerStatus> peers) {

    /** Another member; the replication fields are only known while this node leads. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record PeerStatus(String id, String url, Long nextIndex, Long matchIndex, Long millisSinceLastResponse) {
    }
}
