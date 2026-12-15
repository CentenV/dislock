package dev.centen.dislock.raft;

import java.time.Duration;
import java.util.Objects;

/**
 * Timing and sizing parameters of a node.
 *
 * @param heartbeatInterval    how often the leader contacts idle followers
 * @param electionTimeoutMin   lower bound of the randomised election timeout
 * @param electionTimeoutMax   upper bound of the randomised election timeout
 * @param tickInterval         resolution of the election/check-quorum timer
 * @param maxEntriesPerRequest maximum entries carried by one AppendEntries request
 * @param snapshotThreshold    applied entries kept in the log before it is compacted into a snapshot
 * @param preVote              run a pre-vote round before incrementing the term (Raft thesis §9.6)
 * @param checkQuorum          leaders step down when they lose contact with a majority (Raft thesis §6.2)
 */
public record RaftOptions(
        Duration heartbeatInterval,
        Duration electionTimeoutMin,
        Duration electionTimeoutMax,
        Duration tickInterval,
        int maxEntriesPerRequest,
        long snapshotThreshold,
        boolean preVote,
        boolean checkQuorum) {

    public RaftOptions {
        Objects.requireNonNull(heartbeatInterval);
        Objects.requireNonNull(electionTimeoutMin);
        Objects.requireNonNull(electionTimeoutMax);
        Objects.requireNonNull(tickInterval);
        if (heartbeatInterval.isNegative() || heartbeatInterval.isZero()) {
            throw new IllegalArgumentException("heartbeatInterval must be positive");
        }
        if (electionTimeoutMin.compareTo(heartbeatInterval) <= 0) {
            throw new IllegalArgumentException("electionTimeoutMin must be greater than heartbeatInterval");
        }
        if (electionTimeoutMax.compareTo(electionTimeoutMin) < 0) {
            throw new IllegalArgumentException("electionTimeoutMax must not be lower than electionTimeoutMin");
        }
        if (tickInterval.isNegative() || tickInterval.isZero()) {
            throw new IllegalArgumentException("tickInterval must be positive");
        }
        if (maxEntriesPerRequest < 1) {
            throw new IllegalArgumentException("maxEntriesPerRequest must be at least 1");
        }
        if (snapshotThreshold < 1) {
            throw new IllegalArgumentException("snapshotThreshold must be at least 1");
        }
    }

    public static RaftOptions defaults() {
        return new RaftOptions(Duration.ofMillis(100), Duration.ofSeconds(1), Duration.ofSeconds(2),
                Duration.ofMillis(10), 256, 1000, true, true);
    }
}
