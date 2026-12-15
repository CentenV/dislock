package dev.centen.dislock.raft;

import tools.jackson.databind.JsonNode;

/**
 * The replicated state machine driven by the committed log.
 *
 * <p>All methods are called from the node's single applier thread. {@link #apply} must be deterministic: it may only
 * depend on the current state and the command (never on clocks, randomness or the local node), otherwise replicas
 * diverge.
 */
public interface StateMachine {

    /**
     * Applies a committed command.
     *
     * @param index the log index of the command, unique and increasing; usable as a revision or fencing token
     * @return the result handed to the client that proposed the command (only used on the leader)
     */
    Object apply(long index, JsonNode command);

    /** Captures the complete current state. */
    JsonNode snapshot();

    /** Replaces the complete current state with a snapshot produced by {@link #snapshot()}. */
    void restore(JsonNode snapshot);
}
