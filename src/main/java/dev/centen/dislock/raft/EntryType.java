package dev.centen.dislock.raft;

/** Kind of a log entry. */
public enum EntryType {
    /** Appended by every new leader so that entries of earlier terms get committed (Raft §5.4.2, §8). */
    NOOP,
    /** A command for the replicated state machine. */
    COMMAND
}
