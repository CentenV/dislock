package dev.centen.dislock.raft.message;

/**
 * Answer to an {@link AppendEntriesRequest}. When the consistency check fails, {@code conflictTerm} is the term of
 * the follower's entry at {@code prevLogIndex} (0 if the follower's log is too short) and {@code conflictIndex} the
 * first index the follower holds for that term (or its log length + 1), letting the leader skip a whole term per
 * round trip instead of one entry (Raft §5.3, last paragraphs).
 */
public record AppendEntriesResponse(long term, boolean success, long conflictIndex, long conflictTerm) {

    public static AppendEntriesResponse accepted(long term) {
        return new AppendEntriesResponse(term, true, 0, 0);
    }

    public static AppendEntriesResponse rejected(long term) {
        return new AppendEntriesResponse(term, false, 0, 0);
    }

    public static AppendEntriesResponse conflict(long term, long conflictIndex, long conflictTerm) {
        return new AppendEntriesResponse(term, false, conflictIndex, conflictTerm);
    }
}
