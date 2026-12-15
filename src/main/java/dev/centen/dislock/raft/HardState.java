package dev.centen.dislock.raft;

/** The persistent part of a server's state besides the log: {@code currentTerm} and {@code votedFor}. */
public record HardState(long term, String votedFor) {

    public static final HardState INITIAL = new HardState(0, null);
}
