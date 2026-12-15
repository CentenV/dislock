package dev.centen.dislock.raft;

/** Base class of the errors Raft reports to callers. */
public class RaftException extends RuntimeException {

    public RaftException(String message) {
        super(message);
    }

    public RaftException(String message, Throwable cause) {
        super(message, cause);
    }
}
