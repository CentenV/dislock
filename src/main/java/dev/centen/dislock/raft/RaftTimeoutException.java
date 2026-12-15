package dev.centen.dislock.raft;

/**
 * Raft could not complete an operation in time. For a proposed command the outcome is unknown: it may still be
 * committed later. Retry with the same idempotency key to stay safe.
 */
public class RaftTimeoutException extends RaftException {

    public RaftTimeoutException(String message) {
        super(message);
    }
}
