package dev.centen.dislock.lock;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Result of applying a command. Computed identically on every replica; the leader hands its copy to the client, and
 * results of requests carrying an idempotency key are kept (and replicated) so retries get the same answer.
 *
 * @param lock   the lock after the command (before, for deletes; current state, for rejections)
 * @param holder the holder that joined a pool, for pool acquisitions
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record LockResult(Outcome outcome, LockError error, String message, Lock lock, String holder) {

    public enum Outcome { OK, CREATED, DELETED, REJECTED }

    /** The copy kept for retries. Without pool holders: 10,000 holder lists made snapshots too big to send. */
    LockResult forReplay() {
        return lock instanceof PoolLock pool
                ? new LockResult(outcome, error, message, pool.withoutHolders(), holder)
                : this;
    }

    public static LockResult ok(Lock lock) {
        return new LockResult(Outcome.OK, null, null, lock, null);
    }

    public static LockResult created(Lock lock) {
        return new LockResult(Outcome.CREATED, null, null, lock, null);
    }

    public static LockResult joined(PoolLock lock, String holder, boolean created) {
        return new LockResult(created ? Outcome.CREATED : Outcome.OK, null, null, lock, holder);
    }

    public static LockResult deleted(Lock lock) {
        return new LockResult(Outcome.DELETED, null, null, lock, null);
    }

    public static LockResult rejected(LockError error, String message, Lock current) {
        return new LockResult(Outcome.REJECTED, error, message, current, null);
    }

    public boolean succeeded() {
        return outcome != Outcome.REJECTED;
    }
}
