package dev.centen.dislock.lock;

/** Why the store rejected a command. */
public enum LockError {
    NOT_FOUND,
    LOCK_EXISTS,
    ALREADY_LOCKED,
    NOT_LOCKED,
    POOL_EXHAUSTED,
    NOT_A_HOLDER,
    WRONG_KIND,
    PRECONDITION_FAILED,
    IDEMPOTENCY_KEY_REUSED,
    INVALID_COMMAND
}
