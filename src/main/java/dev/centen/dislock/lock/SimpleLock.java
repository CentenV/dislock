package dev.centen.dislock.lock;

/** {@code kind: singleSimple}: locked when {@code status} is true; clients lock and unlock it through the API. */
public record SimpleLock(String key, boolean status, long revision) implements Lock {

    @Override
    public LockKind kind() {
        return LockKind.SINGLE_SIMPLE;
    }

    public SimpleLock withStatus(boolean newStatus, long index) {
        return new SimpleLock(key, newStatus, index);
    }

    @Override
    public SimpleLock withRevision(long index) {
        return new SimpleLock(key, status, index);
    }

}
