package dev.centen.dislock.lock;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.ArrayList;
import java.util.List;

/**
 * {@code kind: pool}: held by every holder (a UUID) listed in {@code pool}, in acquisition order. With a
 * {@code capacity} it is a counting semaphore; without one any number of holders may join.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record PoolLock(String key, List<String> pool, Integer capacity, long revision) implements Lock {

    public PoolLock {
        // null only in remembered results, see withoutHolders()
        pool = pool == null ? null : List.copyOf(pool);
    }

    @Override
    public LockKind kind() {
        return LockKind.POOL;
    }

    public boolean full() {
        return capacity != null && pool.size() >= capacity;
    }

    public PoolLock withHolder(String holder, long index) {
        List<String> updated = new ArrayList<>(pool);
        updated.add(holder);
        return new PoolLock(key, updated, capacity, index);
    }

    public PoolLock withoutHolder(String holder, long index) {
        List<String> updated = new ArrayList<>(pool);
        updated.remove(holder);
        return new PoolLock(key, updated, capacity, index);
    }

    public PoolLock withoutHolders() {
        return new PoolLock(key, null, capacity, revision);
    }

    @Override
    public PoolLock withRevision(long index) {
        return new PoolLock(key, pool, capacity, index);
    }
}
