package dev.centen.dislock.lock;

import dev.centen.dislock.raft.StateMachine;
import jakarta.inject.Singleton;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import org.jboss.logging.Logger;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;

/**
 * The lock store: the state machine Raft replicates.
 *
 * <p>Holds the locks by key, plus the results of the most recent requests that carried an idempotency key. A client
 * retrying after a timeout or a leader change therefore gets the original answer instead of, say, ALREADY_LOCKED for
 * the lock it acquired itself. That cache is part of the replicated state (and of snapshots) so a new leader knows it
 * too. Its bound is a constant: replicas must evict identically.
 *
 * <p>Writes come only from Raft's applier thread; reads come from request threads. All access is synchronized.
 */
@Singleton
public class LockStateMachine implements StateMachine {

    private static final Logger LOG = Logger.getLogger(LockStateMachine.class);

    /** Idempotency keys remembered (oldest evicted first). Must be identical on all nodes. */
    static final int MAX_REMEMBERED_REQUESTS = 10_000;

    private final TreeMap<String, Lock> locks = new TreeMap<>();
    private final LinkedHashMap<String, Remembered> requests = new LinkedHashMap<>();

    /** Serialised form of the state. */
    record SnapshotData(List<Lock> locks, List<Remembered> requests) {
    }

    /** A remembered request: its key, fingerprint and the result it produced. */
    record Remembered(String key, String fingerprint, LockResult result) {
    }

    // ============================================================================================ reads

    public synchronized Optional<Lock> get(String key) {
        return Optional.ofNullable(locks.get(key));
    }

    public synchronized List<Lock> list() {
        return List.copyOf(locks.values());
    }

    // ============================================================================================ StateMachine

    @Override
    public synchronized Object apply(long index, JsonNode json) {
        LockCommand command;
        try {
            command = LockJson.INTERNAL.treeToValue(json, LockCommand.class);
        } catch (JacksonException e) {
            LOG.errorf("unreadable command at index %d: %s", index, e.getOriginalMessage());
            return LockResult.rejected(LockError.INVALID_COMMAND, "unreadable command: " + e.getOriginalMessage(), null);
        }
        return applyCommand(index, command);
    }

    synchronized LockResult applyCommand(long index, LockCommand command) {
        LockCommand.Request request = command.request();
        String key = request == null ? null : request.idempotencyKey();
        if (key != null) {
            Remembered seen = requests.get(key);
            if (seen != null) {
                return Objects.equals(seen.fingerprint(), request.fingerprint())
                        ? seen.result()
                        : LockResult.rejected(LockError.IDEMPOTENCY_KEY_REUSED,
                        "Idempotency-Key '" + key + "' was already used for a different request", null);
            }
        }
        LockResult result = execute(index, command);
        if (key != null) {
            requests.put(key, new Remembered(key, request.fingerprint(), result.forReplay()));
            Iterator<String> oldest = requests.keySet().iterator();
            while (requests.size() > MAX_REMEMBERED_REQUESTS) {
                oldest.next();
                oldest.remove();
            }
        }
        return result;
    }

    @Override
    public synchronized JsonNode snapshot() {
        return LockJson.INTERNAL.valueToTree(new SnapshotData(List.copyOf(locks.values()), List.copyOf(requests.values())));
    }

    @Override
    public synchronized void restore(JsonNode snapshot) {
        SnapshotData data = LockJson.INTERNAL.treeToValue(snapshot, SnapshotData.class);
        locks.clear();
        requests.clear();
        for (Lock lock : data.locks()) {
            locks.put(lock.key(), lock);
        }
        for (Remembered r : data.requests()) {
            requests.put(r.key(), r);
        }
    }

    // ============================================================================================ commands

    private LockResult execute(long index, LockCommand command) {
        return switch (command) {
            case LockCommand.Put put -> put(index, put);
            case LockCommand.Delete delete -> delete(delete);
            case LockCommand.Acquire acquire -> setStatus(index, acquire.key(), true, null);
            case LockCommand.Release release -> setStatus(index, release.key(), false, release.expectedRevision());
            case LockCommand.Join join -> join(index, join);
            case LockCommand.Leave leave -> leave(index, leave);
        };
    }

    private LockResult put(long index, LockCommand.Put put) {
        String key = put.lock().key();
        Lock existing = locks.get(key);
        if (put.createOnly() && existing != null) {
            return LockResult.rejected(LockError.LOCK_EXISTS, "lock " + key + " already exists", existing);
        }
        if (put.expectExists() != null && put.expectExists() != (existing != null)) {
            return LockResult.rejected(LockError.PRECONDITION_FAILED, existing == null
                    ? "lock " + key + " does not exist" : "lock " + key + " already exists", existing);
        }
        if (put.expectedRevision() != null && (existing == null || existing.revision() != put.expectedRevision())) {
            return LockResult.rejected(LockError.PRECONDITION_FAILED, "lock " + key + " is not at revision "
                    + put.expectedRevision(), existing);
        }
        Lock defined = put.lock().withRevision(index);
        locks.put(key, defined);
        return existing == null ? LockResult.created(defined) : LockResult.ok(defined);
    }

    private LockResult delete(LockCommand.Delete delete) {
        Lock existing = locks.get(delete.key());
        if (existing == null) {
            return notFound(delete.key());
        }
        if (delete.expectedRevision() != null && existing.revision() != delete.expectedRevision()) {
            return LockResult.rejected(LockError.PRECONDITION_FAILED, "lock " + delete.key() + " is not at revision "
                    + delete.expectedRevision(), existing);
        }
        locks.remove(delete.key());
        return LockResult.deleted(existing);
    }

    private LockResult setStatus(long index, String key, boolean locked, Long expectedRevision) {
        Lock existing = locks.get(key);
        if (existing == null) {
            return notFound(key);
        }
        if (!(existing instanceof SimpleLock lock)) {
            return wrongKind(existing, locked ? "lock" : "unlock");
        }
        if (expectedRevision != null && lock.revision() != expectedRevision) {
            return LockResult.rejected(LockError.PRECONDITION_FAILED, "lock " + key + " is not at revision "
                    + expectedRevision, lock);
        }
        if (lock.status() == locked) {
            return LockResult.rejected(locked ? LockError.ALREADY_LOCKED : LockError.NOT_LOCKED,
                    "lock " + key + (locked ? " is already locked" : " is not locked"), lock);
        }
        SimpleLock updated = lock.withStatus(locked, index);
        locks.put(key, updated);
        return LockResult.ok(updated);
    }

    private LockResult join(long index, LockCommand.Join join) {
        Lock existing = locks.get(join.key());
        if (existing == null) {
            return notFound(join.key());
        }
        if (!(existing instanceof PoolLock pool)) {
            return wrongKind(existing, "join the pool of");
        }
        if (pool.pool().contains(join.holder())) {
            return LockResult.joined(pool, join.holder(), false);
        }
        if (pool.full()) {
            return LockResult.rejected(LockError.POOL_EXHAUSTED, "pool " + join.key() + " is full ("
                    + pool.capacity() + " holders)", pool);
        }
        PoolLock updated = pool.withHolder(join.holder(), index);
        locks.put(join.key(), updated);
        return LockResult.joined(updated, join.holder(), true);
    }

    private LockResult leave(long index, LockCommand.Leave leave) {
        Lock existing = locks.get(leave.key());
        if (existing == null) {
            return notFound(leave.key());
        }
        if (!(existing instanceof PoolLock pool)) {
            return wrongKind(existing, "leave the pool of");
        }
        if (!pool.pool().contains(leave.holder())) {
            return LockResult.rejected(LockError.NOT_A_HOLDER, leave.holder() + " does not hold " + leave.key(), pool);
        }
        PoolLock updated = pool.withoutHolder(leave.holder(), index);
        locks.put(leave.key(), updated);
        return LockResult.ok(updated);
    }

    private static LockResult notFound(String key) {
        return LockResult.rejected(LockError.NOT_FOUND, "lock " + key + " does not exist", null);
    }

    private static LockResult wrongKind(Lock lock, String action) {
        return LockResult.rejected(LockError.WRONG_KIND, "cannot " + action + " " + lock.key() + ": it is a "
                + lock.kind().wireName() + " lock", lock);
    }

    /** For tests and diagnostics. */
    synchronized Map<String, Remembered> rememberedRequests() {
        return Map.copyOf(requests);
    }
}
