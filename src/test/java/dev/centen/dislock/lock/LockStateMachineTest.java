package dev.centen.dislock.lock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.centen.dislock.lock.LockResult.Outcome;
import java.util.List;
import org.junit.jupiter.api.Test;

class LockStateMachineTest {

    private static final String H1 = "1022d5df-a9fa-4707-927e-8cec2014b339";
    private static final String H2 = "bffa65aa-36b9-40cc-ab3b-ece14d1ac6fb";

    private final LockStateMachine store = new LockStateMachine();
    private long index;

    /** Applies through the JSON form, exactly like Raft does. */
    private LockResult apply(LockCommand command) {
        return (LockResult) store.apply(++index, LockJson.INTERNAL.valueToTree(command));
    }

    private static SimpleLock simple(String key, boolean status) {
        return new SimpleLock(key, status, 0);
    }

    private LockResult put(Lock lock) {
        return apply(new LockCommand.Put(null, lock, false, null, null));
    }

    @Test
    void createsReplacesAndDeletesLocks() {
        assertEquals(Outcome.CREATED, put(simple("A", false)).outcome());
        LockResult replaced = put(simple("A", true));
        assertEquals(Outcome.OK, replaced.outcome());
        assertEquals(2, replaced.lock().revision());
        assertTrue(((SimpleLock) store.get("A").orElseThrow()).status());

        LockResult duplicate = apply(new LockCommand.Put(null, simple("A", false), true, null, null));
        assertEquals(LockError.LOCK_EXISTS, duplicate.error());

        assertEquals(Outcome.DELETED, apply(new LockCommand.Delete(null, "A", null)).outcome());
        assertEquals(LockError.NOT_FOUND, apply(new LockCommand.Delete(null, "A", null)).error());
    }

    @Test
    void conditionalWritesCheckRevisions() {
        long revision = put(simple("A", false)).lock().revision();
        assertEquals(LockError.PRECONDITION_FAILED,
                apply(new LockCommand.Put(null, simple("A", true), false, revision + 100, null)).error());
        assertEquals(LockError.PRECONDITION_FAILED,
                apply(new LockCommand.Put(null, simple("A", true), false, null, false)).error());
        assertEquals(LockError.PRECONDITION_FAILED,
                apply(new LockCommand.Put(null, simple("B", true), false, null, true)).error());
        assertEquals(Outcome.OK, apply(new LockCommand.Put(null, simple("A", true), false, revision, null)).outcome());
        assertEquals(LockError.PRECONDITION_FAILED, apply(new LockCommand.Delete(null, "A", revision)).error());
    }

    @Test
    void singleSimpleLockIsMutuallyExclusive() {
        put(simple("A", false));
        LockResult locked = apply(new LockCommand.Acquire(null, "A"));
        assertEquals(Outcome.OK, locked.outcome());
        assertTrue(((SimpleLock) locked.lock()).status());
        assertEquals(index, locked.lock().revision(), "the revision is the fencing token of the acquisition");

        assertEquals(LockError.ALREADY_LOCKED, apply(new LockCommand.Acquire(null, "A")).error());
        assertEquals(Outcome.OK, apply(new LockCommand.Release(null, "A", null)).outcome());
        assertEquals(LockError.NOT_LOCKED, apply(new LockCommand.Release(null, "A", null)).error());
        assertEquals(LockError.NOT_FOUND, apply(new LockCommand.Acquire(null, "missing")).error());
    }

    @Test
    void unlockWithAStaleRevisionKeepsTheLock() {
        put(simple("A", false));
        long mine = apply(new LockCommand.Acquire(null, "A")).lock().revision();
        apply(new LockCommand.Release(null, "A", mine));
        apply(new LockCommand.Acquire(null, "A")); // someone else

        assertEquals(LockError.PRECONDITION_FAILED, apply(new LockCommand.Release(null, "A", mine)).error());
        assertTrue(((SimpleLock) store.get("A").orElseThrow()).status());
    }

    @Test
    void poolLockTracksHoldersUpToItsCapacity() {
        put(new PoolLock("P", List.of(), 2, 0));
        LockResult joined = apply(new LockCommand.Join(null, "P", H1));
        assertEquals(Outcome.CREATED, joined.outcome());
        assertEquals(H1, joined.holder());
        assertEquals(Outcome.OK, apply(new LockCommand.Join(null, "P", H1)).outcome(), "joining twice is idempotent");
        apply(new LockCommand.Join(null, "P", H2));
        assertEquals(LockError.POOL_EXHAUSTED, apply(new LockCommand.Join(null, "P", "de9d131b-6935-4cf7-b34a-c01834d801e8")).error());

        assertEquals(List.of(H2), ((PoolLock) apply(new LockCommand.Leave(null, "P", H1)).lock()).pool());
        assertEquals(LockError.NOT_A_HOLDER, apply(new LockCommand.Leave(null, "P", H1)).error());
        assertEquals(LockError.WRONG_KIND, apply(new LockCommand.Acquire(null, "P")).error());
    }

    @Test
    void poolWithoutCapacityAcceptsAnyNumberOfHolders() {
        put(new PoolLock("P", List.of(H1), null, 0));
        assertEquals(Outcome.CREATED, apply(new LockCommand.Join(null, "P", H2)).outcome());
        assertEquals(List.of(H1, H2), ((PoolLock) store.get("P").orElseThrow()).pool());
    }

    @Test
    void retriedRequestsGetTheOriginalResult() {
        put(simple("A", false));
        LockCommand.Request request = new LockCommand.Request("key-1", "fingerprint-1");
        LockResult first = apply(new LockCommand.Acquire(request, "A"));
        LockResult retry = apply(new LockCommand.Acquire(request, "A"));
        assertEquals(Outcome.OK, retry.outcome(), "a retry must not report ALREADY_LOCKED for our own lock");
        assertEquals(first, retry);

        LockResult reused = apply(new LockCommand.Release(new LockCommand.Request("key-1", "other"), "A", null));
        assertEquals(LockError.IDEMPOTENCY_KEY_REUSED, reused.error());
        assertTrue(((SimpleLock) store.get("A").orElseThrow()).status());
    }

    @Test
    void oldestRememberedRequestsAreEvicted() {
        put(simple("A", false));
        for (int i = 0; i <= LockStateMachine.MAX_REMEMBERED_REQUESTS; i++) {
            store.applyCommand(++index, new LockCommand.Acquire(new LockCommand.Request("k" + i, "f"), "A"));
        }
        assertEquals(LockStateMachine.MAX_REMEMBERED_REQUESTS, store.rememberedRequests().size());
        assertFalse(store.rememberedRequests().containsKey("k0"));
        assertTrue(store.rememberedRequests().containsKey("k1"));
    }

    @Test
    void snapshotRestoresTheCompleteState() {
        put(simple("A", true));
        put(new PoolLock("P", List.of(H1), 3, 0));
        apply(new LockCommand.Join(new LockCommand.Request("k", "f"), "P", H2));

        LockStateMachine copy = new LockStateMachine();
        copy.restore(store.snapshot());
        assertEquals(store.list(), copy.list());
        assertEquals(store.rememberedRequests(), copy.rememberedRequests());

        // Remembered results keep working after a restore (e.g. on a follower that installed the snapshot).
        LockResult retry = (LockResult) copy.apply(100, LockJson.INTERNAL.valueToTree(
                new LockCommand.Join(new LockCommand.Request("k", "f"), "P", H2)));
        assertEquals(Outcome.CREATED, retry.outcome());
        assertNull(((PoolLock) retry.lock()).pool(), "holder lists are not remembered");
    }

    @Test
    void unreadableCommandsAreRejectedWithoutChangingState() {
        put(simple("A", false));
        LockResult result = (LockResult) store.apply(++index, LockJson.INTERNAL.createObjectNode().put("op", "nonsense"));
        assertEquals(LockError.INVALID_COMMAND, result.error());
        assertEquals(1, store.list().size());
    }
}
