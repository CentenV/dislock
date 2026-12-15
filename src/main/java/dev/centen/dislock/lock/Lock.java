package dev.centen.dislock.lock;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Lock stored in the replicated state machine. All locks are manual:
 * only API calls change them.
 *
 * <p>{@code revision} is the Raft log index of the last change.
 *  Revisions are unique and only grow, so the revision
 * returned when acquiring a lock is a fencing token.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "kind")
@JsonSubTypes({
        @JsonSubTypes.Type(value = SimpleLock.class, name = "singleSimple"),
        @JsonSubTypes.Type(value = PoolLock.class, name = "pool")
})
public sealed interface Lock permits SimpleLock, PoolLock {

    long revision();

    String key();

    @JsonIgnore
    LockKind kind();

    /** The same lock as written at {@code index}. */
    Lock withRevision(long index);

}
