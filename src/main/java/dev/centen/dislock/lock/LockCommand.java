package dev.centen.dislock.lock;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Commands of the lock store, stored in the Raft log as JSON. Everything non-deterministic (such as generated ids) is
 * decided by the leader before proposing and carried in the command, so every replica computes the same state.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "op")
@JsonSubTypes({
        @JsonSubTypes.Type(value = LockCommand.Put.class, name = "put"),
        @JsonSubTypes.Type(value = LockCommand.Delete.class, name = "delete"),
        @JsonSubTypes.Type(value = LockCommand.Acquire.class, name = "lock"),
        @JsonSubTypes.Type(value = LockCommand.Release.class, name = "unlock"),
        @JsonSubTypes.Type(value = LockCommand.Join.class, name = "join"),
        @JsonSubTypes.Type(value = LockCommand.Leave.class, name = "leave")
})
@JsonInclude(JsonInclude.Include.NON_NULL)
public sealed interface LockCommand {

    /** Client request identity for exactly-once retries; {@code null} when the client sent no idempotency key. */
    Request request();

    /** Short operation name for logs, spans and metrics. */
    @JsonIgnore
    String operation();

    /** An {@code Idempotency-Key} and a fingerprint of the HTTP request it was first used with. */
    record Request(String idempotencyKey, String fingerprint) {
    }

    /**
     * Create or replace a lock definition.
     *
     * @param createOnly       fail with LOCK_EXISTS if the key is taken ({@code POST /locks})
     * @param expectedRevision {@code If-Match} revision, or null
     * @param expectExists     {@code If-Match: *} (true), {@code If-None-Match: *} (false), or null
     */
    record Put(Request request, Lock lock, boolean createOnly, Long expectedRevision, Boolean expectExists)
            implements LockCommand {
        public String operation() {
            return "put";
        }
    }

    record Delete(Request request, String key, Long expectedRevision) implements LockCommand {
        public String operation() {
            return "delete";
        }
    }

    /** Lock a singleSimple lock (status false → true). */
    record Acquire(Request request, String key) implements LockCommand {
        public String operation() {
            return "lock";
        }
    }

    /** Unlock a singleSimple lock (status true → false). */
    record Release(Request request, String key, Long expectedRevision) implements LockCommand {
        public String operation() {
            return "unlock";
        }
    }

    /** Add a holder to a pool lock. */
    record Join(Request request, String key, String holder) implements LockCommand {
        public String operation() {
            return "join";
        }
    }

    /** Remove a holder from a pool lock. */
    record Leave(Request request, String key, String holder) implements LockCommand {
        public String operation() {
            return "leave";
        }
    }
}
