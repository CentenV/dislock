package dev.centen.dislock.lock;

import dev.centen.dislock.config.DislockConfig;
import dev.centen.dislock.raft.RaftException;
import dev.centen.dislock.raft.RaftNode;
import dev.centen.dislock.raft.RaftTimeoutException;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.LongCounter;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Runs lock commands through Raft and serves reads.
 *
 * <p>Writes are proposed to the log and answered with the result of applying them once committed. Reads are
 * linearizable by default (ReadIndex on the leader). With {@code stale} they come straight from this node's copy,
 * which may lag behind.
 */
@Singleton
public class LockService {

    static final AttributeKey<String> OPERATION = AttributeKey.stringKey("lock.operation");
    static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("lock.outcome");

    private final RaftNode node;
    private final LockStateMachine store;
    private final Duration timeout;
    private final LongCounter operations;

    @Inject
    public LockService(RaftNode node, LockStateMachine store, DislockConfig config, OpenTelemetry openTelemetry) {
        this.node = node;
        this.store = store;
        this.timeout = config.client().requestTimeout();
        this.operations = openTelemetry.getMeter("dev.centen.dislock.lock")
                .counterBuilder("dislock.lock.operations")
                .setDescription("Lock commands applied for clients, by operation and outcome")
                .build();
    }

    /** Proposes a command without waiting; the future completes with the applied result. */
    public CompletableFuture<LockResult> submit(LockCommand command) {
        return node.submit(LockJson.INTERNAL.valueToTree(command)).thenApply(LockResult.class::cast);
    }

    /**
     * Proposes a command and waits for its result.
     *
     * @throws dev.centen.dislock.raft.NotLeaderException if this node cannot accept commands
     * @throws RaftTimeoutException                       if the outcome is not known in time
     * @throws RaftException                              if the command was dropped or the node is shutting down
     */
    public LockResult execute(LockCommand command) {
        CompletableFuture<LockResult> future = submit(command);
        try {
            LockResult result = future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            operations.add(1, Attributes.of(OPERATION, command.operation(), OUTCOME,
                    result.error() != null ? result.error().name() : result.outcome().name()));
            return result;
        } catch (TimeoutException e) {
            throw new RaftTimeoutException("the command was not confirmed within " + timeout
                    + "; it may still be applied (retry with the same Idempotency-Key)");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RaftException raft) {
                throw raft;
            }
            throw new RaftException("command failed: " + e.getCause(), e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RaftException("interrupted while waiting for the command", e);
        }
    }

    public Optional<Lock> get(String key, boolean stale) {
        if (!stale) {
            node.readIndex(timeout);
        }
        return store.get(key);
    }

    public List<Lock> list(boolean stale) {
        if (!stale) {
            node.readIndex(timeout);
        }
        return store.list();
    }
}
