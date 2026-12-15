package dev.centen.dislock.raft.storage;

import dev.centen.dislock.raft.HardState;
import dev.centen.dislock.raft.LogEntry;
import dev.centen.dislock.raft.Snapshot;
import java.util.List;

/**
 * Stable storage for a Raft node: hard state, log and latest snapshot. Every mutating method must be durable when it
 * returns, because Raft answers RPCs on the strength of it. Not thread-safe; the node serialises access.
 *
 * <p>The log holds the entries {@code snapshotIndex()+1 .. lastIndex()}. The snapshot stands in for everything before;
 * its last index and term act as the log's base, so {@code termAt(snapshotIndex())} is always available.
 */
public interface RaftStorage extends AutoCloseable {

    HardState hardState();

    void saveHardState(HardState state);

    /** The latest snapshot, or {@code null} if the log was never compacted. */
    Snapshot snapshot();

    long snapshotIndex();

    long snapshotTerm();

    long lastIndex();

    long lastTerm();

    /** Term of the entry at {@code index}, for {@code snapshotIndex() <= index <= lastIndex()}. */
    long termAt(long index);

    LogEntry entry(long index);

    /** Entries {@code from..to}, both inclusive and within {@code snapshotIndex()+1 .. lastIndex()}. */
    List<LogEntry> entries(long from, long to);

    /** Appends entries; the first must have index {@code lastIndex()+1} and indices must be contiguous. */
    void append(List<LogEntry> entries);

    /** Removes every entry with an index of {@code index} or more ({@code index > snapshotIndex()}). */
    void truncateFrom(long index);

    /**
     * Makes {@code snapshot} the latest snapshot and discards the log it covers. Entries after the snapshot are kept if
     * the log holds the snapshot's last entry with the same term; otherwise the whole log is discarded (Raft §7).
     */
    void installSnapshot(Snapshot snapshot);

    @Override
    void close();
}
