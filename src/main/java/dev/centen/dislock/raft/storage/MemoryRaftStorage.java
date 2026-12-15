package dev.centen.dislock.raft.storage;

import dev.centen.dislock.raft.HardState;
import dev.centen.dislock.raft.LogEntry;
import dev.centen.dislock.raft.Snapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Volatile storage. Fine for tests; in production a node that loses its state after a crash may break Raft's safety
 * (it could vote twice in a term or forget entries it acknowledged), so use {@link FileRaftStorage}.
 */
public class MemoryRaftStorage implements RaftStorage {

    protected HardState hardState = HardState.INITIAL;
    protected Snapshot snapshot;
    /** Entries {@code snapshotIndex()+1 .. lastIndex()}. */
    protected final ArrayList<LogEntry> log = new ArrayList<>();

    @Override
    public HardState hardState() {
        return hardState;
    }

    @Override
    public void saveHardState(HardState state) {
        hardState = Objects.requireNonNull(state);
    }

    @Override
    public Snapshot snapshot() {
        return snapshot;
    }

    @Override
    public long snapshotIndex() {
        return snapshot == null ? 0 : snapshot.lastIncludedIndex();
    }

    @Override
    public long snapshotTerm() {
        return snapshot == null ? 0 : snapshot.lastIncludedTerm();
    }

    @Override
    public long lastIndex() {
        return snapshotIndex() + log.size();
    }

    @Override
    public long lastTerm() {
        return log.isEmpty() ? snapshotTerm() : log.getLast().term();
    }

    @Override
    public long termAt(long index) {
        if (index == snapshotIndex()) {
            return snapshotTerm();
        }
        return entry(index).term();
    }

    @Override
    public LogEntry entry(long index) {
        checkRange(index);
        return log.get(position(index));
    }

    @Override
    public List<LogEntry> entries(long from, long to) {
        if (from > to) {
            return List.of();
        }
        checkRange(from);
        checkRange(to);
        return List.copyOf(log.subList(position(from), position(to) + 1));
    }

    @Override
    public void append(List<LogEntry> entries) {
        checkContiguous(entries);
        log.addAll(entries);
    }

    @Override
    public void truncateFrom(long index) {
        if (index <= snapshotIndex()) {
            throw new IllegalArgumentException("cannot truncate compacted entry " + index);
        }
        if (index <= lastIndex()) {
            log.subList(position(index), log.size()).clear();
        }
    }

    @Override
    public void installSnapshot(Snapshot snapshot) {
        List<LogEntry> retained = retainedAfter(snapshot);
        this.snapshot = snapshot;
        log.clear();
        log.addAll(retained);
    }

    @Override
    public void close() {
        // nothing to release
    }

    /** The entries that survive installing {@code s}, following the rule documented on {@link #installSnapshot}. */
    protected List<LogEntry> retainedAfter(Snapshot s) {
        long idx = s.lastIncludedIndex();
        if (idx >= snapshotIndex() && idx <= lastIndex() && termAt(idx) == s.lastIncludedTerm()) {
            return idx == lastIndex() ? List.of() : entries(idx + 1, lastIndex());
        }
        return List.of();
    }

    protected void checkContiguous(List<LogEntry> entries) {
        long expected = lastIndex() + 1;
        for (LogEntry e : entries) {
            if (e.index() != expected) {
                throw new IllegalArgumentException("non-contiguous append: expected index " + expected + " but got " + e.index());
            }
            expected++;
        }
    }

    private int position(long index) {
        return (int) (index - snapshotIndex() - 1);
    }

    private void checkRange(long index) {
        if (index <= snapshotIndex() || index > lastIndex()) {
            throw new IndexOutOfBoundsException("log index " + index + " outside " + (snapshotIndex() + 1) + ".." + lastIndex());
        }
    }
}
