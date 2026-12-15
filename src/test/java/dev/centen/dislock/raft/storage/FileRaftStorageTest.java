package dev.centen.dislock.raft.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.centen.dislock.raft.HardState;
import dev.centen.dislock.raft.LogEntry;
import dev.centen.dislock.raft.EntryType;
import dev.centen.dislock.raft.Snapshot;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.node.JsonNodeFactory;

class FileRaftStorageTest {

    @TempDir
    Path dir;

    private static LogEntry entry(long term, long index) {
        return new LogEntry(term, index, EntryType.COMMAND, JsonNodeFactory.instance.stringNode("cmd-" + index),
                Map.of("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"));
    }

    private static List<LogEntry> entries(long term, long from, long to) {
        return LongStream.rangeClosed(from, to).mapToObj(i -> entry(term, i)).toList();
    }

    @Test
    void persistsHardStateAndLogAcrossRestarts() {
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            storage.saveHardState(new HardState(3, "n2"));
            storage.append(entries(1, 1, 5));
        }
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            assertEquals(new HardState(3, "n2"), storage.hardState());
            assertEquals(5, storage.lastIndex());
            assertEquals(entry(1, 4), storage.entry(4));
            assertEquals(entries(1, 2, 3), storage.entries(2, 3));
        }
    }

    @Test
    void truncationIsDurable() {
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            storage.append(entries(1, 1, 5));
            storage.truncateFrom(3);
            storage.append(entries(2, 3, 4));
        }
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            assertEquals(4, storage.lastIndex());
            assertEquals(1, storage.termAt(2));
            assertEquals(2, storage.termAt(3));
            assertEquals(2, storage.lastTerm());
        }
    }

    @Test
    void snapshotCompactsTheLogAndKeepsTheMatchingSuffix() {
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            storage.append(entries(1, 1, 10));
            storage.installSnapshot(new Snapshot(6, 1, JsonNodeFactory.instance.stringNode("state@6")));
            assertEquals(6, storage.snapshotIndex());
            assertEquals(10, storage.lastIndex());
        }
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            assertEquals(6, storage.snapshotIndex());
            assertEquals(1, storage.termAt(6));
            assertEquals(entries(1, 7, 10), storage.entries(7, 10));
            assertEquals("state@6", storage.snapshot().data().asString());
            assertThrows(IndexOutOfBoundsException.class, () -> storage.entry(6));
        }
    }

    @Test
    void snapshotThatConflictsWithTheLogReplacesItEntirely() {
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            storage.append(entries(1, 1, 10));
            storage.installSnapshot(new Snapshot(8, 2, JsonNodeFactory.instance.nullNode()));
            assertEquals(8, storage.lastIndex());
            assertEquals(2, storage.lastTerm());
            storage.append(entries(2, 9, 9));
        }
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            assertEquals(9, storage.lastIndex());
        }
    }

    @Test
    void tornLastRecordIsDiscarded() throws IOException {
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            storage.append(entries(1, 1, 3));
        }
        Files.writeString(dir.resolve("raft-log.jsonl"), "1234abcd {\"term\":1,\"ind", StandardOpenOption.APPEND);
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            assertEquals(3, storage.lastIndex());
            storage.append(entries(1, 4, 4));
        }
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            assertEquals(4, storage.lastIndex());
        }
    }

    @Test
    void appendAfterAFailedPartialWriteKeepsTheLogLoadable() throws IOException {
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            storage.append(entries(1, 1, 3));
            // What a write that failed half-way (e.g. disk full) leaves behind while the node keeps running.
            Files.writeString(dir.resolve("raft-log.jsonl"), "1234abcd {\"term\":1,\"ind", StandardOpenOption.APPEND);
            storage.append(entries(1, 4, 5));
        }
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            assertEquals(5, storage.lastIndex());
            assertEquals(entry(1, 4), storage.entry(4));
        }
    }

    @Test
    void corruptionBeforeTheLastRecordFailsStartup() throws IOException {
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            storage.append(entries(1, 1, 3));
        }
        Path log = dir.resolve("raft-log.jsonl");
        byte[] bytes = Files.readAllBytes(log);
        bytes[20] ^= 0x01; // inside the first record's JSON: the checksum no longer matches
        Files.write(log, bytes);
        assertThrows(IllegalStateException.class, () -> new FileRaftStorage(dir, true));
    }

    @Test
    void directoryCannotBeOpenedTwice() {
        try (FileRaftStorage ignored = new FileRaftStorage(dir, true)) {
            assertThrows(IllegalStateException.class, () -> new FileRaftStorage(dir, true));
        }
    }

    @Test
    void aFailedWriteStopsTheNode() throws IOException {
        AtomicBoolean stopped = new AtomicBoolean();
        try (FileRaftStorage storage = new FileRaftStorage(dir, true, () -> stopped.set(true))) {
            storage.append(entries(1, 1, 3));
            Files.createDirectory(dir.resolve("raft-log.jsonl.tmp")); // the log rewrite cannot open it
            assertThrows(UncheckedIOException.class,
                    () -> storage.installSnapshot(new Snapshot(2, 1, JsonNodeFactory.instance.stringNode("s"))));
            assertTrue(stopped.get());
        }
    }

    @Test
    void freshDirectoryStartsEmpty() {
        try (FileRaftStorage storage = new FileRaftStorage(dir, true)) {
            assertEquals(HardState.INITIAL, storage.hardState());
            assertNull(storage.snapshot());
            assertEquals(0, storage.lastIndex());
            assertEquals(0, storage.termAt(0));
        }
    }
}
