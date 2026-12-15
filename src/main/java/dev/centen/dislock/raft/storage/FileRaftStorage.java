package dev.centen.dislock.raft.storage;

import dev.centen.dislock.raft.HardState;
import dev.centen.dislock.raft.LogEntry;
import dev.centen.dislock.raft.RaftJson;
import dev.centen.dislock.raft.Snapshot;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.zip.CRC32C;
import org.jboss.logging.Logger;
import tools.jackson.core.JacksonException;

/**
 * Durable storage in a directory:
 * <ul>
 *   <li>{@code raft-meta.json}: current term and vote, replaced atomically;</li>
 *   <li>{@code raft-snapshot.json}: the latest snapshot, replaced atomically;</li>
 *   <li>{@code raft-log.jsonl}: the log, one entry per line as {@code <crc32c-hex> <json>}, appended in place,
 *       truncated in place on conflicts and rewritten atomically after compaction.</li>
 * </ul>
 * A torn last line (crash mid-append) is cut off at startup; a damaged line anywhere else fails startup, because
 * silently dropping acknowledged entries would break Raft's guarantees. A lock file keeps two processes from sharing
 * a directory.
 */
public final class FileRaftStorage extends MemoryRaftStorage {

    private static final Logger LOG = Logger.getLogger(FileRaftStorage.class);
    private static final HexFormat HEX = HexFormat.of();

    private final Path dir;
    private final Path metaFile;
    private final Path snapshotFile;
    private final Path logFile;
    private final boolean fsync;
    private final FileChannel lockChannel;
    private final FileLock processLock;
    /** File offset of each log entry's line, parallel to {@link #log}. */
    private final ArrayList<Long> offsets = new ArrayList<>();
    private FileChannel logChannel;
    /** File offset just past the last complete record. */
    private long end;

    private final Runnable onWriteFailure;

    public FileRaftStorage(Path dir, boolean fsync) {
        // halt, not exit: the other nodes take over, and shutdown hooks cannot hang on the broken disk
        this(dir, fsync, () -> Runtime.getRuntime().halt(1));
    }

    FileRaftStorage(Path dir, boolean fsync, Runnable onWriteFailure) {
        this.onWriteFailure = onWriteFailure;
        this.dir = dir;
        this.metaFile = dir.resolve("raft-meta.json");
        this.snapshotFile = dir.resolve("raft-snapshot.json");
        this.logFile = dir.resolve("raft-log.jsonl");
        this.fsync = fsync;
        try {
            Files.createDirectories(dir);
            lockChannel = FileChannel.open(dir.resolve("LOCK"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            FileLock acquired;
            try {
                acquired = lockChannel.tryLock();
            } catch (OverlappingFileLockException e) {
                acquired = null; // held by this very JVM
            }
            processLock = acquired;
            if (processLock == null) {
                lockChannel.close();
                throw new IllegalStateException("Raft data directory " + dir + " is used by another process");
            }
            try {
                load();
            } catch (IOException | RuntimeException e) {
                processLock.release();
                lockChannel.close();
                throw e;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot open Raft storage in " + dir, e);
        }
    }

    @Override
    public void saveHardState(HardState state) {
        writeAtomically(metaFile, RaftJson.MAPPER.writeValueAsBytes(state));
        super.saveHardState(state);
    }

    @Override
    public void append(List<LogEntry> entries) {
        if (entries.isEmpty()) {
            return;
        }
        checkContiguous(entries);
        try {
            // Drop bytes left by a failed append; written after them, the next entries would make load() fail.
            if (logChannel.size() > end) {
                logChannel.truncate(end);
            }
            long position = end;
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            List<Long> newOffsets = new ArrayList<>(entries.size());
            for (LogEntry e : entries) {
                newOffsets.add(position + out.size());
                out.write(encode(e));
            }
            ByteBuffer buffer = ByteBuffer.wrap(out.toByteArray());
            while (buffer.hasRemaining()) {
                position += logChannel.write(buffer, position);
            }
            sync(logChannel);
            offsets.addAll(newOffsets);
            end = position;
        } catch (IOException e) {
            throw writeFailed("cannot append to " + logFile, e);
        }
        super.append(entries);
    }

    @Override
    public void truncateFrom(long index) {
        if (index > lastIndex()) {
            return;
        }
        int position = (int) (index - snapshotIndex() - 1);
        try {
            end = offsets.get(position);
            logChannel.truncate(end);
            sync(logChannel);
        } catch (IOException e) {
            throw writeFailed("cannot truncate " + logFile, e);
        }
        offsets.subList(position, offsets.size()).clear();
        super.truncateFrom(index);
    }

    @Override
    public void installSnapshot(Snapshot snapshot) {
        List<LogEntry> retained = retainedAfter(snapshot);
        // Snapshot first: if we crash before the log is rewritten, load() discards the covered prefix again.
        writeAtomically(snapshotFile, RaftJson.MAPPER.writeValueAsBytes(snapshot));
        rewriteLog(retained);
        this.snapshot = snapshot;
        log.clear();
        log.addAll(retained);
    }

    @Override
    public void close() {
        try {
            if (logChannel != null) {
                logChannel.close();
            }
            processLock.release();
            lockChannel.close();
        } catch (IOException e) {
            LOG.warnf(e, "error closing Raft storage in %s", dir);
        }
    }

    // ------------------------------------------------------------------------------------------------ loading

    private void load() throws IOException {
        if (Files.exists(metaFile)) {
            hardState = RaftJson.MAPPER.readValue(Files.readAllBytes(metaFile), HardState.class);
        }
        if (Files.exists(snapshotFile)) {
            snapshot = RaftJson.MAPPER.readValue(Files.readAllBytes(snapshotFile), Snapshot.class);
        }
        byte[] data = Files.exists(logFile) ? Files.readAllBytes(logFile) : new byte[0];
        List<LogEntry> entries = new ArrayList<>();
        List<Long> lineOffsets = new ArrayList<>();
        int pos = 0;
        while (pos < data.length) {
            int newline = indexOf(data, (byte) '\n', pos);
            if (newline < 0) {
                LOG.warnf("discarding torn record at the end of %s (offset %d)", logFile, pos);
                break;
            }
            LogEntry entry = decode(data, pos, newline);
            if (entry == null) {
                if (newline == data.length - 1) {
                    LOG.warnf("discarding damaged last record of %s (offset %d)", logFile, pos);
                    break;
                }
                throw new IllegalStateException("corrupt Raft log " + logFile + " at offset " + pos);
            }
            if (!entries.isEmpty() && entry.index() != entries.getLast().index() + 1) {
                throw new IllegalStateException("non-contiguous Raft log " + logFile + " at offset " + pos);
            }
            entries.add(entry);
            lineOffsets.add((long) pos);
            pos = newline + 1;
        }
        boolean rewrite = pos < data.length;

        // Reconcile with the snapshot (a crash may have happened between writing it and rewriting the log).
        long snapIndex = snapshotIndex();
        if (!entries.isEmpty() && entries.getFirst().index() <= snapIndex) {
            List<LogEntry> kept = new ArrayList<>();
            boolean matches = false;
            for (LogEntry e : entries) {
                if (e.index() == snapIndex) {
                    matches = e.term() == snapshotTerm();
                } else if (e.index() > snapIndex && matches) {
                    kept.add(e);
                }
            }
            entries = kept;
            rewrite = true;
        }
        if (!entries.isEmpty() && entries.getFirst().index() != snapIndex + 1) {
            throw new IllegalStateException("Raft log " + logFile + " starts at " + entries.getFirst().index()
                    + " but the snapshot ends at " + snapIndex);
        }
        log.addAll(entries);
        if (rewrite) {
            rewriteLog(entries);
        } else {
            offsets.addAll(lineOffsets);
            end = pos;
            logChannel = openLog();
        }
        LOG.infof("loaded Raft state from %s: term=%d, votedFor=%s, snapshotIndex=%d, lastIndex=%d",
                dir, hardState.term(), hardState.votedFor(), snapshotIndex(), lastIndex());
    }

    // ------------------------------------------------------------------------------------------------ helpers

    private void rewriteLog(List<LogEntry> entries) {
        try {
            if (logChannel != null) {
                logChannel.close();
            }
            Path tmp = dir.resolve(logFile.getFileName() + ".tmp");
            List<Long> newOffsets = new ArrayList<>(entries.size());
            try (FileChannel out = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                long position = 0;
                for (LogEntry e : entries) {
                    newOffsets.add(position);
                    ByteBuffer buffer = ByteBuffer.wrap(encode(e));
                    while (buffer.hasRemaining()) {
                        position += out.write(buffer);
                    }
                }
                sync(out);
            }
            Files.move(tmp, logFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            syncDirectory();
            offsets.clear();
            offsets.addAll(newOffsets);
            end = Files.size(logFile);
            logChannel = openLog();
        } catch (IOException e) {
            throw writeFailed("cannot rewrite " + logFile, e);
        }
    }

    private FileChannel openLog() throws IOException {
        return FileChannel.open(logFile, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    private void writeAtomically(Path target, byte[] content) {
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        try {
            try (FileChannel out = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.wrap(content);
                while (buffer.hasRemaining()) {
                    out.write(buffer);
                }
                sync(out);
            }
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            syncDirectory();
        } catch (IOException e) {
            throw writeFailed("cannot write " + target, e);
        }
    }

    private UncheckedIOException writeFailed(String message, IOException e) {
        // An interrupted thread (shutdown) is not a broken disk.
        if (!(e instanceof ClosedByInterruptException)) {
            LOG.fatal(message + "; stopping this node", e);
            onWriteFailure.run();
        }
        return new UncheckedIOException(message, e);
    }

    private void sync(FileChannel channel) throws IOException {
        if (fsync) {
            channel.force(false);
        }
    }

    /** Makes renames durable. Not supported on every platform (e.g. Windows), hence best effort. */
    private void syncDirectory() {
        if (!fsync) {
            return;
        }
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | UnsupportedOperationException e) {
            LOG.tracef("directory fsync not supported for %s: %s", dir, e);
        }
    }

    static byte[] encode(LogEntry entry) {
        byte[] json = RaftJson.MAPPER.writeValueAsBytes(entry);
        CRC32C crc = new CRC32C();
        crc.update(json);
        byte[] prefix = (HEX.toHexDigits((int) crc.getValue()) + " ").getBytes(StandardCharsets.US_ASCII);
        byte[] line = new byte[prefix.length + json.length + 1];
        System.arraycopy(prefix, 0, line, 0, prefix.length);
        System.arraycopy(json, 0, line, prefix.length, json.length);
        line[line.length - 1] = '\n';
        return line;
    }

    /** Decodes the line {@code data[from, newline)}, or returns {@code null} if it is damaged. */
    static LogEntry decode(byte[] data, int from, int newline) {
        int jsonStart = from + 9;
        if (newline - from < 10 || data[from + 8] != ' ') {
            return null;
        }
        try {
            int expected = HEX.fromHexDigits(new String(data, from, 8, StandardCharsets.US_ASCII));
            CRC32C crc = new CRC32C();
            crc.update(data, jsonStart, newline - jsonStart);
            if ((int) crc.getValue() != expected) {
                return null;
            }
            return RaftJson.MAPPER.readValue(data, jsonStart, newline - jsonStart, LogEntry.class);
        } catch (IllegalArgumentException | JacksonException e) {
            return null;
        }
    }

    private static int indexOf(byte[] data, byte b, int from) {
        for (int i = from; i < data.length; i++) {
            if (data[i] == b) {
                return i;
            }
        }
        return -1;
    }
}
