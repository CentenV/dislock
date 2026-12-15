package dev.centen.dislock.raft.message;

/** Answer to an {@link InstallSnapshotRequest}: the receiver's current term. */
public record InstallSnapshotResponse(long term) {
}
