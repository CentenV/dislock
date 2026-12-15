package dev.centen.dislock.raft;

import dev.centen.dislock.raft.message.AppendEntriesRequest;
import dev.centen.dislock.raft.message.AppendEntriesResponse;
import dev.centen.dislock.raft.message.InstallSnapshotRequest;
import dev.centen.dislock.raft.message.InstallSnapshotResponse;
import dev.centen.dislock.raft.message.VoteRequest;
import dev.centen.dislock.raft.message.VoteResponse;
import java.io.IOException;

/**
 * Delivers Raft messages to other members. Calls block until the peer answers; they are made from virtual threads
 * without holding the node's lock. Any failure to get an answer is reported as an {@link IOException}; Raft treats
 * it as a lost message and retries.
 */
public interface RaftTransport {

    VoteResponse requestVote(Peer peer, VoteRequest request) throws IOException, InterruptedException;

    AppendEntriesResponse appendEntries(Peer peer, AppendEntriesRequest request) throws IOException, InterruptedException;

    InstallSnapshotResponse installSnapshot(Peer peer, InstallSnapshotRequest request) throws IOException, InterruptedException;
}
