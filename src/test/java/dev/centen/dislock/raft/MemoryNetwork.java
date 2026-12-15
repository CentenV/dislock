package dev.centen.dislock.raft;

import dev.centen.dislock.raft.message.AppendEntriesRequest;
import dev.centen.dislock.raft.message.AppendEntriesResponse;
import dev.centen.dislock.raft.message.InstallSnapshotRequest;
import dev.centen.dislock.raft.message.InstallSnapshotResponse;
import dev.centen.dislock.raft.message.VoteRequest;
import dev.centen.dislock.raft.message.VoteResponse;
import java.io.IOException;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * In-process stand-in for the REST transport: delivers messages by calling the target node's handlers directly, and
 * can cut links in either direction to simulate crashes, partitions and lost replies.
 */
final class MemoryNetwork {

    private final Map<String, RaftNode> nodes = new ConcurrentHashMap<>();
    /** Cut directed links, as "from>to". */
    private final Set<String> cut = ConcurrentHashMap.newKeySet();

    void register(RaftNode node) {
        nodes.put(node.id(), node);
    }

    void unregister(String id) {
        nodes.remove(id);
    }

    /** Cuts every link between {@code id} and the other members. */
    void isolate(String id, Collection<String> members) {
        for (String other : members) {
            if (!other.equals(id)) {
                cut.add(id + ">" + other);
                cut.add(other + ">" + id);
            }
        }
    }

    /** Splits the members into {@code side} and the rest. */
    void partition(Collection<String> side, Collection<String> members) {
        for (String a : side) {
            for (String b : members) {
                if (!side.contains(b)) {
                    cut.add(a + ">" + b);
                    cut.add(b + ">" + a);
                }
            }
        }
    }

    void heal() {
        cut.clear();
    }

    boolean reachable(String from, String to) {
        return !cut.contains(from + ">" + to);
    }

    RaftTransport transportFor(String from) {
        return new RaftTransport() {
            @Override
            public VoteResponse requestVote(Peer peer, VoteRequest request) throws IOException, InterruptedException {
                return deliver(from, peer, n -> n.handleVoteRequest(request));
            }

            @Override
            public AppendEntriesResponse appendEntries(Peer peer, AppendEntriesRequest request) throws IOException, InterruptedException {
                return deliver(from, peer, n -> n.handleAppendEntries(request));
            }

            @Override
            public InstallSnapshotResponse installSnapshot(Peer peer, InstallSnapshotRequest request) throws IOException, InterruptedException {
                return deliver(from, peer, n -> n.handleInstallSnapshot(request));
            }
        };
    }

    private <T> T deliver(String from, Peer to, Function<RaftNode, T> call) throws IOException, InterruptedException {
        RaftNode target = nodes.get(to.id());
        if (target == null || !reachable(from, to.id())) {
            Thread.sleep(1); // like a refused connection: fail fast, but don't spin
            throw new IOException(from + " cannot reach " + to.id());
        }
        T response;
        try {
            response = call.apply(target);
        } catch (RuntimeException e) {
            throw new IOException(to.id() + " failed: " + e.getMessage(), e);
        }
        if (!reachable(to.id(), from)) {
            throw new IOException("reply from " + to.id() + " to " + from + " lost");
        }
        return response;
    }
}
