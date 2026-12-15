package dev.centen.dislock.raft;

import static org.awaitility.Awaitility.await;

import dev.centen.dislock.raft.storage.FileRaftStorage;
import dev.centen.dislock.raft.storage.MemoryRaftStorage;
import dev.centen.dislock.raft.storage.RaftStorage;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import tools.jackson.databind.node.JsonNodeFactory;

/**
 * Several {@link RaftNode}s in one JVM on a {@link MemoryNetwork}. With a data directory each node uses
 * {@link FileRaftStorage}; otherwise each keeps one {@link MemoryRaftStorage} across restarts, which models a
 * durable disk.
 */
final class TestCluster implements AutoCloseable {

    static final RaftOptions FAST = new RaftOptions(Duration.ofMillis(20), Duration.ofMillis(150),
            Duration.ofMillis(300), Duration.ofMillis(5), 64, 1_000_000, true, true);
    static final Duration WAIT = Duration.ofSeconds(15);

    final MemoryNetwork network = new MemoryNetwork();
    final List<Peer> members;
    final List<String> ids;
    private final RaftOptions options;
    private final Path dataDir;
    private final RaftTelemetry telemetry;
    private final Map<String, RaftNode> nodes = new ConcurrentHashMap<>();
    private final Map<String, RecordingStateMachine> machines = new ConcurrentHashMap<>();
    private final Map<String, MemoryRaftStorage> memoryStorage = new ConcurrentHashMap<>();

    TestCluster(int size) {
        this(size, FAST, null, RaftTelemetry.noop());
    }

    TestCluster(int size, RaftOptions options, Path dataDir, RaftTelemetry telemetry) {
        this.members = IntStream.rangeClosed(1, size).mapToObj(i -> new Peer("n" + i, "mem://n" + i)).toList();
        this.ids = members.stream().map(Peer::id).toList();
        this.options = options;
        this.dataDir = dataDir;
        this.telemetry = telemetry;
    }

    TestCluster startAll() {
        ids.forEach(this::start);
        return this;
    }

    RaftNode start(String id) {
        RaftStorage storage = dataDir != null
                ? new FileRaftStorage(dataDir.resolve(id), false)
                : memoryStorage.computeIfAbsent(id, k -> new MemoryRaftStorage());
        RecordingStateMachine machine = new RecordingStateMachine();
        RaftNode node = new RaftNode(id, members, options, storage, network.transportFor(id), machine, telemetry);
        machines.put(id, machine);
        nodes.put(id, node);
        network.register(node);
        node.start();
        return node;
    }

    void stop(String id) {
        RaftNode node = nodes.remove(id);
        machines.remove(id);
        network.unregister(id);
        if (node != null) {
            node.close();
        }
    }

    RaftNode restart(String id) {
        stop(id);
        return start(id);
    }

    RaftNode node(String id) {
        return nodes.get(id);
    }

    List<RaftNode> running() {
        return new ArrayList<>(nodes.values());
    }

    List<String> applied(String id) {
        return machines.get(id).applied();
    }

    /** Waits until exactly one running node leads and every node it can reach follows it. */
    RaftNode awaitLeader() {
        return await().atMost(WAIT).until(this::stableLeader, Optional::isPresent).orElseThrow();
    }

    private Optional<RaftNode> stableLeader() {
        List<RaftNode> leaders = running().stream().filter(RaftNode::isLeader).toList();
        if (leaders.size() != 1) {
            return Optional.empty();
        }
        RaftNode leader = leaders.getFirst();
        boolean followed = running().stream()
                .filter(n -> n != leader && network.reachable(leader.id(), n.id()) && network.reachable(n.id(), leader.id()))
                .allMatch(n -> n.leader().map(Peer::id).filter(leader.id()::equals).isPresent()
                        && n.currentTerm() == leader.currentTerm());
        return followed ? Optional.of(leader) : Optional.empty();
    }

    /** Submits a command to whichever node leads, retrying until it is applied; returns its log index. */
    long submit(String command) {
        return await().atMost(WAIT).ignoreExceptions().until(() -> {
            RaftNode leader = running().stream().filter(RaftNode::isLeader).findFirst().orElseThrow();
            return (Long) leader.submit(JsonNodeFactory.instance.stringNode(command)).get(2, TimeUnit.SECONDS);
        }, index -> index > 0);
    }

    /** Waits until every running node has applied the same commands, up to the leader's commit index. */
    void awaitConverged() {
        await().atMost(WAIT).until(() -> {
            List<RaftNode> running = running();
            Optional<RaftNode> leader = running.stream().filter(RaftNode::isLeader).findFirst();
            if (leader.isEmpty()) {
                return false;
            }
            long commit = leader.get().commitIndex();
            List<String> reference = applied(leader.get().id());
            return running.stream().allMatch(n -> n.lastApplied() == commit && applied(n.id()).equals(reference));
        });
    }

    @Override
    public void close() {
        new ArrayList<>(nodes.keySet()).forEach(this::stop);
    }
}
