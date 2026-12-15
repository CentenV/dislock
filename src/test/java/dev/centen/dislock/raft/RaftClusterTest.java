package dev.centen.dislock.raft;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.node.JsonNodeFactory;

class RaftClusterTest {

    private static final RaftOptions SNAPSHOTTING = new RaftOptions(Duration.ofMillis(20), Duration.ofMillis(150),
            Duration.ofMillis(300), Duration.ofMillis(5), 8, 10, true, true);

    @Test
    void electsExactlyOneLeaderThatEveryoneFollows() {
        try (TestCluster cluster = new TestCluster(3).startAll()) {
            RaftNode leader = cluster.awaitLeader();
            assertEquals(1, cluster.running().stream().filter(RaftNode::isLeader).count());
            for (RaftNode node : cluster.running()) {
                assertEquals(leader.id(), node.leader().orElseThrow().id());
                assertEquals(leader.currentTerm(), node.currentTerm());
            }
        }
    }

    @Test
    void singleNodeClusterCommitsOnItsOwn() {
        try (TestCluster cluster = new TestCluster(1).startAll()) {
            cluster.awaitLeader();
            cluster.submit("only");
            cluster.awaitConverged();
            assertEquals(List.of("only"), cluster.applied("n1"));
        }
    }

    @Test
    void replicatesCommandsInTheSameOrderEverywhere() {
        try (TestCluster cluster = new TestCluster(3).startAll()) {
            cluster.awaitLeader();
            List<String> expected = IntStream.range(0, 50).mapToObj(i -> "cmd-" + i).toList();
            expected.forEach(cluster::submit);
            cluster.awaitConverged();
            for (String id : cluster.ids) {
                assertEquals(expected, cluster.applied(id));
            }
        }
    }

    @Test
    void followersRejectCommandsAndNameTheLeader() {
        try (TestCluster cluster = new TestCluster(3).startAll()) {
            RaftNode leader = cluster.awaitLeader();
            RaftNode follower = cluster.running().stream().filter(n -> !n.isLeader()).findFirst().orElseThrow();
            NotLeaderException e = assertThrows(NotLeaderException.class,
                    () -> follower.submit(JsonNodeFactory.instance.stringNode("x")));
            assertEquals(leader.id(), e.leaderId());
            assertEquals("mem://" + leader.id(), e.leaderUrl());
        }
    }

    @Test
    void electsANewLeaderWhenTheLeaderIsCutOffAndHealsAfterwards() {
        try (TestCluster cluster = new TestCluster(3).startAll()) {
            cluster.submit("before");
            RaftNode oldLeader = cluster.awaitLeader();
            long oldTerm = oldLeader.currentTerm();

            cluster.network.isolate(oldLeader.id(), cluster.ids);
            RaftNode newLeader = await().atMost(TestCluster.WAIT).until(() -> cluster.running().stream()
                    .filter(n -> n != oldLeader && n.isLeader()).findFirst(), java.util.Optional::isPresent).orElseThrow();
            assertTrue(newLeader.currentTerm() > oldTerm);
            // Check-quorum: the cut-off leader notices it lost the majority and steps down.
            await().atMost(TestCluster.WAIT).until(() -> !oldLeader.isLeader());

            cluster.submit("during");
            cluster.network.heal();
            cluster.awaitConverged();
            for (String id : cluster.ids) {
                assertEquals(List.of("before", "during"), cluster.applied(id));
            }
        }
    }

    @Test
    void uncommittedEntriesOfAMinorityLeaderAreDiscarded() throws Exception {
        try (TestCluster cluster = new TestCluster(5).startAll()) {
            cluster.submit("committed");
            RaftNode oldLeader = cluster.awaitLeader();
            String buddy = cluster.ids.stream().filter(id -> !id.equals(oldLeader.id())).findFirst().orElseThrow();

            // The old leader keeps one follower; the other three form the majority.
            cluster.network.partition(List.of(oldLeader.id(), buddy), cluster.ids);
            CompletableFuture<Object> doomed = oldLeader.submit(JsonNodeFactory.instance.stringNode("doomed"));

            await().atMost(TestCluster.WAIT).until(() -> cluster.running().stream()
                    .anyMatch(n -> n.isLeader() && !n.id().equals(oldLeader.id()) && !n.id().equals(buddy)));
            cluster.submit("survivor");

            cluster.network.heal();
            cluster.awaitConverged();
            for (String id : cluster.ids) {
                assertEquals(List.of("committed", "survivor"), cluster.applied(id));
            }
            ExecutionException e = assertThrows(ExecutionException.class, () -> doomed.get(5, TimeUnit.SECONDS));
            assertInstanceOf(CommandDroppedException.class, e.getCause());
        }
    }

    @Test
    void linearizableReadsNeedAMajority() {
        try (TestCluster cluster = new TestCluster(3).startAll()) {
            cluster.submit("x");
            RaftNode leader = cluster.awaitLeader();
            assertTrue(leader.readIndex(Duration.ofSeconds(2)) >= 2);

            cluster.network.isolate(leader.id(), cluster.ids);
            RaftException e = assertThrows(RaftException.class, () -> leader.readIndex(Duration.ofMillis(100)));
            assertTrue(e instanceof RaftTimeoutException || e instanceof NotLeaderException, e.toString());
        }
    }

    @Test
    void laggingFollowerCatchesUpThroughASnapshot() {
        try (TestCluster cluster = new TestCluster(3, SNAPSHOTTING, null, RaftTelemetry.noop()).startAll()) {
            RaftNode leader = cluster.awaitLeader();
            String lagging = cluster.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            cluster.network.isolate(lagging, cluster.ids);

            List<String> expected = IntStream.range(0, 60).mapToObj(i -> "cmd-" + i).toList();
            expected.forEach(cluster::submit);
            await().atMost(TestCluster.WAIT).until(() -> leader.status().snapshotIndex() > 10);

            cluster.network.heal();
            cluster.awaitConverged();
            assertEquals(expected, cluster.applied(lagging));
            assertTrue(cluster.node(lagging).status().snapshotIndex() > 0, "follower should hold the installed snapshot");
        }
    }

    @Test
    void restartedClusterRecoversItsStateFromDisk(@TempDir Path dir) {
        List<String> expected = new ArrayList<>(IntStream.range(0, 30).mapToObj(i -> "cmd-" + i).toList());
        try (TestCluster cluster = new TestCluster(3, SNAPSHOTTING, dir, RaftTelemetry.noop()).startAll()) {
            expected.forEach(cluster::submit);
            cluster.awaitConverged();
        }
        try (TestCluster cluster = new TestCluster(3, SNAPSHOTTING, dir, RaftTelemetry.noop()).startAll()) {
            cluster.submit("after-restart");
            expected.add("after-restart");
            cluster.awaitConverged();
            for (String id : cluster.ids) {
                assertEquals(expected, cluster.applied(id));
            }
        }
    }

    @Test
    void restartedFollowerReplaysItsLog() {
        try (TestCluster cluster = new TestCluster(3).startAll()) {
            RaftNode leader = cluster.awaitLeader();
            cluster.submit("a");
            String follower = cluster.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            cluster.stop(follower);
            cluster.submit("b");
            cluster.start(follower);
            cluster.awaitConverged();
            assertEquals(List.of("a", "b"), cluster.applied(follower));
        }
    }

    @Test
    void preVoteKeepsAnIsolatedNodeFromDisruptingTheCluster() throws InterruptedException {
        try (TestCluster cluster = new TestCluster(3).startAll()) {
            RaftNode leader = cluster.awaitLeader();
            long term = leader.currentTerm();
            String loner = cluster.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();

            cluster.network.isolate(loner, cluster.ids);
            Thread.sleep(1_000); // several election timeouts
            assertEquals(term, cluster.node(loner).currentTerm(), "pre-vote must not bump the loner's term");

            cluster.network.heal();
            cluster.submit("after");
            cluster.awaitConverged();
            assertTrue(leader.isLeader());
            assertEquals(term, leader.currentTerm());
        }
    }

    @Test
    void acknowledgedCommandsSurviveRandomPartitionsExactlyOnce() throws Exception {
        try (TestCluster cluster = new TestCluster(5).startAll()) {
            cluster.awaitLeader();
            Set<String> acknowledged = Collections.synchronizedSet(new HashSet<>());
            AtomicBoolean stop = new AtomicBoolean();
            Thread client = Thread.ofVirtual().start(() -> {
                int i = 0;
                while (!stop.get()) {
                    String command = "c" + i++;
                    try {
                        RaftNode leader = cluster.running().stream().filter(RaftNode::isLeader).findFirst().orElseThrow();
                        leader.submit(JsonNodeFactory.instance.stringNode(command)).get(500, TimeUnit.MILLISECONDS);
                        acknowledged.add(command);
                    } catch (Exception ignored) {
                        // not acknowledged: may or may not be applied, and each command is sent only once
                    }
                }
            });

            Random random = new Random(42);
            for (int round = 0; round < 15; round++) {
                cluster.network.heal();
                List<String> shuffled = new ArrayList<>(cluster.ids);
                Collections.shuffle(shuffled, random);
                cluster.network.partition(shuffled.subList(0, random.nextInt(3)), cluster.ids);
                Thread.sleep(200);
            }
            cluster.network.heal();
            stop.set(true);
            client.join();

            cluster.awaitLeader();
            cluster.submit("final");
            cluster.awaitConverged();
            List<String> reference = cluster.applied("n1");
            assertEquals(new HashSet<>(reference).size(), reference.size(), "a command was applied twice");
            assertTrue(reference.containsAll(acknowledged), "an acknowledged command was lost");
            assertFalse(acknowledged.isEmpty());
            for (String id : cluster.ids) {
                assertEquals(reference, cluster.applied(id));
            }
            assertNotEquals(0, reference.size());
        }
    }
}
