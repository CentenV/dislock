package dev.centen.dislock.raft;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.JsonNodeFactory;

/** A client command must be traceable across the cluster: propose on the leader, replicate and apply everywhere. */
class RaftTracingTest {

    private final InMemorySpanExporter exporter = InMemorySpanExporter.create();
    private final OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
            .setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build())
            .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
            .build();

    @AfterEach
    void shutdown() {
        sdk.close();
    }

    @Test
    void oneTraceFollowsACommandThroughEveryNode() throws Exception {
        try (TestCluster cluster = new TestCluster(3, TestCluster.FAST, null, new RaftTelemetry(sdk)).startAll()) {
            RaftNode leader = cluster.awaitLeader();
            Span request = sdk.getTracer("test").spanBuilder("client-request").startSpan();
            long index;
            try (Scope ignored = request.makeCurrent()) {
                index = (Long) leader.submit(JsonNodeFactory.instance.stringNode("traced")).get(5, TimeUnit.SECONDS);
            } finally {
                request.end();
            }
            cluster.awaitConverged();
            String traceId = request.getSpanContext().getTraceId();

            await().atMost(TestCluster.WAIT).until(() -> spans(traceId, "raft.apply").size() == 3);
            List<SpanData> propose = spans(traceId, "raft.propose");
            List<SpanData> replicate = spans(traceId, "raft.replicate");
            List<SpanData> apply = spans(traceId, "raft.apply");

            assertEquals(1, propose.size());
            assertEquals(request.getSpanContext().getSpanId(), propose.getFirst().getParentSpanId());
            assertEquals(index, propose.getFirst().getAttributes().get(RaftTelemetry.LOG_INDEX));
            assertEquals(leader.id(), propose.getFirst().getAttributes().get(RaftTelemetry.NODE));
            assertTrue(propose.getFirst().getEvents().stream().anyMatch(e -> e.getName().equals("raft.committed")));

            Set<String> followers = cluster.ids.stream().filter(id -> !id.equals(leader.id())).collect(Collectors.toSet());
            assertEquals(followers, nodes(replicate));
            assertEquals(Set.copyOf(cluster.ids), nodes(apply));
            for (SpanData span : replicate) {
                assertEquals(propose.getFirst().getSpanId(), span.getParentSpanId());
            }
            for (SpanData span : apply) {
                assertEquals(propose.getFirst().getSpanId(), span.getParentSpanId());
                assertEquals(index, span.getAttributes().get(RaftTelemetry.LOG_INDEX));
            }
        }
    }

    @Test
    void heartbeatsAndNoOpsProduceNoReplicationSpans() throws InterruptedException {
        try (TestCluster cluster = new TestCluster(3, TestCluster.FAST, null, new RaftTelemetry(sdk)).startAll()) {
            cluster.awaitLeader();
            Thread.sleep(300); // many heartbeats
            assertTrue(exporter.getFinishedSpanItems().stream()
                    .noneMatch(s -> s.getName().equals("raft.replicate") || s.getName().equals("raft.apply")));
            assertTrue(exporter.getFinishedSpanItems().stream().anyMatch(s -> s.getName().equals("raft.election")));
        }
    }

    @Test
    void readsRefusedByFollowersAreNotRecordedAsFailedReads() {
        try (TestCluster cluster = new TestCluster(3, TestCluster.FAST, null, new RaftTelemetry(sdk)).startAll()) {
            RaftNode leader = cluster.awaitLeader();
            RaftNode follower = cluster.running().stream().filter(n -> !n.isLeader()).findFirst().orElseThrow();
            assertThrows(NotLeaderException.class, () -> follower.readIndex(Duration.ofSeconds(1)));
            leader.readIndex(Duration.ofSeconds(2));

            List<SpanData> reads = exporter.getFinishedSpanItems().stream()
                    .filter(s -> s.getName().equals("raft.read_index")).toList();
            assertEquals(1, reads.size());
            assertEquals(leader.id(), reads.getFirst().getAttributes().get(RaftTelemetry.NODE));
            assertEquals(StatusCode.UNSET, reads.getFirst().getStatus().getStatusCode());
        }
    }

    private List<SpanData> spans(String traceId, String name) {
        return exporter.getFinishedSpanItems().stream()
                .filter(s -> s.getTraceId().equals(traceId) && s.getName().equals(name))
                .toList();
    }

    private static Set<String> nodes(List<SpanData> spans) {
        return spans.stream().map(s -> s.getAttributes().get(RaftTelemetry.NODE)).collect(Collectors.toSet());
    }
}
