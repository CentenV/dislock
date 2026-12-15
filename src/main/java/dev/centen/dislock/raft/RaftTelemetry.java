package dev.centen.dislock.raft;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * OpenTelemetry instrumentation of the consensus layer.
 *
 * <p>Tracing follows a client command through the cluster. The leader opens {@code raft.propose} (a child of the
 * request's span) and stores its W3C context in the log entry. Every follower that persists the entry records
 * {@code raft.replicate}, and every node that applies it records {@code raft.apply}, both parented to that stored
 * context. One trace therefore shows the whole life of a command on all nodes, while heartbeats and no-ops (which
 * carry no context) produce no spans. Metrics cover elections, commit latency and the node's position in the log.
 */
public final class RaftTelemetry {

    public static final String INSTRUMENTATION_SCOPE = "dev.centen.dislock.raft";

    public static final AttributeKey<String> NODE = AttributeKey.stringKey("raft.node.id");
    public static final AttributeKey<Long> TERM = AttributeKey.longKey("raft.term");
    public static final AttributeKey<Long> LOG_INDEX = AttributeKey.longKey("raft.log.index");
    public static final AttributeKey<Long> ENTRIES = AttributeKey.longKey("raft.entries");
    public static final AttributeKey<String> PEER = AttributeKey.stringKey("raft.peer.id");
    public static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("raft.outcome");

    private static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            return carrier.keySet();
        }

        @Override
        public String get(Map<String, String> carrier, String key) {
            return carrier == null ? null : carrier.get(key);
        }
    };

    private final Tracer tracer;
    private final Meter meter;
    private final TextMapPropagator propagator;
    private final LongCounter elections;
    private final DoubleHistogram commitDuration;

    public RaftTelemetry(OpenTelemetry openTelemetry) {
        this.tracer = openTelemetry.getTracer(INSTRUMENTATION_SCOPE);
        this.meter = openTelemetry.getMeter(INSTRUMENTATION_SCOPE);
        this.propagator = openTelemetry.getPropagators().getTextMapPropagator();
        this.elections = meter.counterBuilder("dislock.raft.elections")
                .setDescription("Elections started by this node, by outcome")
                .build();
        this.commitDuration = meter.histogramBuilder("dislock.raft.command.duration")
                .setUnit("ms")
                .setDescription("Time from proposing a command on the leader until it is applied there")
                .build();
    }

    public static RaftTelemetry noop() {
        return new RaftTelemetry(OpenTelemetry.noop());
    }

    public Tracer tracer() {
        return tracer;
    }

    // ------------------------------------------------------------------------------------------ propagation

    /** Serialises the span's context for storage in a log entry; {@code null} when tracing is off. */
    public Map<String, String> inject(Span span) {
        if (!span.getSpanContext().isValid()) {
            return null;
        }
        Map<String, String> carrier = new HashMap<>();
        propagator.inject(Context.root().with(span), carrier, (c, k, v) -> c.put(k, v));
        return carrier.isEmpty() ? null : carrier;
    }

    private Context extract(Map<String, String> carrier) {
        return propagator.extract(Context.root(), carrier, GETTER);
    }

    // ------------------------------------------------------------------------------------------ spans

    /** Started on the leader when a command is appended; ended once it is applied (child of the caller's span). */
    public Span startPropose(String nodeId, long index, long term) {
        return tracer.spanBuilder("raft.propose")
                .setParent(Context.current())
                .setAttribute(NODE, nodeId)
                .setAttribute(LOG_INDEX, index)
                .setAttribute(TERM, term)
                .startSpan();
    }

    /** One {@code raft.replicate} span per traced entry a follower is about to persist. */
    public List<Span> startReplicate(String nodeId, List<LogEntry> entries) {
        List<Span> spans = new ArrayList<>();
        for (LogEntry e : entries) {
            if (e.trace() != null) {
                spans.add(tracer.spanBuilder("raft.replicate")
                        .setParent(extract(e.trace()))
                        .setSpanKind(SpanKind.CONSUMER)
                        .setAttribute(NODE, nodeId)
                        .setAttribute(LOG_INDEX, e.index())
                        .setAttribute(TERM, e.term())
                        .setAttribute(ENTRIES, (long) entries.size())
                        .startSpan());
            }
        }
        return spans;
    }

    /** {@code raft.apply} for a traced entry, or {@code null} if the entry carries no trace context. */
    public Span startApply(String nodeId, LogEntry entry) {
        if (entry.trace() == null) {
            return null;
        }
        return tracer.spanBuilder("raft.apply")
                .setParent(extract(entry.trace()))
                .setAttribute(NODE, nodeId)
                .setAttribute(LOG_INDEX, entry.index())
                .setAttribute(TERM, entry.term())
                .startSpan();
    }

    public Span startReadIndex(String nodeId) {
        return tracer.spanBuilder("raft.read_index")
                .setParent(Context.current())
                .setAttribute(NODE, nodeId)
                .startSpan();
    }

    /** Root span of an election; vote requests become its children. */
    public Span startElection(String nodeId, long term) {
        return tracer.spanBuilder("raft.election")
                .setNoParent()
                .setAttribute(NODE, nodeId)
                .setAttribute(TERM, term)
                .startSpan();
    }

    public void endElection(Span span, String outcome) {
        if (span != null) {
            span.setAttribute(OUTCOME, outcome);
            span.end();
            elections.add(1, Attributes.of(OUTCOME, outcome));
        }
    }

    public static void fail(Span span, Throwable error) {
        if (span != null) {
            span.recordException(error);
            span.setStatus(StatusCode.ERROR, error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage());
        }
    }

    public static void endAll(List<Span> spans) {
        spans.forEach(Span::end);
    }

    // ------------------------------------------------------------------------------------------ metrics

    public void recordCommandDuration(long startNanos, String outcome) {
        commitDuration.record((System.nanoTime() - startNanos) / 1_000_000.0, Attributes.of(OUTCOME, outcome));
    }

    /** Registers observable gauges for the node; close the returned handles when the node stops. */
    public List<AutoCloseable> registerGauges(String nodeId, LongSupplier term, LongSupplier commitIndex,
                                              LongSupplier lastApplied, BooleanSupplier leader) {
        Attributes attributes = Attributes.of(NODE, nodeId);
        return List.of(
                meter.gaugeBuilder("dislock.raft.term").ofLongs()
                        .setDescription("Current Raft term")
                        .buildWithCallback(m -> m.record(term.getAsLong(), attributes)),
                meter.gaugeBuilder("dislock.raft.commit_index").ofLongs()
                        .setDescription("Highest log index known to be committed")
                        .buildWithCallback(m -> m.record(commitIndex.getAsLong(), attributes)),
                meter.gaugeBuilder("dislock.raft.last_applied").ofLongs()
                        .setDescription("Highest log index applied to the lock store")
                        .buildWithCallback(m -> m.record(lastApplied.getAsLong(), attributes)),
                meter.gaugeBuilder("dislock.raft.leader").ofLongs()
                        .setDescription("1 while this node is the leader, 0 otherwise")
                        .buildWithCallback(m -> m.record(leader.getAsBoolean() ? 1 : 0, attributes)));
    }
}
