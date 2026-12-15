package dev.centen.dislock.raft.rest;

import dev.centen.dislock.raft.Peer;
import dev.centen.dislock.raft.RaftTelemetry;
import dev.centen.dislock.raft.RaftTransport;
import dev.centen.dislock.raft.message.AppendEntriesRequest;
import dev.centen.dislock.raft.message.AppendEntriesResponse;
import dev.centen.dislock.raft.message.InstallSnapshotRequest;
import dev.centen.dislock.raft.message.InstallSnapshotResponse;
import dev.centen.dislock.raft.message.VoteRequest;
import dev.centen.dislock.raft.message.VoteResponse;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapPropagator;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * Client side of the REST transport: sends Raft messages to peers' {@link RaftResource} with the JDK HTTP client.
 *
 * <p>Votes and snapshot transfers get OpenTelemetry client spans and W3C {@code traceparent} headers (they are rare
 * and worth seeing). AppendEntries is deliberately not traced at the HTTP level: heartbeats would flood the
 * backend, and replication of traced commands is already visible through the per-entry {@code raft.replicate}
 * spans.
 */
public final class RestRaftTransport implements RaftTransport {

    private static final AttributeKey<String> URL = AttributeKey.stringKey("url.full");
    private static final AttributeKey<Long> STATUS = AttributeKey.longKey("http.response.status_code");

    private final HttpClient client;
    private final ObjectMapper mapper;
    private final Optional<String> secret;
    private final Duration rpcTimeout;
    private final Duration snapshotTimeout;
    private final Tracer tracer;
    private final TextMapPropagator propagator;

    public RestRaftTransport(HttpClient client, ObjectMapper mapper, Optional<String> secret, Duration rpcTimeout,
                             Duration snapshotTimeout, OpenTelemetry openTelemetry) {
        this.client = client;
        this.mapper = mapper;
        this.secret = secret;
        this.rpcTimeout = rpcTimeout;
        this.snapshotTimeout = snapshotTimeout;
        this.tracer = openTelemetry.getTracer(RaftTelemetry.INSTRUMENTATION_SCOPE);
        this.propagator = openTelemetry.getPropagators().getTextMapPropagator();
    }

    @Override
    public VoteResponse requestVote(Peer peer, VoteRequest request) throws IOException, InterruptedException {
        Span span = tracer.spanBuilder(request.preVote() ? "raft.pre_vote" : "raft.request_vote")
                .setSpanKind(SpanKind.CLIENT)
                .setAttribute(RaftTelemetry.PEER, peer.id())
                .setAttribute(RaftTelemetry.TERM, request.term())
                .startSpan();
        try (Scope ignored = span.makeCurrent()) {
            VoteResponse response = send(peer, "POST", "/raft/votes", request, VoteResponse.class, rpcTimeout, span);
            span.setAttribute("raft.vote.granted", response.voteGranted());
            return response;
        } catch (IOException | RuntimeException e) {
            RaftTelemetry.fail(span, e);
            throw e;
        } finally {
            span.end();
        }
    }

    @Override
    public AppendEntriesResponse appendEntries(Peer peer, AppendEntriesRequest request) throws IOException, InterruptedException {
        return send(peer, "POST", "/raft/entries", request, AppendEntriesResponse.class, rpcTimeout, null);
    }

    @Override
    public InstallSnapshotResponse installSnapshot(Peer peer, InstallSnapshotRequest request) throws IOException, InterruptedException {
        Span span = tracer.spanBuilder("raft.install_snapshot")
                .setSpanKind(SpanKind.CLIENT)
                .setAttribute(RaftTelemetry.PEER, peer.id())
                .setAttribute(RaftTelemetry.TERM, request.term())
                .setAttribute(RaftTelemetry.LOG_INDEX, request.lastIncludedIndex())
                .startSpan();
        try (Scope ignored = span.makeCurrent()) {
            return send(peer, "PUT", "/raft/snapshot", request, InstallSnapshotResponse.class, snapshotTimeout, span);
        } catch (IOException | RuntimeException e) {
            RaftTelemetry.fail(span, e);
            throw e;
        } finally {
            span.end();
        }
    }

    private <T> T send(Peer peer, String method, String path, Object body, Class<T> responseType, Duration timeout,
                       Span span) throws IOException, InterruptedException {
        URI uri = URI.create(peer.url() + path);
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofByteArray(mapper.writeValueAsBytes(body)));
        secret.ifPresent(s -> builder.header(ClusterSecretFilter.HEADER, s));
        if (span != null) {
            span.setAttribute(URL, uri.toString());
            propagator.inject(Context.current(), builder, HttpRequest.Builder::header);
        }
        HttpResponse<byte[]> response = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
        if (span != null) {
            span.setAttribute(STATUS, (long) response.statusCode());
        }
        if (response.statusCode() != 200) {
            throw new IOException(method + " " + uri + " answered HTTP " + response.statusCode());
        }
        try {
            return mapper.readValue(response.body(), responseType);
        } catch (JacksonException e) {
            throw new IOException("unreadable response from " + uri, e);
        }
    }
}
