package dev.centen.dislock.api;

import dev.centen.dislock.config.DislockConfig;
import dev.centen.dislock.raft.Peer;
import dev.centen.dislock.raft.RaftNode;
import dev.centen.dislock.raft.RaftTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapPropagator;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Optional;

/**
 * Sends requests that need the leader to the leader, as configured by {@code dislock.client.follower-mode}: forward
 * (proxy and relay the answer) or redirect (307 with the leader's URL). Forwarded requests carry the trace context,
 * so the leader's handling appears in the same trace as the follower's.
 */
@Singleton
public class LeaderRouter {

    public static final String FORWARDED_BY = "X-Dislock-Forwarded-By";
    private static final List<String> REQUEST_HEADERS =
            List.of("Content-Type", "Accept", "If-Match", "If-None-Match", LockResource.IDEMPOTENCY_KEY);
    private static final List<String> RESPONSE_HEADERS =
            List.of("Content-Type", "ETag", "Location", "Retry-After", NodeHeaderFilter.NODE_HEADER);

    private final RaftNode node;
    private final HttpClient client;
    private final DislockConfig config;
    private final Tracer tracer;
    private final TextMapPropagator propagator;

    @Inject
    public LeaderRouter(RaftNode node, HttpClient client, DislockConfig config, OpenTelemetry openTelemetry) {
        this.node = node;
        this.client = client;
        this.config = config;
        this.tracer = openTelemetry.getTracer("dev.centen.dislock.api");
        this.propagator = openTelemetry.getPropagators().getTextMapPropagator();
    }

    Response route(Optional<Peer> leader, Inbound request) {
        if (request.header(FORWARDED_BY) != null) {
            // Already forwarded once: leadership moved meanwhile. Let the client retry rather than bounce around.
            return unavailable("NOT_LEADER", "leadership changed while forwarding; retry", request);
        }
        if (leader.isEmpty()) {
            return unavailable("NO_LEADER", "no leader is elected at the moment; retry shortly", request);
        }
        Peer target = leader.get();
        if (config.client().followerMode() == DislockConfig.Client.FollowerMode.REDIRECT) {
            return Response.temporaryRedirect(URI.create(target.url() + request.pathAndQuery())).build();
        }
        return forward(target, request);
    }

    private Response forward(Peer leader, Inbound request) {
        URI uri = URI.create(leader.url() + request.pathAndQuery());
        Span span = tracer.spanBuilder("dislock.forward")
                .setSpanKind(SpanKind.CLIENT)
                .setAttribute(RaftTelemetry.NODE, node.id())
                .setAttribute(RaftTelemetry.PEER, leader.id())
                .setAttribute("http.request.method", request.method())
                .setAttribute("url.full", uri.toString())
                .startSpan();
        try (Scope ignored = span.makeCurrent()) {
            HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                    .timeout(config.client().requestTimeout().plusSeconds(1))
                    .method(request.method(), request.body() == null || request.body().length == 0
                            ? HttpRequest.BodyPublishers.noBody()
                            : HttpRequest.BodyPublishers.ofByteArray(request.body()))
                    .header(FORWARDED_BY, node.id());
            for (String name : REQUEST_HEADERS) {
                String value = request.header(name);
                if (value != null) {
                    builder.header(name, value);
                }
            }
            propagator.inject(Context.current(), builder, HttpRequest.Builder::header);
            HttpResponse<byte[]> response = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            span.setAttribute("http.response.status_code", (long) response.statusCode());
            Response.ResponseBuilder relayed = Response.status(response.statusCode());
            for (String name : RESPONSE_HEADERS) {
                response.headers().firstValue(name).ifPresent(value -> relayed.header(name,
                        name.equals("Location") ? relativize(value, leader) : value));
            }
            if (response.body().length > 0) {
                relayed.entity(response.body());
            }
            return relayed.build();
        } catch (IOException e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR, "leader unreachable");
            return unavailable("LEADER_UNREACHABLE", "the leader " + leader.id() + " could not be reached: " + e.getMessage(), request);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return unavailable("UNAVAILABLE", "interrupted while forwarding", request);
        } finally {
            span.end();
        }
    }

    /** The leader's absolute Location names the same resource on every node; hand back a relative one. */
    private static String relativize(String location, Peer leader) {
        return location.startsWith(leader.url()) ? location.substring(leader.url().length()) : location;
    }

    private static Response unavailable(String code, String message, Inbound request) {
        return Response.fromResponse(ApiExceptionMappers.error(503, code, message, request.headers()))
                .header("Retry-After", "1")
                .build();
    }
}
