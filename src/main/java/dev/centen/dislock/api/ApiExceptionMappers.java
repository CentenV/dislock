package dev.centen.dislock.api;

import dev.centen.dislock.raft.CommandDroppedException;
import dev.centen.dislock.raft.NotLeaderException;
import dev.centen.dislock.raft.RaftException;
import dev.centen.dislock.raft.RaftTimeoutException;
import io.opentelemetry.api.trace.Span;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import org.jboss.resteasy.reactive.server.ServerExceptionMapper;

/** Maps API and consensus errors to HTTP responses (in YAML when the client asked for YAML). */
public class ApiExceptionMappers {

    @ServerExceptionMapper
    public Response api(ApiException e, HttpHeaders headers) {
        return error(e.status(), e.code(), e.getMessage(), headers);
    }

    @ServerExceptionMapper
    public Response raft(RaftException e, HttpHeaders headers) {
        Span.current().recordException(e);
        Response response = switch (e) {
            case NotLeaderException n -> error(503, "NOT_LEADER", n.getMessage(), headers);
            case RaftTimeoutException t -> error(503, "TIMEOUT", t.getMessage(), headers);
            case CommandDroppedException d -> error(503, "LEADERSHIP_LOST", d.getMessage(), headers);
            default -> error(503, "UNAVAILABLE", e.getMessage(), headers);
        };
        return Response.fromResponse(response).header("Retry-After", "1").build();
    }

    static Response error(int status, String code, String message, HttpHeaders headers) {
        return Response.status(status)
                .type(YamlBodyWriter.prefersYaml(headers) ? YamlBodyWriter.APPLICATION_YAML : "application/json")
                .entity(new ErrorBody(code, message))
                .build();
    }
}
