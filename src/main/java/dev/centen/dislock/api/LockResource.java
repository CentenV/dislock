package dev.centen.dislock.api;

import dev.centen.dislock.config.DislockConfig;
import dev.centen.dislock.config.RaftBootstrap;
import dev.centen.dislock.lock.Lock;
import dev.centen.dislock.lock.LockCommand;
import dev.centen.dislock.lock.LockError;
import dev.centen.dislock.lock.LockKind;
import dev.centen.dislock.lock.LockResult;
import dev.centen.dislock.lock.LockService;
import dev.centen.dislock.lock.PoolLock;
import dev.centen.dislock.raft.NotLeaderException;
import dev.centen.dislock.raft.Peer;
import dev.centen.dislock.raft.RaftNode;
import io.opentelemetry.api.trace.Span;
import io.smallrye.common.annotation.RunOnVirtualThread;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.EntityTag;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * The lock store's REST API.
 *
 * <pre>
 * GET    /locks[?kind=pool|singleSimple][&amp;stale=true]   list locks
 * POST   /locks                                         create a lock from a document (409 if the key exists)
 * GET    /locks/{key}[?stale=true]                      read a lock
 * PUT    /locks/{key}                                   create or replace (If-Match / If-None-Match supported)
 * DELETE /locks/{key}                                   delete (If-Match supported)
 * POST   /locks/{key}/lock                              singleSimple: lock   (409 ALREADY_LOCKED if locked)
 * POST   /locks/{key}/unlock                            singleSimple: unlock (409 NOT_LOCKED; If-Match supported)
 * GET    /locks/{key}/pool                              pool: list holders
 * POST   /locks/{key}/pool                              pool: join with a generated holder UUID (201 + Location)
 * PUT    /locks/{key}/pool/{holder}                     pool: join as {holder} (201 new, 200 if already holding)
 * DELETE /locks/{key}/pool/{holder}                     pool: leave
 * </pre>
 *
 * Bodies are YAML (as in the samples) or JSON; responses follow {@code Accept}. Mutations accept an
 * {@code Idempotency-Key} header that makes retries return the original result. Every node serves every endpoint:
 * followers send writes and linearizable reads to the leader; {@code stale=true} reads are answered locally.
 */
@Path("/locks")
@Produces({MediaType.APPLICATION_JSON, YamlBodyWriter.APPLICATION_YAML, YamlBodyWriter.APPLICATION_X_YAML,
        YamlBodyWriter.TEXT_YAML})
public class LockResource {

    public static final String IDEMPOTENCY_KEY = "Idempotency-Key";

    @Inject
    LockService service;

    @Inject
    RaftNode node;

    @Inject
    LeaderRouter router;

    @Inject
    DislockConfig config;

    // ============================================================================================ locks

    @GET
    @RunOnVirtualThread
    public Response list(@QueryParam("kind") String kind, @QueryParam("stale") boolean stale,
                         @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("list", null);
        Optional<LockKind> filter = Optional.ofNullable(kind).map(k -> LockKind.fromWireName(k).orElseThrow(() ->
                ApiException.badRequest("unknown kind '" + k + "'; expected singleSimple or pool")));
        return withLeader(Inbound.of("GET", uri, headers, null), () -> {
            List<LockDocument> documents = service.list(stale).stream()
                    .filter(lock -> filter.isEmpty() || lock.kind() == filter.get())
                    .map(LockDocuments::render)
                    .toList();
            return Response.ok(documents).build();
        });
    }

    @POST
    @Consumes(MediaType.WILDCARD)
    @RunOnVirtualThread
    public Response create(byte[] body, @HeaderParam(IDEMPOTENCY_KEY) String idempotencyKey,
                           @Context UriInfo uri, @Context HttpHeaders headers) {
        Lock lock = LockDocuments.toLock(LockDocuments.parse(body, headers.getMediaType()), null);
        trace("create", lock.key());
        Inbound in = Inbound.of("POST", uri, headers, body);
        return withLeader(in, () -> respond(service.execute(new LockCommand.Put(request(in, idempotencyKey), lock,
                true, null, null)), () -> URI.create("/locks/" + lock.key())));
    }

    @GET
    @Path("{key}")
    @RunOnVirtualThread
    public Response get(@PathParam("key") String key, @QueryParam("stale") boolean stale,
                        @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("get", key);
        return withLeader(Inbound.of("GET", uri, headers, null), () -> {
            Lock lock = service.get(key, stale).orElseThrow(() -> ApiException.notFound("lock " + key + " does not exist"));
            return document(lock, null).build();
        });
    }

    @PUT
    @Path("{key}")
    @Consumes(MediaType.WILDCARD)
    @RunOnVirtualThread
    public Response put(@PathParam("key") String key, byte[] body, @HeaderParam("If-Match") String ifMatch,
                        @HeaderParam("If-None-Match") String ifNoneMatch,
                        @HeaderParam(IDEMPOTENCY_KEY) String idempotencyKey,
                        @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("put", key);
        Lock lock = LockDocuments.toLock(LockDocuments.parse(body, headers.getMediaType()), LockDocuments.key(key));
        Boolean expectExists = null;
        Long expectedRevision = null;
        if ("*".equals(trim(ifMatch))) {
            expectExists = true;
        } else if (ifMatch != null) {
            expectedRevision = revision(ifMatch);
        }
        if (ifNoneMatch != null) {
            if (!"*".equals(trim(ifNoneMatch))) {
                throw ApiException.badRequest("only 'If-None-Match: *' is supported");
            }
            expectExists = false;
        }
        Inbound in = Inbound.of("PUT", uri, headers, body);
        Boolean exists = expectExists;
        Long revision = expectedRevision;
        return withLeader(in, () -> respond(service.execute(new LockCommand.Put(request(in, idempotencyKey), lock,
                false, revision, exists)), () -> URI.create("/locks/" + key)));
    }

    @DELETE
    @Path("{key}")
    @RunOnVirtualThread
    public Response delete(@PathParam("key") String key, @HeaderParam("If-Match") String ifMatch,
                           @HeaderParam(IDEMPOTENCY_KEY) String idempotencyKey,
                           @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("delete", key);
        Long expectedRevision = ifMatchRevision(ifMatch);
        Inbound in = Inbound.of("DELETE", uri, headers, null);
        return withLeader(in, () -> respond(service.execute(
                new LockCommand.Delete(request(in, idempotencyKey), key, expectedRevision)), null));
    }

    // ============================================================================================ singleSimple

    @POST
    @Path("{key}/lock")
    @RunOnVirtualThread
    public Response lock(@PathParam("key") String key, @HeaderParam(IDEMPOTENCY_KEY) String idempotencyKey,
                         @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("lock", key);
        Inbound in = Inbound.of("POST", uri, headers, null);
        return withLeader(in, () -> respond(service.execute(new LockCommand.Acquire(request(in, idempotencyKey), key)), null));
    }

    @POST
    @Path("{key}/unlock")
    @RunOnVirtualThread
    public Response unlock(@PathParam("key") String key, @HeaderParam("If-Match") String ifMatch,
                           @HeaderParam(IDEMPOTENCY_KEY) String idempotencyKey,
                           @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("unlock", key);
        Long expectedRevision = ifMatchRevision(ifMatch);
        Inbound in = Inbound.of("POST", uri, headers, null);
        return withLeader(in, () -> respond(service.execute(
                new LockCommand.Release(request(in, idempotencyKey), key, expectedRevision)), null));
    }

    // ============================================================================================ pool

    @GET
    @Path("{key}/pool")
    @RunOnVirtualThread
    public Response holders(@PathParam("key") String key, @QueryParam("stale") boolean stale,
                            @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("holders", key);
        return withLeader(Inbound.of("GET", uri, headers, null), () -> {
            Lock lock = service.get(key, stale).orElseThrow(() -> ApiException.notFound("lock " + key + " does not exist"));
            if (!(lock instanceof PoolLock pool)) {
                throw new ApiException(409, LockError.WRONG_KIND.name(), key + " is a " + lock.kind().wireName() + " lock");
            }
            return Response.ok(pool.pool()).tag(etag(pool)).build();
        });
    }

    @POST
    @Path("{key}/pool")
    @RunOnVirtualThread
    public Response join(@PathParam("key") String key, @HeaderParam(IDEMPOTENCY_KEY) String idempotencyKey,
                         @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("join", key);
        Inbound in = Inbound.of("POST", uri, headers, null);
        return withLeader(in, () -> {
            String holder = UUID.randomUUID().toString();
            LockResult result = service.execute(new LockCommand.Join(request(in, idempotencyKey), key, holder));
            return respond(result, () -> URI.create("/locks/" + key + "/pool/" + result.holder()));
        });
    }

    @PUT
    @Path("{key}/pool/{holder}")
    @RunOnVirtualThread
    public Response joinAs(@PathParam("key") String key, @PathParam("holder") String holder,
                           @HeaderParam(IDEMPOTENCY_KEY) String idempotencyKey,
                           @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("join", key);
        String id = LockDocuments.holderId(holder);
        Inbound in = Inbound.of("PUT", uri, headers, null);
        return withLeader(in, () -> respond(service.execute(new LockCommand.Join(request(in, idempotencyKey), key, id)),
                () -> URI.create("/locks/" + key + "/pool/" + id)));
    }

    @DELETE
    @Path("{key}/pool/{holder}")
    @RunOnVirtualThread
    public Response leave(@PathParam("key") String key, @PathParam("holder") String holder,
                          @HeaderParam(IDEMPOTENCY_KEY) String idempotencyKey,
                          @Context UriInfo uri, @Context HttpHeaders headers) {
        trace("leave", key);
        String id = LockDocuments.holderId(holder);
        Inbound in = Inbound.of("DELETE", uri, headers, null);
        return withLeader(in, () -> respond(service.execute(new LockCommand.Leave(request(in, idempotencyKey), key, id)), null));
    }

    // ============================================================================================ helpers

    /** Runs {@code action} here if this node leads; otherwise hands the request to the leader. */
    private Response withLeader(Inbound request, Supplier<Response> action) {
        try {
            return action.get();
        } catch (NotLeaderException e) {
            Optional<Peer> leader = e.leaderId() != null
                    ? Optional.ofNullable(node.members().get(e.leaderId()))
                    : node.awaitLeader(RaftBootstrap.leaderWait(config));
            if (leader.isPresent() && leader.get().id().equals(node.id())) {
                return action.get(); // we won the election we were waiting for
            }
            Span.current().setAttribute("dislock.routed_to", leader.map(Peer::id).orElse("none"));
            return router.route(leader, request);
        }
    }

    private Response respond(LockResult result, Supplier<URI> location) {
        Span span = Span.current();
        span.setAttribute("lock.outcome", result.error() != null ? result.error().name() : result.outcome().name());
        if (result.lock() != null) {
            span.setAttribute("lock.revision", result.lock().revision());
        }
        return switch (result.outcome()) {
            case OK -> document(result.lock(), result.holder()).build();
            case CREATED -> {
                Response.ResponseBuilder builder = document(result.lock(), result.holder()).status(Response.Status.CREATED);
                yield location == null ? builder.build() : builder.location(location.get()).build();
            }
            case DELETED -> Response.noContent().build();
            case REJECTED -> throw new ApiException(status(result.error()), result.error().name(), result.message());
        };
    }

    private static Response.ResponseBuilder document(Lock lock, String holder) {
        return Response.ok(LockDocuments.render(lock, holder)).tag(etag(lock));
    }

    private static EntityTag etag(Lock lock) {
        return new EntityTag(Long.toString(lock.revision()));
    }

    static int status(LockError error) {
        return switch (error) {
            case NOT_FOUND, NOT_A_HOLDER -> 404;
            case PRECONDITION_FAILED -> 412;
            case IDEMPOTENCY_KEY_REUSED -> 422;
            case INVALID_COMMAND -> 400;
            case LOCK_EXISTS, ALREADY_LOCKED, NOT_LOCKED, POOL_EXHAUSTED, WRONG_KIND -> 409;
        };
    }

    /** Identifies the client request for exactly-once retries: the key plus a digest of what it was used for. */
    private static LockCommand.Request request(Inbound in, String idempotencyKey) {
        if (idempotencyKey == null) {
            return null;
        }
        if (idempotencyKey.isBlank() || idempotencyKey.length() > 255) {
            throw ApiException.badRequest(IDEMPOTENCY_KEY + " must be 1-255 characters");
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update((in.method() + " " + in.pathAndQuery() + "\n" + in.header("If-Match") + "\n"
                    + in.header("If-None-Match") + "\n").getBytes(StandardCharsets.UTF_8));
            if (in.body() != null) {
                digest.update(in.body());
            }
            return new LockCommand.Request(idempotencyKey, HexFormat.of().formatHex(digest.digest()));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The revision an {@code If-Match} header demands, or null if any will do. */
    private static Long ifMatchRevision(String header) {
        return header == null || "*".equals(trim(header)) ? null : revision(header);
    }

    private static long revision(String header) {
        String value = trim(header);
        if (value.startsWith("W/")) {
            value = value.substring(2);
        }
        if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
            value = value.substring(1, value.length() - 1);
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw ApiException.badRequest("If-Match must be a revision ETag such as \"42\", got " + header);
        }
    }

    private static String trim(String value) {
        return value == null ? null : value.trim();
    }

    private static void trace(String operation, String key) {
        Span span = Span.current();
        span.setAttribute("lock.operation", operation);
        if (key != null) {
            span.setAttribute("lock.key", key);
        }
    }
}
