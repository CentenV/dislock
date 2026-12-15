package dev.centen.dislock.raft.rest;

import dev.centen.dislock.config.DislockConfig;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.Provider;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;

/**
 * Rejects consensus traffic that does not carry the cluster's shared secret, when one is configured
 * ({@code dislock.raft.secret}). Without it, anybody who can reach a node could forge votes or log entries.
 *
 * <p>{@code @ApplicationScoped} because RESTEasy builds its filters during static init, before runtime config
 * mappings exist: it then only gets a client proxy, and the bean (with its {@link DislockConfig}) is created on the
 * first request.
 */
@ApplicationScoped
@Provider
@ClusterInternal
public class ClusterSecretFilter implements ContainerRequestFilter {

    public static final String HEADER = "X-Dislock-Cluster-Secret";

    @Inject
    DislockConfig config;

    @Override
    public void filter(ContainerRequestContext request) {
        config.raft().secret().ifPresent(secret -> {
            String presented = request.getHeaderString(HEADER);
            if (presented == null || !MessageDigest.isEqual(secret.getBytes(StandardCharsets.UTF_8),
                    presented.getBytes(StandardCharsets.UTF_8))) {
                request.abortWith(Response.status(Response.Status.UNAUTHORIZED)
                        .type(MediaType.APPLICATION_JSON)
                        .entity(Map.of("error", "UNAUTHORIZED", "message", "missing or wrong cluster secret"))
                        .build());
            }
        });
    }
}
