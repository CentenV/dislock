package dev.centen.dislock.api;

import dev.centen.dislock.config.DislockConfig;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.container.ContainerResponseFilter;
import jakarta.ws.rs.ext.Provider;

/**
 * Tells clients which node produced a response (useful to see forwarding at work).
 *
 * <p>{@code @ApplicationScoped} because RESTEasy builds its filters during static init, before runtime config
 * mappings exist: it then only gets a client proxy, and the bean (with its {@link DislockConfig}) is created on the
 * first request.
 */
@ApplicationScoped
@Provider
public class NodeHeaderFilter implements ContainerResponseFilter {

    public static final String NODE_HEADER = "X-Dislock-Node";

    @Inject
    DislockConfig config;

    @Override
    public void filter(ContainerRequestContext request, ContainerResponseContext response) {
        if (!response.getHeaders().containsKey(NODE_HEADER)) {
            response.getHeaders().putSingle(NODE_HEADER, config.nodeId());
        }
    }
}
