package dev.centen.dislock.api;

import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.UriInfo;

/** What is needed to replay a client request on the leader. */
record Inbound(String method, String pathAndQuery, HttpHeaders headers, byte[] body) {

    static Inbound of(String method, UriInfo uri, HttpHeaders headers, byte[] body) {
        String query = uri.getRequestUri().getRawQuery();
        return new Inbound(method, uri.getRequestUri().getRawPath() + (query == null ? "" : "?" + query), headers, body);
    }

    String header(String name) {
        return headers.getHeaderString(name);
    }
}
