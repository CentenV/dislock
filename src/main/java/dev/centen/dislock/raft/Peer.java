package dev.centen.dislock.raft;

import java.util.Objects;

/**
 * A member of the Raft cluster: its stable identifier and the base URL of its REST endpoint.
 */
public record Peer(String id, String url) {

    public Peer {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("peer id must not be blank");
        }
        Objects.requireNonNull(url, "url");
        while (url.endsWith("/")) {
            url = url.substring(0, url.length() - 1);
        }
    }
}
