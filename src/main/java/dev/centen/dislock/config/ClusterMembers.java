package dev.centen.dislock.config;

import dev.centen.dislock.raft.Peer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Parses {@code dislock.cluster}: {@code n1=http://host1:8080,n2=http://host2:8080,...}. */
public final class ClusterMembers {

    private ClusterMembers() {
    }

    public static List<Peer> parse(Optional<String> spec, String selfId, int httpPort) {
        if (spec.isEmpty() || spec.get().isBlank()) {
            return List.of(new Peer(selfId, "http://localhost:" + httpPort));
        }
        List<Peer> members = new ArrayList<>();
        for (String item : spec.get().split(",")) {
            String trimmed = item.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq == trimmed.length() - 1) {
                throw new IllegalArgumentException("invalid dislock.cluster entry '" + trimmed + "', expected id=url");
            }
            members.add(new Peer(trimmed.substring(0, eq).trim(), trimmed.substring(eq + 1).trim()));
        }
        if (members.stream().noneMatch(p -> p.id().equals(selfId))) {
            throw new IllegalArgumentException("dislock.node-id '" + selfId + "' is missing from dislock.cluster");
        }
        return members;
    }
}
