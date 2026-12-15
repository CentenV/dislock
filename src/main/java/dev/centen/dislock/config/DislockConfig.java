package dev.centen.dislock.config;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import java.time.Duration;
import java.util.Optional;

/** Configuration under the {@code dislock.} prefix; see {@code application.properties} for documentation. */
@ConfigMapping(prefix = "dislock")
public interface DislockConfig {

    /** This node's id; must appear in {@link #cluster()}. */
    @WithDefault("n1")
    String nodeId();

    /**
     * All members as {@code id=url} pairs separated by commas, this node included. Unset means a single-node cluster
     * reachable at {@code http://localhost:<quarkus.http.port>}.
     */
    Optional<String> cluster();

    Raft raft();

    Client client();

    interface Raft {

        /** {@code file} (durable, required for Raft's safety across crashes) or {@code memory} (tests only). */
        @WithDefault("file")
        StorageType storage();

        /** Directory for the {@code file} storage. */
        @WithDefault("data/${dislock.node-id}")
        String dataDir();

        /** fsync log and metadata writes. Disabling it trades crash safety for speed. */
        @WithDefault("true")
        boolean fsync();

        @WithDefault("100ms")
        Duration heartbeatInterval();

        @WithDefault("1s")
        Duration electionTimeoutMin();

        @WithDefault("2s")
        Duration electionTimeoutMax();

        @WithDefault("10ms")
        Duration tickInterval();

        /** Timeout of vote and append requests between peers. */
        @WithDefault("500ms")
        Duration rpcTimeout();

        /** Timeout of snapshot transfers between peers. */
        @WithDefault("10s")
        Duration snapshotTimeout();

        @WithDefault("256")
        int maxEntriesPerRequest();

        /** Applied entries kept in the log before it is compacted into a snapshot. */
        @WithDefault("1000")
        long snapshotThreshold();

        @WithDefault("true")
        boolean preVote();

        @WithDefault("true")
        boolean checkQuorum();

        /** Shared secret required on {@code /raft/votes|entries|snapshot}; unset disables the check. */
        Optional<String> secret();

        enum StorageType { FILE, MEMORY }
    }

    interface Client {

        /** How long a client request may wait for its command to commit or its read to be confirmed. */
        @WithDefault("5s")
        Duration requestTimeout();

        /** What a follower does with requests that need the leader. */
        @WithDefault("forward")
        FollowerMode followerMode();

        enum FollowerMode {
            /** Proxy the request to the leader and relay its answer. */
            FORWARD,
            /** Answer 307 Temporary Redirect with the leader's URL. */
            REDIRECT
        }
    }
}
