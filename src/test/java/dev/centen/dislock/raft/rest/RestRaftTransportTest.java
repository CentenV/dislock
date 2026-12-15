package dev.centen.dislock.raft.rest;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.centen.dislock.raft.Peer;
import dev.centen.dislock.raft.message.InstallSnapshotRequest;
import io.opentelemetry.api.OpenTelemetry;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import java.io.IOException;
import java.net.URL;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeFactory;

/** The real transport against a real node: the cluster secret, and a snapshot larger than Quarkus' default limit. */
@QuarkusTest
@TestProfile(RestRaftTransportTest.WithSecret.class)
class RestRaftTransportTest {

    @TestHTTPResource("/")
    URL url;

    @Test
    void onlyMembersWithTheSecretGetThroughEvenWithALargeSnapshot() {
        // Term 0 is stale, so the node reads and answers the request without applying it.
        InstallSnapshotRequest large = new InstallSnapshotRequest(0, "n1", 1, 1,
                JsonNodeFactory.instance.stringNode("x".repeat(11_000_000)));
        assertDoesNotThrow(() -> send("s3cret", large));
        IOException refused = assertThrows(IOException.class,
                () -> send("wrong", new InstallSnapshotRequest(0, "n1", 1, 1, null)));
        assertTrue(refused.getMessage().endsWith("HTTP 401"), refused.getMessage());
    }

    private void send(String secret, InstallSnapshotRequest request) throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            new RestRaftTransport(client, JsonMapper.builder().build(), Optional.of(secret), Duration.ofSeconds(10),
                    Duration.ofSeconds(10), OpenTelemetry.noop())
                    .installSnapshot(new Peer("n1", url.toString()), request);
        }
    }

    public static class WithSecret implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("dislock.raft.secret", "s3cret");
        }
    }
}
