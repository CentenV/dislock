package dev.centen.dislock.api;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.containsString;

import com.sun.net.httpserver.HttpServer;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import io.quarkus.test.common.TestResourceScope;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.config.EncoderConfig;
import io.restassured.http.ContentType;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A follower forwards writes to the leader and relays the answer. The leader (n2) is a fake that echoes what it
 * received, so the test sees exactly what the follower (this node, n1) sent on.
 */
@QuarkusTest
@WithTestResource(value = FollowerForwardingTest.FakeLeader.class, scope = TestResourceScope.RESTRICTED_TO_CLASS)
class FollowerForwardingTest {

    @BeforeAll
    static void sendYamlAsText() {
        RestAssured.config = RestAssured.config()
                .encoderConfig(EncoderConfig.encoderConfig().encodeContentTypeAs("application/yaml", ContentType.TEXT));
    }

    @Test
    void writesSentToAFollowerReachTheLeaderUnchanged() throws IOException {
        // Make n1 follow the fake n2.
        given().contentType("application/json")
                .body("{\"term\":1,\"leaderId\":\"n2\",\"prevLogIndex\":0,\"prevLogTerm\":0,\"entries\":[],\"leaderCommit\":0}")
                .when().post("/raft/entries")
                .then().statusCode(200);

        String body = Files.readString(Path.of("sample_singleSimple_lock_2.yaml"));
        given().contentType("application/yaml").header("Idempotency-Key", "k1").body(body)
                .when().post("/locks")
                .then().statusCode(201)
                .header("ETag", "\"7\"")
                .header("Location", endsWith("/locks/STORE_ITEM2_LOCK"))
                .header("Location", not(containsString("127.0.0.1")))   // the leader's own URL is not handed out
                .body(equalTo("POST /locks\nforwarded-by=n1\nidempotency-key=k1\n\n" + body));
    }

    /** A leader stand-in that answers every request with 201 and an echo of the request. */
    public static class FakeLeader implements QuarkusTestResourceLifecycleManager {

        private HttpServer server;

        @Override
        public Map<String, String> start() {
            try {
                server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            String url = "http://127.0.0.1:" + server.getAddress().getPort();
            server.createContext("/", exchange -> {
                byte[] received = exchange.getRequestBody().readAllBytes();
                String echo = exchange.getRequestMethod() + " " + exchange.getRequestURI() + "\n"
                        + "forwarded-by=" + exchange.getRequestHeaders().getFirst(LeaderRouter.FORWARDED_BY) + "\n"
                        + "idempotency-key=" + exchange.getRequestHeaders().getFirst("Idempotency-Key") + "\n\n"
                        + new String(received, StandardCharsets.UTF_8);
                byte[] response = echo.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "text/plain");
                exchange.getResponseHeaders().add("ETag", "\"7\"");
                exchange.getResponseHeaders().add("Location", url + "/locks/STORE_ITEM2_LOCK");
                exchange.sendResponseHeaders(201, response.length);
                exchange.getResponseBody().write(response);
                exchange.close();
            });
            server.start();
            // Long election timeouts: n1 keeps following n2 for the whole test instead of campaigning.
            return Map.of("dislock.cluster", "n1=http://localhost:8081,n2=" + url,
                    "dislock.raft.election-timeout-min", "30s",
                    "dislock.raft.election-timeout-max", "31s");
        }

        @Override
        public void stop() {
            if (server != null) {
                server.stop(0);
            }
        }
    }
}
