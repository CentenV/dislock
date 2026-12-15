package dev.centen.dislock.api;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.config.EncoderConfig;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** End-to-end tests of the REST API on a single-node cluster (test profile: in-memory Raft storage). */
@QuarkusTest
class LockResourceTest {

    private static final String YAML = "application/yaml";

    /** REST Assured refuses to send a String body for content types it does not know unless told to treat it as text. */
    @BeforeAll
    static void sendYamlAsText() {
        RestAssured.config = RestAssured.config()
                .encoderConfig(EncoderConfig.encoderConfig().encodeContentTypeAs(YAML, ContentType.TEXT));
    }

    private static String sample(String file, String key, String newKey) throws IOException {
        return Files.readString(Path.of(file)).replace(key, newKey);
    }

    @Test
    void createsLocksFromTheSampleYamlAndServesThemAsYamlOrJson() throws IOException {
        given().contentType(YAML).body(sample("sample_singleSimple_lock_2.yaml", "STORE_ITEM2_LOCK", "R1"))
                .when().post("/locks")
                .then().statusCode(201)
                .header("Location", containsString("/locks/R1"))
                .header("ETag", notNullValue())
                .body("kind", is("singleSimple"), "lock.key", is("R1"), "lock.status", is(false),
                        "lock.triggers", nullValue());

        given().accept(YAML).when().get("/locks/R1")
                .then().statusCode(200)
                .contentType(containsString("yaml"))
                .body(containsString("kind: singleSimple"), containsString("key: R1"), not(containsString("triggers")));

        given().contentType(YAML).body(sample("sample_singleSimple_lock_2.yaml", "STORE_ITEM2_LOCK", "R1"))
                .when().post("/locks")
                .then().statusCode(409).body("error", is("LOCK_EXISTS"));
    }

    @Test
    void lockAndUnlockAreMutuallyExclusive() throws IOException {
        given().contentType(YAML).body(sample("sample_singleSimple_lock_2.yaml", "STORE_ITEM2_LOCK", "M1"))
                .put("/locks/M1").then().statusCode(201);

        Response locked = given().post("/locks/M1/lock");
        locked.then().statusCode(200).body("lock.status", is(true));
        long fencingToken = locked.jsonPath().getLong("revision");

        given().post("/locks/M1/lock").then().statusCode(409).body("error", is("ALREADY_LOCKED"));
        Response unlocked = given().post("/locks/M1/unlock");
        unlocked.then().statusCode(200).body("lock.status", is(false));
        assertEquals(true, unlocked.jsonPath().getLong("revision") > fencingToken, "revisions grow");
        given().post("/locks/M1/unlock").then().statusCode(409).body("error", is("NOT_LOCKED"));
        given().post("/locks/missing/lock").then().statusCode(404);
    }

    @Test
    void everyLockIsManualEvenWithTriggersInTheDocument() throws IOException {
        given().contentType(YAML).body(sample("sample_singleSimple_lock_1.yaml", "STORE_ITEM1_LOCK", "C1"))
                .put("/locks/C1").then().statusCode(201);
        given().post("/locks/C1/unlock").then().statusCode(200).body("lock.status", is(false));
    }

    @Test
    void poolLocksTrackHolders() throws IOException {
        String yaml = sample("sample_pool_lock_1.yaml", "ROLLARCOASTER_A", "P1").replace("capacity: 3", "capacity: 4");
        given().contentType(YAML).body(yaml).put("/locks/P1").then().statusCode(201).body("lock.pool", hasSize(3));

        Response joined = given().post("/locks/P1/pool");
        joined.then().statusCode(201).header("Location", containsString("/locks/P1/pool/")).body("lock.pool", hasSize(4));
        String holder = joined.jsonPath().getString("holder");

        given().post("/locks/P1/pool").then().statusCode(409).body("error", is("POOL_EXHAUSTED"));
        given().get("/locks/P1/pool").then().statusCode(200).body("$", hasItem(holder));
        given().delete("/locks/P1/pool/" + holder).then().statusCode(200).body("lock.pool", hasSize(3));
        given().delete("/locks/P1/pool/" + holder).then().statusCode(404).body("error", is("NOT_A_HOLDER"));
        given().put("/locks/P1/pool/de9d131b-6935-4cf7-b34a-c01834d801e8").then().statusCode(200);
        given().put("/locks/P1/pool/not-a-uuid").then().statusCode(400);
        given().post("/locks/P1/lock").then().statusCode(409).body("error", is("WRONG_KIND"));
    }

    @Test
    void idempotencyKeyMakesRetriesSafe() throws IOException {
        given().contentType(YAML).body(sample("sample_singleSimple_lock_2.yaml", "STORE_ITEM2_LOCK", "I1"))
                .put("/locks/I1").then().statusCode(201);
        long first = given().header("Idempotency-Key", "retry-1").post("/locks/I1/lock")
                .then().statusCode(200).extract().jsonPath().getLong("revision");
        long retry = given().header("Idempotency-Key", "retry-1").post("/locks/I1/lock")
                .then().statusCode(200).extract().jsonPath().getLong("revision");
        assertEquals(first, retry);
        given().header("Idempotency-Key", "retry-1").post("/locks/I1/unlock")
                .then().statusCode(422).body("error", is("IDEMPOTENCY_KEY_REUSED"));
    }

    @Test
    void conditionalRequestsUseRevisionETags() throws IOException {
        String body = sample("sample_singleSimple_lock_2.yaml", "STORE_ITEM2_LOCK", "E1");
        String etag = given().contentType(YAML).body(body).put("/locks/E1").then().statusCode(201).extract().header("ETag");
        given().contentType(YAML).header("If-None-Match", "*").body(body).put("/locks/E1").then().statusCode(412);
        given().contentType(YAML).header("If-Match", "\"999999\"").body(body).put("/locks/E1").then().statusCode(412);
        given().contentType(YAML).header("If-Match", etag).body(body).put("/locks/E1").then().statusCode(200);
        given().header("If-Match", etag).delete("/locks/E1").then().statusCode(412);
        given().delete("/locks/E1").then().statusCode(204);
        given().get("/locks/E1").then().statusCode(404);
    }

    @Test
    void staleRevisionsAndReusedKeysAreRefused() throws IOException {
        String body = sample("sample_singleSimple_lock_2.yaml", "STORE_ITEM2_LOCK", "S1");
        given().contentType(YAML).body(body).put("/locks/S1").then().statusCode(201);
        String etag = given().post("/locks/S1/lock").then().statusCode(200).extract().header("ETag");
        given().header("If-Match", "\"999999\"").header("Idempotency-Key", "s1").post("/locks/S1/unlock")
                .then().statusCode(412);
        given().header("If-Match", etag).header("Idempotency-Key", "s1").post("/locks/S1/unlock")
                .then().statusCode(422);
        given().header("If-Match", etag).post("/locks/S1/unlock").then().statusCode(200);
    }

    @Test
    void invalidDocumentsAreRejected() {
        given().contentType(YAML).body("kind: singleSimple\nlock:\n  key: X1\n  stauts: true\n")
                .post("/locks").then().statusCode(400).body("error", is("INVALID_LOCK"), "message", containsString("stauts"));
        given().contentType(YAML).body("#".repeat(70_000)).post("/locks").then().statusCode(413);
        given().contentType("application/xml").body("<lock/>").post("/locks").then().statusCode(415);
        given().contentType(YAML).body("kind: singleSimple\nlock:\n  key: X2\n").put("/locks/OTHER")
                .then().statusCode(400);
    }

    @Test
    void listsLocksByKind() throws IOException {
        given().contentType(YAML).body(sample("sample_pool_lock_1.yaml", "ROLLARCOASTER_A", "L1")).put("/locks/L1")
                .then().statusCode(201);
        given().queryParam("kind", "pool").get("/locks").then().statusCode(200)
                .body("lock.key", hasItem("L1"), "kind", org.hamcrest.Matchers.everyItem(equalTo("pool")));
        given().queryParam("stale", true).get("/locks").then().statusCode(200).body("lock.key", hasItem("L1"));
    }

    @Test
    void exposesRaftStatus() {
        given().get("/raft/status").then().statusCode(200)
                .body("nodeId", is("n1"), "role", is("LEADER"), "leaderId", is("n1"));
    }
}
