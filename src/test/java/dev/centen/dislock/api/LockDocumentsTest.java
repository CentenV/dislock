package dev.centen.dislock.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.centen.dislock.lock.Lock;
import dev.centen.dislock.lock.LockJson;
import dev.centen.dislock.lock.PoolLock;
import dev.centen.dislock.lock.SimpleLock;
import jakarta.ws.rs.core.MediaType;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The sample files in the repository root define the data representation; they must load unchanged. */
class LockDocumentsTest {

    private static final MediaType YAML = MediaType.valueOf("application/yaml");

    private static Lock load(String sample) throws IOException {
        return LockDocuments.toLock(LockDocuments.parse(Files.readAllBytes(Path.of(sample)), YAML), null);
    }

    private static Lock parse(String yaml) {
        return LockDocuments.toLock(LockDocuments.parse(yaml.getBytes(StandardCharsets.UTF_8), YAML), null);
    }

    private static String invalid(String yaml) {
        ApiException e = assertThrows(ApiException.class, () -> parse(yaml));
        assertEquals(400, e.status());
        return e.getMessage();
    }

    @Test
    void loadsTheFirstSimpleSampleIgnoringItsTriggers() throws IOException {
        assertEquals(new SimpleLock("STORE_ITEM1_LOCK", true, 0), load("sample_singleSimple_lock_1.yaml"));
    }

    @Test
    void loadsTheSecondSimpleSample() throws IOException {
        assertEquals(new SimpleLock("STORE_ITEM2_LOCK", false, 0), load("sample_singleSimple_lock_2.yaml"));
    }

    @Test
    void loadsThePoolSample() throws IOException {
        PoolLock lock = (PoolLock) load("sample_pool_lock_1.yaml");
        assertEquals("ROLLARCOASTER_A", lock.key());
        assertEquals(List.of("1022d5df-a9fa-4707-927e-8cec2014b339", "bffa65aa-36b9-40cc-ab3b-ece14d1ac6fb",
                "de9d131b-6935-4cf7-b34a-c01834d801e8"), lock.pool());
        assertEquals(3, lock.capacity());
    }

    @Test
    void statusDefaultsToUnlocked() {
        assertFalse(((SimpleLock) parse("kind: singleSimple\nlock:\n  key: K\n")).status());
    }

    @Test
    void acceptsJsonToo() {
        Lock lock = LockDocuments.toLock(LockDocuments.parse(
                "{\"kind\":\"pool\",\"lock\":{\"key\":\"P\",\"pool\":[],\"capacity\":2}}".getBytes(StandardCharsets.UTF_8),
                MediaType.APPLICATION_JSON_TYPE), null);
        assertEquals(new PoolLock("P", List.of(), 2, 0), lock);
    }

    @Test
    void rejectsInvalidDocuments() {
        assertTrue(invalid("kind: singleSimple\nlock:\n  key: K\n  stauts: true\n").contains("stauts"));
        assertTrue(invalid("kind: mutex\nlock:\n  key: K\n").contains("unknown kind"));
        assertTrue(invalid("kind: pool\nlock:\n  key: K\n  status: true\n").contains("singleSimple"));
        assertTrue(invalid("kind: singleSimple\nlock:\n  key: K\n  pool: []\n").contains("pool locks"));
        assertTrue(invalid("kind: pool\nlock:\n  key: K\n  pool: [not-a-uuid]\n").contains("UUID"));
        assertTrue(invalid("kind: pool\nlock:\n  key: K\n  capacity: 1\n  pool:\n"
                + "    - 1022d5df-a9fa-4707-927e-8cec2014b339\n    - bffa65aa-36b9-40cc-ab3b-ece14d1ac6fb\n").contains("capacity"));
        assertTrue(invalid("kind: pool\nlock:\n  key: K\n  pool:\n    - 1022d5df-a9fa-4707-927e-8cec2014b339\n"
                + "    - 1022D5DF-A9FA-4707-927E-8CEC2014B339\n").contains("twice"));
        assertTrue(invalid("kind: singleSimple\nlock:\n  key: has spaces\n").contains("invalid lock key"));
        assertTrue(invalid("kind: singleSimple\nlock:\n  key: K\n  status: maybe\n").contains("malformed"));
    }

    @Test
    void urlKeyMustMatchTheDocument() {
        LockDocument document = LockDocuments.parse("kind: singleSimple\nlock:\n  key: A\n".getBytes(StandardCharsets.UTF_8), YAML);
        assertThrows(ApiException.class, () -> LockDocuments.toLock(document, "B"));
        LockDocument keyless = LockDocuments.parse("kind: singleSimple\nlock:\n  status: true\n".getBytes(StandardCharsets.UTF_8), YAML);
        assertEquals("B", LockDocuments.toLock(keyless, "B").key());
    }

    @Test
    void rendersInTheSampleLayout() {
        String yaml = LockJson.YAML.writeValueAsString(LockDocuments.render(
                new SimpleLock("STORE_ITEM2_LOCK", false, 7)));
        assertEquals("""
                kind: singleSimple
                lock:
                  key: STORE_ITEM2_LOCK
                  status: false
                revision: 7
                """, yaml);
    }

    @Test
    void renderedDocumentsCanBeSentBack() {
        Lock original = new PoolLock("P", List.of("1022d5df-a9fa-4707-927e-8cec2014b339"), 4, 9);
        byte[] yaml = LockJson.YAML.writeValueAsBytes(LockDocuments.render(original, "1022d5df-a9fa-4707-927e-8cec2014b339"));
        assertEquals(new PoolLock("P", original instanceof PoolLock p ? p.pool() : null, 4, 0),
                LockDocuments.toLock(LockDocuments.parse(yaml, YAML), null));
    }
}
