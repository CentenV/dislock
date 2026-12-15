package dev.centen.dislock.api;

import dev.centen.dislock.lock.Lock;
import dev.centen.dislock.lock.LockJson;
import dev.centen.dislock.lock.LockKind;
import dev.centen.dislock.lock.PoolLock;
import dev.centen.dislock.lock.SimpleLock;
import jakarta.ws.rs.core.MediaType;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.exc.UnrecognizedPropertyException;

/** Converts between {@link LockDocument} (the YAML/JSON wire format) and the stored {@link Lock}, validating input. */
public final class LockDocuments {

    /** Keys appear in URLs, so they are restricted to URL-safe characters. */
    static final Pattern KEY = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");
    /** Keeps log entries small: up to 256 of them travel in one /raft request. */
    static final int MAX_DOCUMENT_BYTES = 64 * 1024;
    static final Pattern UUID = Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    private LockDocuments() {
    }

    // ============================================================================================ parsing

    /** Reads a document as YAML (also accepts JSON, a subset of YAML) or, for JSON content types, as JSON. */
    public static LockDocument parse(byte[] body, MediaType contentType) {
        if (body == null || body.length == 0) {
            throw ApiException.invalidLock("the request body must be a lock document");
        }
        if (body.length > MAX_DOCUMENT_BYTES) {
            throw new ApiException(413, "DOCUMENT_TOO_LARGE", "lock documents are limited to 64 KiB");
        }
        ObjectMapper mapper;
        if (contentType == null || YamlBodyWriter.isYaml(contentType) || contentType.isCompatible(MediaType.TEXT_PLAIN_TYPE)) {
            mapper = LockJson.YAML;
        } else if (contentType.getSubtype().toLowerCase(Locale.ROOT).endsWith("json")) {
            mapper = LockJson.STRICT_JSON;
        } else {
            throw new ApiException(415, "UNSUPPORTED_MEDIA_TYPE",
                    "send lock documents as application/yaml or application/json, not " + contentType);
        }
        try {
            LockDocument document = mapper.readValue(body, LockDocument.class);
            if (document == null) {
                throw ApiException.invalidLock("the request body must be a lock document");
            }
            return document;
        } catch (UnrecognizedPropertyException e) {
            throw ApiException.invalidLock("unknown field '" + e.getPropertyName() + "'; expected one of "
                    + e.getKnownPropertyIds().stream().map(String::valueOf).sorted().collect(Collectors.joining(", ")));
        } catch (JacksonException e) {
            throw ApiException.invalidLock("malformed lock document: " + e.getOriginalMessage());
        }
    }

    /**
     * Validates a document and converts it to a lock definition.
     *
     * @param pathKey the key from the URL, if any; it must match {@code lock.key} when both are given
     */
    public static Lock toLock(LockDocument document, String pathKey) {
        if (document.kind() == null) {
            throw ApiException.invalidLock("'kind' is required (singleSimple or pool)");
        }
        LockKind kind = LockKind.fromWireName(document.kind()).orElseThrow(() ->
                ApiException.invalidLock("unknown kind '" + document.kind() + "'; expected singleSimple or pool"));
        LockBody body = document.lock();
        if (body == null) {
            throw ApiException.invalidLock("'lock' is required");
        }
        String key = body.key() != null ? body.key() : pathKey;
        if (key == null) {
            throw ApiException.invalidLock("'lock.key' is required");
        }
        if (pathKey != null && !pathKey.equals(key)) {
            throw ApiException.invalidLock("'lock.key' (" + key + ") does not match the URL (" + pathKey + ")");
        }
        key(key);
        return switch (kind) {
            case SINGLE_SIMPLE -> singleSimple(key, body);
            case POOL -> pool(key, body);
        };
    }

    private static SimpleLock singleSimple(String key, LockBody body) {
        if (body.pool() != null || body.capacity() != null) {
            throw ApiException.invalidLock("'pool' and 'capacity' only apply to pool locks");
        }
        return new SimpleLock(key, Boolean.TRUE.equals(body.status()), 0);
    }

    private static PoolLock pool(String key, LockBody body) {
        if (body.status() != null) {
            throw ApiException.invalidLock("'status' only applies to singleSimple locks");
        }
        Set<String> holders = new LinkedHashSet<>();
        if (body.pool() != null) {
            for (String holder : body.pool()) {
                if (!holders.add(holderId(holder))) {
                    throw ApiException.invalidLock("holder " + holder + " is listed twice in 'pool'");
                }
            }
        }
        if (body.capacity() != null) {
            if (body.capacity() < 1) {
                throw ApiException.invalidLock("'capacity' must be at least 1");
            }
            if (holders.size() > body.capacity()) {
                throw ApiException.invalidLock("'pool' lists " + holders.size() + " holders but 'capacity' is "
                        + body.capacity());
            }
        }
        return new PoolLock(key, List.copyOf(holders), body.capacity(), 0);
    }

    /** Validates a lock key. */
    public static String key(String key) {
        if (key == null || !KEY.matcher(key).matches()) {
            throw ApiException.invalidLock("invalid lock key '" + key
                    + "': use 1-128 letters, digits, '.', '_', ':' or '-', starting with a letter or digit");
        }
        return key;
    }

    /** Validates a pool holder id (a UUID, as in the samples) and normalises it to lower case. */
    public static String holderId(String holder) {
        if (holder == null || !UUID.matcher(holder).matches()) {
            throw ApiException.invalidLock("pool holders are UUIDs, got '" + holder + "'");
        }
        return holder.toLowerCase(Locale.ROOT);
    }

    // ============================================================================================ rendering

    public static LockDocument render(Lock lock) {
        return render(lock, null);
    }

    public static LockDocument render(Lock lock, String holder) {
        LockBody body = switch (lock) {
            case SimpleLock s -> new LockBody(s.key(), s.status(), null, null);
            case PoolLock p -> new LockBody(p.key(), null, p.pool(), p.capacity());
        };
        return new LockDocument(lock.kind().wireName(), body, lock.revision(), holder);
    }
}
