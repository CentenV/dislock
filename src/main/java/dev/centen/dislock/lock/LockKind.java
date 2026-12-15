package dev.centen.dislock.lock;

import java.util.Arrays;
import java.util.Optional;

/** The {@code kind} of a lock document. */
public enum LockKind {
    /** A binary lock: {@code status} true means locked; changed by clients through the API. */
    SINGLE_SIMPLE("singleSimple"),
    /** A lock held by a set of holders (UUIDs), optionally bounded by a {@code capacity}. */
    POOL("pool");

    private final String wireName;

    LockKind(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }

    public static Optional<LockKind> fromWireName(String name) {
        return Arrays.stream(values()).filter(k -> k.wireName.equals(name)).findFirst();
    }
}
