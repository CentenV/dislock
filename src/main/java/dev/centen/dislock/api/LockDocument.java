package dev.centen.dislock.api;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * A lock as clients send and receive it: the format of the sample YAML files.
 *
 * <pre>
 * kind: singleSimple            kind: pool
 * lock:                         lock:
 *   key: STORE_ITEM1_LOCK         key: ROLLARCOASTER_A
 *   status: true                  pool:
 *                                   - "1022d5df-a9fa-4707-927e-8cec2014b339"
 *                                 capacity: 3          # optional
 * </pre>
 *
 * @param revision output only: Raft log index of the lock's last change (also sent as the ETag); after an acquisition
 *                 it is a fencing token. Ignored on input, so a fetched document can be edited and sent back.
 * @param holder   output only: the holder that just joined, in pool acquisition responses
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record LockDocument(String kind, LockBody lock, Long revision, String holder) {
}
