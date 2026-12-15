package dev.centen.dislock.api;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/**
 * The {@code lock:} section. singleSimple locks use {@code key, status}; pool locks use {@code key, pool, capacity}.
 *
 * <p>All locks are manual. A {@code triggers} list (as in the sample files) is accepted for compatibility and ignored.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties("triggers")
public record LockBody(String key, Boolean status, List<String> pool, Integer capacity) {
}
