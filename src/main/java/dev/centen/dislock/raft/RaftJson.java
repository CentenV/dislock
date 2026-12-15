package dev.centen.dislock.raft;

import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.json.JsonMapper;

/** JSON mapper used by the Raft core for persistence. Lenient on unknown properties for forward compatibility. */
public final class RaftJson {

    public static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .build();

    private RaftJson() {
    }
}
