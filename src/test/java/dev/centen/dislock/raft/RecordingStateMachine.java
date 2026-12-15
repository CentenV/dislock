package dev.centen.dislock.raft;

import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;

/** A state machine that records every applied command (a JSON string) in order. */
final class RecordingStateMachine implements StateMachine {

    private final List<String> applied = new ArrayList<>();

    @Override
    public synchronized Object apply(long index, JsonNode command) {
        applied.add(command.asString());
        return index;
    }

    @Override
    public synchronized JsonNode snapshot() {
        ArrayNode array = RaftJson.MAPPER.createArrayNode();
        applied.forEach(array::add);
        return array;
    }

    @Override
    public synchronized void restore(JsonNode snapshot) {
        applied.clear();
        snapshot.forEach(node -> applied.add(node.asString()));
    }

    synchronized List<String> applied() {
        return List.copyOf(applied);
    }
}
