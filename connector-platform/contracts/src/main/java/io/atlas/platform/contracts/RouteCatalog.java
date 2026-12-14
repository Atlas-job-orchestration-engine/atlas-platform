package io.atlas.platform.contracts;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public final class RouteCatalog {
    public record Entry(WorkerRoute route, String consumerGroup, boolean enabledForNativeAttempts) {}

    private static final Map<String, Entry> ROUTES = load();

    private RouteCatalog() {}

    public static Entry aws(String workerId) {
        Entry entry = ROUTES.get(workerId);
        if (entry == null) {
            throw new IllegalArgumentException("UNKNOWN_WORKER_ROUTE");
        }
        return entry;
    }

    private static Map<String, Entry> load() {
        try (var input = RouteCatalog.class.getResourceAsStream("/aws-worker-routes.v1.json")) {
            var document = ContractJson.mapper().readTree(input);
            if (document.path("schemaVersion").asInt() != 1) {
                throw new IllegalStateException("Unsupported route catalog");
            }
            var entries = new HashMap<String, Entry>();
            for (JsonNode row : document.required("routes")) {
                var route = new WorkerRoute(row.required("workerId").textValue(), row.required("jobType").textValue(),
                        row.required("routeVersion").intValue(), row.required("commandTopic").textValue(),
                        row.required("observationTopic").textValue());
                if (entries.putIfAbsent(route.workerId(), new Entry(route, row.required("consumerGroup").textValue(),
                        row.required("enabledForNativeAttempts").booleanValue())) != null) {
                    throw new IllegalStateException("Duplicate worker route");
                }
            }
            return Map.copyOf(entries);
        } catch (IOException error) {
            throw new IllegalStateException("Cannot load route catalog", error);
        }
    }
}
