package io.atlas.platform.runtime;

import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.WorkerRoute;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class TargetRegistry {
    private record Key(String tenant, String reference, int version) {}
    private final Map<Key, AuthorizedTarget> targets;

    TargetRegistry(String file, String approvedJson, WorkerRoute route, NativeAdapter<?> adapter) throws IOException {
        if (file.isBlank() == approvedJson.isBlank()) {
            throw new IllegalArgumentException("CONFIGURE_ONE_TARGET_REGISTRY_SOURCE");
        }
        var mapper = ContractJson.mapper();
        byte[] bytes;
        if (file.isBlank()) {
            bytes = approvedJson.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        } else {
            try (var input = Files.newInputStream(Path.of(file))) {
                bytes = input.readNBytes(1_048_577);
            }
        }
        if (bytes.length > 1_048_576) {
            throw new IllegalArgumentException("TARGET_REGISTRY_TOO_LARGE");
        }
        try {
            var document = mapper.readTree(bytes);
            if (document.path("schemaVersion").asInt() != 1 || !document.path("targets").isArray()
                    || document.path("targets").isEmpty() || document.path("targets").size() > 1_000) {
                throw new IllegalArgumentException("INVALID_REGISTRY");
            }
            var entries = new HashMap<Key, AuthorizedTarget>();
            for (var item : document.path("targets")) {
                var target = mapper.treeToValue(item, AuthorizedTarget.class);
                if (!route.workerId().equals(target.workerId()) || route.routeVersion() != target.routeVersion()
                        || !route.jobType().equals(target.jobType())
                        || entries.putIfAbsent(new Key(target.tenantId(), target.targetRef(),
                                target.targetVersion()), target) != null) {
                    throw new IllegalArgumentException("INVALID_REGISTRY_ROUTE_OR_DUPLICATE");
                }
                adapter.validateTarget(target);
            }
            targets = Map.copyOf(entries);
        } catch (RuntimeException | IOException invalid) {
            throw new IllegalArgumentException("INVALID_APPROVED_TARGET_REGISTRY");
        }
    }

    AuthorizedTarget resolve(ExecutionCommand command) {
        var target = targets.get(new Key(command.tenantId(), command.targetRef(), command.targetVersion()));
        if (target == null || !target.authorizes(command)) {
            throw new IllegalArgumentException("UNAUTHORIZED_TARGET_BINDING");
        }
        return target;
    }

    public List<AuthorizedTarget> targets() {
        return List.copyOf(targets.values());
    }
}
