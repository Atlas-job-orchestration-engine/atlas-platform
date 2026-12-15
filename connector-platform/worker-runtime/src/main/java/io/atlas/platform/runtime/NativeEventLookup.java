package io.atlas.platform.runtime;

import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import java.util.Optional;

/** Resolve only a persisted provider receipt. The ledger rechecks the binding when staging. */
@FunctionalInterface
public interface NativeEventLookup {
    record Binding(ExecutionCommand command, AuthorizedTarget target, String token, ScopedNativeIdentity identity) {}

    Optional<Binding> find(AuthorizedTarget target, String nativeId);
}
