package io.atlas.platform.contracts;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Optional;

public interface NativeEventDecoder {
    /** Immutable source address approved for this target; empty means event ingestion is disabled. */
    Optional<String> source(AuthorizedTarget target);

    NativeEvent decode(AuthorizedTarget target, JsonNode payload);
}
