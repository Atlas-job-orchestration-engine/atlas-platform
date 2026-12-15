package io.atlas.aws.events;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.NativeAdapter.Outcome;
import io.atlas.platform.contracts.NativeEvent;
import io.atlas.platform.contracts.NativeEventDecoder;
import io.atlas.platform.runtime.NativeEventLookup;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Optional;

/** Accept only events from a dedicated, rule-restricted queue and a known native receipt. */
public final class EventBridgeDecoder implements NativeEventDecoder {
    public interface Mapping {
        String executionId(AuthorizedTarget target, JsonNode detail);
        Outcome outcome(NativeEventLookup.Binding binding, JsonNode detail, String eventId, Instant time);
    }

    public static final class RetryDelivery extends RuntimeException {}

    private final NativeEventLookup lookup;
    private final String service;
    private final String type;
    private final Mapping mapping;

    public EventBridgeDecoder(NativeEventLookup lookup, String service, String type, Mapping mapping) {
        this.lookup = lookup;
        this.service = service;
        this.type = type;
        this.mapping = mapping;
    }

    @Override
    public Optional<String> source(AuthorizedTarget target) {
        String arn = target.configuration().path("eventQueueArn").asText("");
        SqsEventPoller.validateQueue(target, arn);
        return Optional.of(arn);
    }

    @Override
    public NativeEvent decode(AuthorizedTarget target, JsonNode event) {
        var detail = event.path("detail");
        String id = event.path("id").asText("");
        if (!service.equals(event.path("source").textValue()) || !type.equals(event.path("detail-type").textValue())
                || !target.accountId().equals(event.path("account").textValue())
                || !target.region().equals(event.path("region").textValue()) || !detail.isObject()
                || !id.matches("[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}")) {
            throw new IllegalArgumentException("INVALID_EVENTBRIDGE_ENVELOPE");
        }
        Instant time;
        try {
            time = Instant.parse(event.path("time").asText(""));
        } catch (DateTimeParseException invalid) {
            throw new IllegalArgumentException("INVALID_EVENT_TIME");
        }
        String nativeId = mapping.executionId(target, detail);
        if (nativeId == null || !nativeId.matches("[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}")) {
            throw new IllegalArgumentException("INVALID_EVENT_IDENTITY");
        }
        var binding = lookup.find(target, nativeId).orElseThrow(RetryDelivery::new);
        var command = binding.command();
        var outcome = mapping.outcome(binding, detail, id, time);
        return new NativeEvent(id, command.tenantId(), command.jobRunId(), command.attemptId(),
                target.targetRef(), target.targetVersion(), binding.token(), outcome);
    }
}
