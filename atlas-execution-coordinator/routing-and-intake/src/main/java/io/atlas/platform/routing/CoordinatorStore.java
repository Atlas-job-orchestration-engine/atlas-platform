package io.atlas.platform.routing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.RouteCatalog;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import io.atlas.platform.contracts.WorkerRoute;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Set;

/** Atlas calls these operations inside its own authorization/business transaction. */
public final class CoordinatorStore {
    public enum Admission { SIMULATOR, NATIVE }
    public enum Intake { ACCEPTED, TERMINAL_EVIDENCE, DUPLICATE, RETRY_SEQUENCE_GAP, QUARANTINED }

    private static final Set<String> TERMINAL = Set.of("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT");
    private final com.fasterxml.jackson.databind.ObjectMapper mapper = ContractJson.mapper();

    public void pinAndEnqueue(Connection tx, ExecutionCommand authorizedRequest, AuthorizedTarget target,
            String replacesAttempt, Admission admission) throws SQLException {
        requireTransaction(tx);
        var entry = RouteCatalog.aws(authorizedRequest.route().workerId());
        var pinned = new PinnedAttempt(authorizedRequest, entry.route());
        if (admission == Admission.NATIVE && (!entry.enabledForNativeAttempts()
                || target == null || !target.authorizes(authorizedRequest))) {
            throw new IllegalArgumentException("NATIVE_ROUTE_OR_TARGET_NOT_APPROVED");
        }
        if (admission == Admission.SIMULATOR && (target != null || !"local".equals(authorizedRequest.tenantId())
                || !"mock-atlas".equals(authorizedRequest.applicationId()) || !"simulator".equals(authorizedRequest.targetRef())
                || authorizedRequest.targetVersion() != 1)) {
            throw new IllegalArgumentException("INVALID_SIMULATOR_BINDING");
        }

        String tenant = authorizedRequest.tenantId();
        String job = authorizedRequest.jobRunId();
        String attempt = authorizedRequest.attemptId();
        update(tx, """
                INSERT INTO atlas_connector_current_attempt (tenant_id, job_run_id) VALUES (?, ?)
                ON CONFLICT DO NOTHING
                """, tenant, job);
        String current = currentAttempt(tx, tenant, job);
        if (attempt.equals(current)) {
            var prior = read(tx, tenant, job, attempt);
            if (!authorizedRequest.equals(prior.pinned().request()) || !Objects.equals(target, prior.target())) {
                throw new IllegalArgumentException("CONFLICTING_PINNED_ATTEMPT");
            }
            return;
        }
        if (!Objects.equals(current, replacesAttempt)) {
            throw new IllegalArgumentException("CURRENT_ATTEMPT_CHANGED");
        }
        update(tx, """
                INSERT INTO atlas_connector_attempt (tenant_id, job_run_id, attempt_id, idempotency_key,
                    request_json, route_json, target_json) VALUES (?, ?, ?, ?, ?, ?, ?)
                """, tenant, job, attempt, authorizedRequest.idempotencyKey(), json(authorizedRequest),
                json(entry.route()), target == null ? null : json(target));
        update(tx, """
                UPDATE atlas_connector_current_attempt SET attempt_id = ? WHERE tenant_id = ? AND job_run_id = ?
                """, attempt, tenant, job);
        enqueue(tx, pinned, authorizedRequest);
    }

    public void enqueueControl(Connection tx, ExecutionCommand authorizedControl) throws SQLException {
        requireTransaction(tx);
        if (authorizedControl.requestsExecution()) {
            throw new IllegalArgumentException("EXPECTED_CONTROL");
        }
        String current = currentAttempt(tx, authorizedControl.tenantId(), authorizedControl.jobRunId());
        if (!authorizedControl.attemptId().equals(current)) {
            throw new IllegalArgumentException("CONTROL_ATTEMPT_IS_STALE");
        }
        var bound = read(tx, authorizedControl.tenantId(), authorizedControl.jobRunId(), current);
        enqueue(tx, bound.pinned(), authorizedControl);
    }

    /** The relay republishes its stored topic, key and payload. This path never repins a command. */
    private void enqueue(Connection tx, PinnedAttempt pinned, ExecutionCommand command) throws SQLException {
        String topic = pinned.commandDestination(command);
        JsonNode value = mapper.valueToTree(command);
        String fingerprint = ContractJson.fingerprint(mapper, value);
        if (update(tx, """
                INSERT INTO atlas_connector_command_outbox (tenant_id, event_id, topic, partition_key, payload, fingerprint)
                VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING
                """, command.tenantId(), command.eventId(), topic, command.key(), json(value), fingerprint) == 0) {
            try (var query = statement(tx, """
                    SELECT topic, partition_key, fingerprint FROM atlas_connector_command_outbox
                    WHERE tenant_id = ? AND event_id = ?
                    """, command.tenantId(), command.eventId()); var row = query.executeQuery()) {
                if (!row.next() || !topic.equals(row.getString(1)) || !command.key().equals(row.getString(2))
                        || !fingerprint.equals(row.getString(3))) {
                    throw new IllegalArgumentException("CONFLICTING_COMMAND_EVENT");
                }
            }
        }
    }

    public Intake intake(Connection tx, String sourceTopic, String actualKey, JsonNode raw) throws SQLException {
        requireTransaction(tx);
        String fingerprint = raw == null ? ContractJson.digest("") : ContractJson.fingerprint(mapper, raw);
        if (raw == null || !raw.isObject() || !raw.path("occurredAt").isTextual() || !raw.path("observedAt").isTextual()) {
            return quarantine(tx, sourceTopic, fingerprint, "INVALID_OBSERVATION");
        }
        ExecutionObservation observed;
        try {
            observed = mapper.treeToValue(raw, ExecutionObservation.class);
        } catch (JsonProcessingException | IllegalArgumentException invalid) {
            return quarantine(tx, sourceTopic, fingerprint, "INVALID_OBSERVATION");
        }
        if (observed == null || observed.eventId() == null || observed.eventId().isBlank()
                || observed.eventId().length() > 512 || observed.observedAt() == null || observed.occurredAt() == null
                || observed.observationSequence() < 1 || observed.evidence() == null
                || observed.executionStatus() == null || !validKind(observed)) {
            return quarantine(tx, sourceTopic, fingerprint, "INVALID_OBSERVATION");
        }
        String current = currentAttempt(tx, observed.tenantId(), observed.jobRunId());
        if (current == null || !current.equals(observed.attemptId())) {
            return quarantine(tx, sourceTopic, fingerprint, "STALE_OR_UNKNOWN_ATTEMPT");
        }
        var bound = read(tx, observed.tenantId(), observed.jobRunId(), current);
        if (!bound.pinned().matchesObservation(sourceTopic, actualKey, observed)
                || !validIdentity(bound, observed)) {
            return quarantine(tx, sourceTopic, fingerprint, "OBSERVATION_PROVENANCE_MISMATCH");
        }
        try (var query = statement(tx, """
                SELECT fingerprint FROM atlas_connector_observation_inbox
                WHERE tenant_id = ? AND (event_id = ? OR (job_run_id = ? AND attempt_id = ? AND sequence = ?))
                """, observed.tenantId(), observed.eventId(), observed.jobRunId(), current, observed.observationSequence());
                var row = query.executeQuery()) {
            if (row.next()) {
                return fingerprint.equals(row.getString(1)) && !row.next() ? Intake.DUPLICATE
                        : quarantine(tx, sourceTopic, fingerprint, "CONFLICTING_OBSERVATION_ID_OR_SEQUENCE");
            }
        }
        if (observed.observationSequence() > bound.sequence() + 1) {
            return Intake.RETRY_SEQUENCE_GAP;
        }
        boolean alreadyTerminalControl = "CONTROL_OBSERVATION".equals(observed.observationKind())
                && "ATTEMPT_ALREADY_TERMINAL".equals(observed.evidence().reference());
        if (observed.observationSequence() <= bound.sequence()
                || bound.terminal() != alreadyTerminalControl) {
            return quarantine(tx, sourceTopic, fingerprint, "STALE_OR_TERMINAL_OBSERVATION");
        }
        boolean terminalEvidence = !bound.terminal() && TERMINAL.contains(observed.executionStatus());
        update(tx, """
                INSERT INTO atlas_connector_observation_inbox (tenant_id, event_id, job_run_id, attempt_id,
                    sequence, fingerprint) VALUES (?, ?, ?, ?, ?, ?)
                """, observed.tenantId(), observed.eventId(), observed.jobRunId(), current,
                observed.observationSequence(), fingerprint);
        update(tx, """
                UPDATE atlas_connector_attempt SET native_identity_json = coalesce(native_identity_json, ?),
                    last_sequence = ?, terminal = terminal OR ?
                WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?
                """, observed.nativeIdentity() == null ? null : json(observed.nativeIdentity()),
                observed.observationSequence(), terminalEvidence, observed.tenantId(), observed.jobRunId(), current);
        return terminalEvidence ? Intake.TERMINAL_EVIDENCE : Intake.ACCEPTED;
    }

    private boolean validKind(ExecutionObservation observation) {
        String state = observation.executionStatus();
        return switch (Objects.toString(observation.observationKind(), "")) {
            case "COMMAND_ACCEPTED" -> "SUBMITTING".equals(state);
            case "SUBMISSION_ACKNOWLEDGED" -> "SUBMITTED".equals(state);
            case "SUBMISSION_REJECTED" -> "FAILED".equals(state);
            case "UNCERTAIN" -> "UNKNOWN".equals(state);
            case "NATIVE_PROGRESS" -> Set.of("QUEUED", "RUNNING").contains(state);
            case "NATIVE_TERMINAL" -> TERMINAL.contains(state);
            case "RECONCILIATION" -> Set.of("SUBMITTED", "QUEUED", "RUNNING", "UNKNOWN").contains(state);
            case "CONTROL_OBSERVATION" -> Set.of("SUBMITTED", "RUNNING", "UNKNOWN").contains(state)
                    || "CANCELLED".equals(state) && "CANCELLED_BEFORE_SUBMIT".equals(observation.evidence().reference())
                    || TERMINAL.contains(state) && "ATTEMPT_ALREADY_TERMINAL".equals(observation.evidence().reference());
            default -> false;
        };
    }

    private boolean validIdentity(Bound bound, ExecutionObservation observed) {
        var identity = observed.nativeIdentity();
        if (bound.target() == null) {
            return identity == null;
        }
        if (identity == null) {
            return bound.identity() == null && observed.nativeExecutionId() == null
                    && Set.of("COMMAND_ACCEPTED", "SUBMISSION_REJECTED", "UNCERTAIN", "CONTROL_OBSERVATION")
                            .contains(observed.observationKind());
        }
        return bound.target().contains(identity) && Objects.equals(identity.executionId(), observed.nativeExecutionId())
                && (!"NATIVE_TERMINAL".equals(observed.observationKind())
                    || !Set.of("WORKER_LEDGER", "SIMULATOR").contains(observed.evidence().source()))
                && (bound.identity() == null || bound.identity().equals(identity))
                && !"COMMAND_ACCEPTED".equals(observed.observationKind())
                && !"SUBMISSION_REJECTED".equals(observed.observationKind());
    }

    private Intake quarantine(Connection tx, String source, String fingerprint, String reason) throws SQLException {
        update(tx, """
                INSERT INTO atlas_connector_observation_quarantine (source, fingerprint, reason)
                VALUES (?, ?, ?) ON CONFLICT DO NOTHING
                """, Objects.toString(source, "UNKNOWN"), fingerprint, reason);
        return Intake.QUARANTINED;
    }

    private String currentAttempt(Connection tx, String tenant, String job) throws SQLException {
        try (var query = statement(tx, """
                SELECT attempt_id FROM atlas_connector_current_attempt WHERE tenant_id = ? AND job_run_id = ? FOR UPDATE
                """, tenant, job); var row = query.executeQuery()) {
            return row.next() ? row.getString(1) : null;
        }
    }

    private Bound read(Connection tx, String tenant, String job, String attempt) throws SQLException {
        try (var query = statement(tx, """
                SELECT request_json, route_json, target_json, native_identity_json, last_sequence, terminal
                FROM atlas_connector_attempt WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?
                """, tenant, job, attempt); var row = query.executeQuery()) {
            if (!row.next()) {
                throw new IllegalStateException("Missing pinned connector attempt");
            }
            var pinned = new PinnedAttempt(decode(row.getString(1), ExecutionCommand.class),
                    decode(row.getString(2), WorkerRoute.class));
            return new Bound(pinned, decode(row.getString(3), AuthorizedTarget.class),
                    decode(row.getString(4), ScopedNativeIdentity.class), row.getLong(5), row.getBoolean(6));
        }
    }

    private record Bound(PinnedAttempt pinned, AuthorizedTarget target, ScopedNativeIdentity identity,
                         long sequence, boolean terminal) {}

    private void requireTransaction(Connection connection) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException("ATLAS_CALLER_TRANSACTION_REQUIRED");
        }
    }

    private int update(Connection tx, String sql, Object... args) throws SQLException {
        try (var query = statement(tx, sql, args)) {
            return query.executeUpdate();
        }
    }

    private java.sql.PreparedStatement statement(Connection tx, String sql, Object... args) throws SQLException {
        var query = tx.prepareStatement(sql);
        try {
            for (int index = 0; index < args.length; index++) {
                query.setObject(index + 1, args[index]);
            }
            return query;
        } catch (SQLException invalid) {
            query.close();
            throw invalid;
        }
    }

    private String json(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException impossible) {
            throw new IllegalStateException("Cannot serialize pinned connector binding", impossible);
        }
    }

    private <T> T decode(String value, Class<T> type) {
        try {
            return value == null ? null : mapper.readValue(value, type);
        } catch (JsonProcessingException invalid) {
            throw new IllegalStateException("Cannot read pinned connector binding", invalid);
        }
    }
}
