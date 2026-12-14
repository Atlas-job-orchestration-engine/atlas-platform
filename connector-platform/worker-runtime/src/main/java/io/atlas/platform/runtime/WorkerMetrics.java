package io.atlas.platform.runtime;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;

final class WorkerMetrics {
    WorkerMetrics(JdbcTemplate jdbc, MeterRegistry meters) {
        gauge(meters, jdbc, "atlas.worker.pending.oldest.seconds", """
                SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)
                FROM attempt_intent WHERE state IN ('PENDING', 'DISPATCHING')
                """);
        gauge(meters, jdbc, "atlas.worker.uncertain", "SELECT count(*) FROM attempt_intent WHERE state = 'UNKNOWN'");
        gauge(meters, jdbc, "atlas.worker.outbox.pending",
                "SELECT count(*) FROM observation_outbox WHERE published_at IS NULL");
        gauge(meters, jdbc, "atlas.worker.outbox.oldest.seconds", """
                SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)
                FROM observation_outbox WHERE published_at IS NULL
                """);
        gauge(meters, jdbc, "atlas.worker.evidence.oldest.seconds", """
                SELECT coalesce(extract(epoch FROM now() - min(coalesce(last_evidence_at, dispatched_at))), 0)
                FROM attempt_intent WHERE state IN ('SUBMITTED', 'RUNNING', 'UNKNOWN')
                """);
    }

    private void gauge(MeterRegistry meters, JdbcTemplate jdbc, String name, String sql) {
        Gauge.builder(name, jdbc, source -> {
            try {
                Double value = source.queryForObject(sql, Double.class);
                return value == null ? Double.NaN : value;
            } catch (org.springframework.dao.DataAccessException unavailable) {
                return Double.NaN;
            }
        }).register(meters);
    }
}
