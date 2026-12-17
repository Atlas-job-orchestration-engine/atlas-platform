package io.atlas.aws.integration.cli;

import io.atlas.aws.integration.cli.Registration.Trigger;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.RouteCatalog;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.routing.CoordinatorStore;
import io.atlas.platform.routing.PinnedAttempt;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static io.atlas.aws.integration.cli.AtlasCli.*;

/** Single-attempt local router. Never subscribe to an existing worker group. */
final class LiveTrace {
    private static final String BROKER = "127.0.0.1:39092";
    private static final String DB = "jdbc:postgresql://127.0.0.1:45432/atlas_coordinator_test?connectTimeout=5&socketTimeout=10";

    static void run(Registration registration, PrintStream out) throws Exception {
        trace(registration, null, out);
    }

    static void runNative(Registration registration, NativeAdapter<?> adapter, PrintStream out) throws Exception {
        trace(registration, java.util.Objects.requireNonNull(adapter), out);
    }

    private static void trace(Registration registration, NativeAdapter<?> adapter, PrintStream out) throws Exception {
        var trigger = registration.trigger();
        var route = registration.route();
        String group = "local-" + RouteCatalog.aws(route.workerId()).consumerGroup();
        if (adapter == null) {
            out.printf("Job run %s | expected listener %s / CommandListener | group %s%n",
                    trigger.jobRunId(), route.workerId(), group);
        } else {
            out.printf("Job run %s | local Kafka and PostgreSQL | one-shot native test listener %s%n",
                    trigger.jobRunId(), route.workerId());
        }
        try (var db = DriverManager.getConnection(DB, "atlas_coordinator_test", "local_coordinator");
             var admin = Admin.create(Map.of("bootstrap.servers", BROKER, "default.api.timeout.ms", 15000, "request.timeout.ms", 10000));
             var producer = producer();
             var consumer = observer()) {
            prepare(db);
            saveRegistration(db, registration);
            out.println("Registered this job in a temporary PostgreSQL table for the current test.");
            ensureTopic(admin, INGRESS);
            if (adapter != null) {
                ensureTopic(admin, isolated(route.commandTopic()));
                ensureTopic(admin, isolated(route.observationTopic()));
            }
            var store = new CoordinatorStore();
            var ack = publish(producer, INGRESS, trigger.key(), JSON.writeValueAsString(trigger), out);
            var received = receive(consumer, ack, trigger.key(), trigger, Trigger.class);
            out.println("Test router consumed the ingress message. Looking up its versioned registration in PostgreSQL.");
            var resolved = lookup(db, received.registration());
            if (!registration.equals(resolved)) throw new IllegalStateException("Registration changed during the test");
            if (adapter != null) {
                db.commit();
                var sent = resolved.nativeRequest(received, out);
                var command = publish(producer, isolated(route.commandTopic()), sent.key(), JSON.writeValueAsString(sent), out);
                var request = receive(consumer, command, sent.key(), sent, ExecutionCommand.class);
                out.println("RECEIVED " + command.topic() + " by test listener for " + route.workerId());
                NativeJob.execute(resolved, request, adapter, out, event -> {
                    var metadata = publish(producer, isolated(route.observationTopic()), request.key(), JSON.writeValueAsString(event), out);
                    var observed = receive(consumer, metadata, request.key(), event, ExecutionObservation.class);
                    out.printf("RECEIVED %s #%d %s%n", metadata.topic(), observed.observationSequence(), observed.executionStatus());
                }, Duration.ofMinutes(15), Duration.ofSeconds(5));
                return;
            }
            var request = resolved.resolve(received, out);
            var pin = new PinnedAttempt(request, resolved.route());
            expected(request);
            store.pinAndEnqueue(db, request, null, null, CoordinatorStore.Admission.SIMULATOR);
            db.commit();
            // Capture the tail before forwarding, so even very fast workers cannot outrun the observer.
            follow(consumer, route);
            var command = relay(db, producer, pin, out);
            out.println("Broker acknowledged dispatch. Waiting for worker evidence.");
            observe(db, store, consumer, pin, out);
            var offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(15, TimeUnit.SECONDS).get(new TopicPartition(command.topic(), command.partition()));
            if (offset == null || offset.offset() <= command.offset()) {
                throw new IllegalStateException("Evidence received but the expected worker group commit is unconfirmed.");
            }
            out.printf("Verified %s committed through command offset %d on partition %d.%n",
                    group, command.offset(), command.partition());
        }
    }

    static KafkaProducer<String, String> producer() {
        return new KafkaProducer<String, String>(Map.of("bootstrap.servers", BROKER, "acks", "all",
                     "max.block.ms", 10000, "request.timeout.ms", 10000, "delivery.timeout.ms", 15000),
                     new StringSerializer(), new StringSerializer());
    }

    static KafkaConsumer<String, String> observer() {
        return new KafkaConsumer<String, String>(Map.of("bootstrap.servers", BROKER,
                     "enable.auto.commit", false, "allow.auto.create.topics", false, "auto.offset.reset", "none",
                     "default.api.timeout.ms", 15000, "request.timeout.ms", 10000),
                     new StringDeserializer(), new StringDeserializer());
    }

    static void follow(KafkaConsumer<String, String> consumer, WorkerRoute route) {
        var partitions = consumer.partitionsFor(route.observationTopic()).stream()
                .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
        if (partitions.isEmpty()) throw new IllegalStateException("Missing worker observation topic");
        consumer.assign(partitions);
        consumer.endOffsets(partitions).forEach((p, offset) -> consumer.seek(p, offset));
    }

    private static void prepare(Connection db) throws Exception {
        db.setAutoCommit(false);
        // Session-private tables let the real store commit without changing permanent coordinator data.
        try (var sql = db.createStatement();
             var ddl = CoordinatorStore.class.getResourceAsStream("/coordinator/connector-routing-v1.sql")) {
            sql.execute("SET search_path TO pg_temp");
            sql.execute(new String(ddl.readAllBytes(), StandardCharsets.UTF_8).replace("CREATE TABLE ", "CREATE TEMP TABLE "));
            db.commit();
        }
    }

    private static void saveRegistration(Connection db, Registration registration) throws Exception {
        try (var sql = db.createStatement()) {
            sql.execute("""
                    CREATE TEMP TABLE cli_registration (
                        tenant_id text, application_id text, node_id text, job_version int, job_type text,
                        target_ref text, target_version int, registration_json text NOT NULL,
                        PRIMARY KEY (tenant_id, application_id, node_id, job_version, job_type, target_ref, target_version)
                    ) ON COMMIT PRESERVE ROWS
                    """);
        }
        try (var insert = db.prepareStatement("INSERT INTO cli_registration VALUES (?, ?, ?, ?, ?, ?, ?, ?)")) {
            bindKey(insert, registration.key());
            insert.setString(8, JSON.writeValueAsString(registration.document()));
            insert.executeUpdate();
        }
        db.commit();
    }

    private static Registration lookup(Connection db, Registration.Key key) throws Exception {
        try (var sql = db.prepareStatement("""
                SELECT registration_json FROM cli_registration
                WHERE tenant_id = ? AND application_id = ? AND node_id = ? AND job_version = ?
                  AND job_type = ? AND target_ref = ? AND target_version = ?
                """)) {
            bindKey(sql, key);
            try (var rows = sql.executeQuery()) {
                if (!rows.next()) throw new IllegalArgumentException("No matching job registration");
                return Registration.parse(rows.getString(1).getBytes(StandardCharsets.UTF_8));
            }
        }
    }

    private static void bindKey(java.sql.PreparedStatement sql, Registration.Key key) throws java.sql.SQLException {
        sql.setString(1, key.tenantId());
        sql.setString(2, key.applicationId());
        sql.setString(3, key.nodeId());
        sql.setInt(4, key.jobDefinitionVersion());
        sql.setString(5, key.jobType());
        sql.setString(6, key.targetRef());
        sql.setInt(7, key.targetVersion());
    }

    static RecordMetadata publish(KafkaProducer<String, String> producer, String topic, String key,
                                          String payload, PrintStream out) throws Exception {
        var metadata = producer.send(new ProducerRecord<>(topic, key, payload)).get(20, TimeUnit.SECONDS);
        out.printf("PUBLISHED %s partition=%d offset=%d key=%s%n%s%n",
                topic, metadata.partition(), metadata.offset(), key, payload);
        return metadata;
    }

    static String isolated(String topic) {
        return "atlas.test.native." + topic.substring("atlas.".length());
    }

    private static void ensureTopic(Admin admin, String topic) throws Exception {
        try {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(20, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) throw e;
        }
    }

    static <T> T receive(KafkaConsumer<String, String> consumer, RecordMetadata ack,
                                 String key, T sent, Class<T> type) throws Exception {
        var partition = new TopicPartition(ack.topic(), ack.partition());
        consumer.assign(List.of(partition));
        consumer.seek(partition, ack.offset());
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(250))) {
                if (record.offset() != ack.offset() || !key.equals(record.key())) {
                    throw new IllegalStateException("Kafka position or key changed");
                }
                if (!JSON.writeValueAsString(sent).equals(record.value())) throw new IllegalStateException("Kafka payload changed");
                return JSON.readValue(record.value(), type);
            }
        }
        throw new IllegalStateException("Test router timed out waiting for its record on " + ack.topic());
    }

    private static RecordMetadata relay(Connection db, KafkaProducer<String, String> producer, PinnedAttempt pin,
                                        PrintStream out) throws Exception {
        var request = pin.request();
        String topic, key, payload;
        try (var sql = db.prepareStatement("""
                SELECT topic, partition_key, payload FROM atlas_connector_command_outbox
                WHERE tenant_id = ? AND event_id = ? AND published_at IS NULL
                """)) {
            sql.setString(1, request.tenantId());
            sql.setString(2, request.eventId());
            try (var row = sql.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Missing coordinator outbox record");
                topic = row.getString(1);
                key = row.getString(2);
                payload = row.getString(3);
            }
        }
        db.commit();
        if (!pin.commandDestination(request).equals(topic) || !request.key().equals(key)
                || !request.equals(JSON.readValue(payload, ExecutionCommand.class))) {
            throw new IllegalStateException("Coordinator outbox differs from pinned request");
        }
        var metadata = publish(producer, topic, key, payload, out);
        try (var sql = db.prepareStatement("""
                UPDATE atlas_connector_command_outbox SET published_at = now() WHERE tenant_id = ? AND event_id = ?
                """)) {
            sql.setString(1, request.tenantId());
            sql.setString(2, request.eventId());
            sql.executeUpdate();
        }
        db.commit();
        return metadata;
    }

    private static void observe(Connection db, CoordinatorStore store, KafkaConsumer<String, String> consumer,
                                PinnedAttempt pin, PrintStream out) throws Exception {
        var request = pin.request();
        var statuses = expected(request);
        int count = 0;
        String nativeId = null;
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(250))) {
                if (!request.key().equals(record.key())) continue;
                var raw = JSON.readTree(record.value());
                if (!request.attemptId().equals(raw.path("attemptId").textValue())) continue;
                var event = JSON.treeToValue(raw, ExecutionObservation.class);
                if (!pin.matchesObservation(record.topic(), record.key(), event)
                        || !request.correlationId().equals(event.correlationId()) || !request.eventId().equals(event.causationId())) {
                    throw new IllegalStateException("Unbound evidence");
                }
                var result = store.intake(db, record.topic(), record.key(), raw);
                db.commit();
                out.printf("RECEIVED %s partition=%d offset=%d key=%s | %s #%d %s | intake=%s%n%s%n",
                        record.topic(), record.partition(), record.offset(), record.key(), event.workerId(),
                        event.observationSequence(), event.executionStatus(), result, record.value());
                if (result == CoordinatorStore.Intake.DUPLICATE) continue;
                if (result != CoordinatorStore.Intake.ACCEPTED && result != CoordinatorStore.Intake.TERMINAL_EVIDENCE
                        || event.observationSequence() != count + 1 || !event.executionStatus().equals(statuses.get(count))) {
                    throw new IllegalStateException("Unexpected observation or coordinator decision");
                }
                if (count == 0) {
                    if (!"COMMAND_PERSISTED".equals(event.evidence().reference())
                            || !"WORKER_LEDGER".equals(event.evidence().source())) {
                        throw new IllegalStateException("Missing worker ledger receipt");
                    }
                    out.println("Worker receipt confirmed by COMMAND_PERSISTED. Native execution is still unconfirmed.");
                } else if (!"SIMULATOR".equals(event.evidence().source())) {
                    throw new IllegalStateException("Expected simulator evidence");
                }
                if (count == 1 && statuses.size() == 4) {
                    nativeId = event.nativeExecutionId();
                    if (nativeId == null || !nativeId.startsWith("sim-")) throw new IllegalStateException("Missing simulator ID");
                }
                if (!java.util.Objects.equals(nativeId, event.nativeExecutionId())) throw new IllegalStateException("Identity changed");
                if (++count == statuses.size()) {
                    boolean unknown = "UNKNOWN".equals(event.executionStatus());
                    if (unknown == (result == CoordinatorStore.Intake.TERMINAL_EVIDENCE)) {
                        throw new IllegalStateException("Incorrect terminal classification");
                    }
                    out.println(unknown ? "UNKNOWN is unresolved. Reconcile before any retry." :
                            "Terminal simulator evidence accepted. No DAG decision was made.");
                    return;
                }
            }
        }
        throw new IllegalStateException("Timed out after " + count + " observations. Check the selected worker, its database and Kafka lag. Do not assume failure.");
    }
}
