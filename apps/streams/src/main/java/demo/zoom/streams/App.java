package demo.zoom.streams;

import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import java.io.InputStream;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Counts distinct users per Zoom call per 1-minute tumbling window, backed by a RocksDB window store. */
public class App {
    private static final Logger log = LoggerFactory.getLogger(App.class);
    private static final String INPUT_TOPIC = "zoom.participant.events";
    private static final String OUTPUT_TOPIC = "zoom.call.participant.counts";
    private static final Duration WINDOW = Duration.ofMinutes(1);
    private static final Duration GRACE = Duration.ofSeconds(10);
    // Human-readable window boundaries, e.g. "2026-12-07 14:35:00 UTC"
    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss 'UTC'").withZone(ZoneOffset.UTC);
    private static final Duration RETENTION = Duration.ofHours(1); // must be >= window + grace

    public static void main(String[] args) {
        // Connection settings come from environment variables (see scripts/generate-env.sh).
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, env("STREAMS_APPLICATION_ID"));
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, env("BOOTSTRAP_SERVERS"));
        props.put(StreamsConfig.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put("sasl.mechanism", "PLAIN");
        props.put("sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\""
                        + env("STREAMS_KAFKA_API_KEY") + "\" password=\"" + env("STREAMS_KAFKA_API_SECRET") + "\";");
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1); // one partition = one task
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3); // Confluent Cloud requirement
        // Start from the latest offsets when the group has no committed offsets.
        props.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "latest");
        // Streams Rebalance Protocol (KIP-1071). Set GROUP_PROTOCOL=classic to fall back.
        props.put("group.protocol", envOr("GROUP_PROTOCOL", "streams"));
        // DEBUG is needed for put-latency-avg (stream-state-metrics).
        props.put(StreamsConfig.METRICS_RECORDING_LEVEL_CONFIG, envOr("METRICS_RECORDING_LEVEL", "DEBUG"));

        Map<String, String> serdeConfig = new HashMap<>();
        serdeConfig.put("schema.registry.url", env("SCHEMA_REGISTRY_URL"));
        serdeConfig.put("basic.auth.credentials.source", "USER_INFO");
        serdeConfig.put("basic.auth.user.info", env("STREAMS_SR_API_KEY") + ":" + env("STREAMS_SR_API_SECRET"));
        GenericAvroSerde inputSerde = new GenericAvroSerde();
        inputSerde.configure(serdeConfig, false);
        // The output schema is registered by the app itself (subject zoom.call.participant.counts-value).
        Map<String, String> outputSerdeConfig = new HashMap<>(serdeConfig);
        outputSerdeConfig.put("auto.register.schemas", "true");
        GenericAvroSerde outputSerde = new GenericAvroSerde();
        outputSerde.configure(outputSerdeConfig, false);

        Topology topology = buildTopology(inputSerde, outputSerde);
        log.info("Topology:\n{}", topology.describe());
        log.info("Rebalance protocol (group.protocol) = {}", props.get("group.protocol"));

        KafkaStreams streams = new KafkaStreams(topology, props);
        streams.setStateListener((now, old) -> log.info("Streams state {} -> {}", old, now));
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }

    static Topology buildTopology(GenericAvroSerde inputSerde, GenericAvroSerde outputSerde) {
        Schema outputSchema;
        try (InputStream in = App.class.getResourceAsStream("/zoom_call_participant_count.avsc")) {
            outputSchema = new Schema.Parser().parse(in);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("Cannot read output schema", e);
        }

        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(INPUT_TOPIC, Consumed.with(Serdes.String(), inputSerde))
                .groupByKey() // key is already zoom_call_id: no repartition topic
                .windowedBy(TimeWindows.ofSizeAndGrace(WINDOW, GRACE))
                .aggregate(
                        () -> "", // comma-joined distinct user ids
                        (callId, event, users) -> {
                            String user = event.get("user_id").toString();
                            if (users.isEmpty()) {
                                return user;
                            }
                            return ("," + users + ",").contains("," + user + ",") ? users : users + "," + user;
                        },
                        // Persistent window store = RocksDB
                        Materialized.<String, String>as(
                                        Stores.persistentWindowStore("distinct-users", RETENTION, WINDOW, false))
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.String()))
                // Emit one final result per call per window, when the window closes (every minute).
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream()
                .map((windowedKey, users) -> {
                    GenericRecord result = new GenericData.Record(outputSchema);
                    result.put("zoom_call_id", windowedKey.key());
                    result.put("user_count", users.isEmpty() ? 0L : (long) users.split(",").length);
                    result.put("window_start", TIME.format(windowedKey.window().startTime()));
                    result.put("window_end", TIME.format(windowedKey.window().endTime()));
                    return KeyValue.pair(windowedKey.key() + "@" + windowedKey.window().start(), result);
                })
                .peek((key, result) -> log.debug("{} -> {}", key, result))
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), outputSerde));
        return builder.build();
    }

    private static String env(String name) {
        String v = System.getenv(name);
        if (v == null || v.isBlank()) {
            throw new IllegalStateException("Missing environment variable " + name + " (run scripts/generate-env.sh)");
        }
        return v;
    }

    private static String envOr(String name, String def) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? def : v;
    }
}
