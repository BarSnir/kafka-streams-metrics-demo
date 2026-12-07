package demo.zoom.producer;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.io.InputStream;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Sends Avro ZoomParticipantEvent records in per-call bursts at a steady average rate. */
public class Producer {
    private static final Logger log = LoggerFactory.getLogger(Producer.class);
    private static final String TOPIC = "zoom.participant.events";

    public static void main(String[] args) throws Exception {
        // Connection settings come from environment variables (see scripts/generate-env.sh).
        Properties props = new Properties();
        props.put("bootstrap.servers", env("BOOTSTRAP_SERVERS"));
        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.mechanism", "PLAIN");
        props.put("sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\""
                        + env("PRODUCER_KAFKA_API_KEY") + "\" password=\"" + env("PRODUCER_KAFKA_API_SECRET") + "\";");
        props.put("schema.registry.url", env("SCHEMA_REGISTRY_URL"));
        props.put("basic.auth.credentials.source", "USER_INFO");
        props.put("basic.auth.user.info", env("PRODUCER_SR_API_KEY") + ":" + env("PRODUCER_SR_API_SECRET"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all"); // idempotence is on by default
        // Terraform owns the schema.
        props.put("auto.register.schemas", "false");
        props.put("use.latest.version", "true");

        int ratePerSec = envInt("RATE_PER_SEC", 50);
        int callPool = envInt("CALL_POOL_SIZE", 100);
        int userPool = envInt("USER_POOL_SIZE", 1000);

        Schema schema;
        try (InputStream in = Producer.class.getResourceAsStream("/zoom_participant_event.avsc")) {
            schema = new Schema.Parser().parse(in);
        }

        KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(props);
        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            mainThread.interrupt();
            try {
                mainThread.join(10_000);
            } catch (InterruptedException ignored) {
            }
            producer.flush();
            producer.close();
            log.info("Producer closed");
        }));

        AtomicLong acked = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        Random rnd = new Random();
        long intervalNs = 1_000_000_000L / ratePerSec;
        long next = System.nanoTime();
        long lastReport = next;
        long lastAcked = 0;
        log.info("Producing to {} at ~{} msg/s (calls={}, users={})", TOPIC, ratePerSec, callPool, userPool);

        while (!Thread.currentThread().isInterrupted()) {
            String callId = String.format("call-%04d", 1 + rnd.nextInt(callPool));
            int n = 1 + rnd.nextInt(7); // 1..7 messages for this call
            for (int i = 0; i < n; i++) {
                GenericRecord rec = new GenericData.Record(schema);
                rec.put("zoom_call_id", callId);
                rec.put("user_id", String.format("user-%04d", 1 + rnd.nextInt(userPool)));
                producer.send(new ProducerRecord<>(TOPIC, callId, rec), (md, ex) -> {
                    if (ex == null) {
                        acked.incrementAndGet();
                    } else {
                        failed.incrementAndGet();
                        log.error("Send failed", ex);
                    }
                });

                // Pace on a monotonic clock.
                next += intervalNs;
                long wait = next - System.nanoTime();
                if (wait > 0) {
                    LockSupport.parkNanos(wait);
                }
                long now = System.nanoTime();
                if (now - lastReport >= 10_000_000_000L) {
                    long a = acked.get();
                    log.info("acked={} ({} msg/s over last 10s) failed={}",
                            a, String.format("%.1f", (a - lastAcked) * 1e9 / (now - lastReport)), failed.get());
                    lastAcked = a;
                    lastReport = now;
                }
                if (Thread.currentThread().isInterrupted()) {
                    return;
                }
            }
        }
    }

    private static String env(String name) {
        String v = System.getenv(name);
        if (v == null || v.isBlank()) {
            throw new IllegalStateException("Missing environment variable " + name + " (run scripts/generate-env.sh)");
        }
        return v;
    }

    private static int envInt(String name, int def) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? def : Integer.parseInt(v.trim());
    }
}
