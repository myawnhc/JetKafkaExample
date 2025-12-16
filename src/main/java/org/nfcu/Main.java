package org.nfcu;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.kafka.KafkaSinks;
import com.hazelcast.jet.kafka.KafkaSources;
import com.hazelcast.jet.pipeline.*;

import java.io.Serializable;
import java.util.*;
import java.util.logging.Logger;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;


public class Main {

    private static final String TOPIC = "myKafkaTopic";
    private static final String IMAP_NAME = "myImap";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Logger logger = Logger.getLogger(Main.class.getName());

    // Data represents messages passed through Kafka
    public static class Data implements Serializable {
        public enum Operation { INSERT, DELETE, CLEAR }

        public Operation operation;
        public Integer key;  // nullable for CLEAR
        public String messageData; // nullable for DELETE, CLEAR

        public Data(Operation operation, Integer key, String messageData) {
            this.operation = operation;
            this.key = key;
            this.messageData = messageData;
        }

        // Default constructor needed for jackson
        public Data() {}

        @Override
        public String toString() {
            return "Operation: " + operation + " key: " + key + " messageData: " + messageData;
        }
    }

    // helper function for producer pipeline
    private static String toJson(Data data) {
        try {
            return MAPPER.writeValueAsString(data);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

    private static Pipeline createProducerPipeline() {
        List<Data> commandsList = List.of(
                new Data(Data.Operation.INSERT, 1, "Apple"),
                new Data(Data.Operation.INSERT, 2, "Banana"),
                new Data(Data.Operation.INSERT, 3, "Carrot"),
                new Data(Data.Operation.DELETE, 2, null),
                new Data(Data.Operation.INSERT, 4, "Durian"),
                new Data(Data.Operation.CLEAR, null, null),
                new Data(Data.Operation.INSERT, 5, "Eggplant")
        );

        // Create a Jet batch source that iterates over the commands
        BatchSource<Data> dataSource =
                SourceBuilder.batch("data-source", ctx -> commandsList.iterator())
                        .<Data>fillBufferFn((iterator, buffer) -> {
                            while (iterator.hasNext()) {
                                buffer.add(iterator.next());
                            }
                            buffer.close();
                        })
                        .build();

        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "localhost:9092");
        props.setProperty("key.serializer", StringSerializer.class.getCanonicalName());
        props.setProperty("value.serializer", StringSerializer.class.getCanonicalName());
        props.setProperty("auto.offset.reset", "earliest");

        Pipeline p = Pipeline.create();
        p.readFrom(dataSource)
                .map(cmd -> new AbstractMap.SimpleEntry<String,String>(
                    cmd.key == null ? null : cmd.key.toString(),
                    toJson(cmd)
                ))
                .writeTo(KafkaSinks.kafka(props, TOPIC));

        return p;
    }

    public static Pipeline createConsumerPipeline() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "localhost:9092");
        props.setProperty("key.deserializer", StringDeserializer.class.getCanonicalName());
        props.setProperty("value.deserializer", StringDeserializer.class.getCanonicalName());
        props.setProperty("auto.offset.reset", "earliest");

        Pipeline p = Pipeline.create();

        // First stage of any pipeline is readFrom; here the source is Kafka
        // Messages will be Map Entries
        StreamStage<Map.Entry<Object, Object>> kafkaStream =
                p.readFrom(KafkaSources.kafka(props, TOPIC))
                        .withNativeTimestamps(0);

        // Transform stage - parse JSON value into an instance of our Data class
        StreamStage<Data> commands = kafkaStream.map(e -> {
                String json = (String) e.getValue();
                return MAPPER.readValue(json, Data.class);
        });

        // We will have 3 branches of our pipeline, each filtered by operation
        // Branch 1: INSERT operations.  Write to IMAP
        commands.filter(data -> data.operation == Data.Operation.INSERT)
                .map(data -> new AbstractMap.SimpleEntry<>(data.key, data.messageData))
                .writeTo(Sinks.map(IMAP_NAME));

        // Branch 2: DELETE: need to sink null entry to 'mapWithMerging' in order to delete entries
        commands.filter(data -> data.operation == Data.Operation.DELETE)
                .map(data -> new AbstractMap.SimpleEntry<>(data.key, null))
                .writeTo(Sinks.mapWithMerging(IMAP_NAME,
                    /* mergeFn*/ (oldValue, newValue) -> null ));

        // Branch 3: CLEAR - use the IMap service to perform this operation
        commands.filter(data -> data.operation == Data.Operation.CLEAR)
                .mapUsingService(ServiceFactories.iMapService(IMAP_NAME),
                        (imap, cmd) -> {
                            imap.clear();
                            return null;
                        })
                // we don't actually need the returned null value
                .filter(Objects::nonNull)
                .writeTo(Sinks.noop()); // nothing expected to make it here

        return p;
    }


    public static void main() throws Exception {
        // 1. Wait for Kafka broker to be ready
        String bootstrapServer = "localhost:9092";
        waitForKafka(bootstrapServer, Duration.ofSeconds(60));

        // 2. Start Hazelcast (embedded server)
        Config config = new Config();
        config.getJetConfig().setEnabled(true).setResourceUploadEnabled(true);
        HazelcastInstance hazelcast = Hazelcast.newHazelcastInstance(config);

        // 3. Create/submit producer pipeline
        Pipeline producerPipeline = createProducerPipeline();
        logger.info("Running producer pipeline");
        JobConfig jobConfigP = new JobConfig().setName("Producer");
        hazelcast.getJet().newJob(producerPipeline, jobConfigP).join();
        logger.info("Producer pipeline finished");

        // 4. Create/submit consumer pipeline
        Pipeline consumerPipeline = createConsumerPipeline();
        logger.info("Running consumer pipeline");
        JobConfig jobConfigC = new JobConfig().setName("Consumer");
        hazelcast.getJet().newJob(consumerPipeline, jobConfigC);
        // streaming pipeline won't naturally terminate so join() would hang us.
        // Instead, just wait to allow for completion
        Thread.sleep(5000);
        logger.info("Consumer pipeline finished");

        // 5. Show final map content
        // Note that content we'll see here is non-deterministic due to multi-threaded
        // nature of Jet; we don't know what order operations will be applied in,
        // other than that operations on the same key should be correctly sequenced
        // since they'll happen on the same partition thread.
        logger.info("Processing complete.  Map contents:");
        Map<Integer,String> mapData = hazelcast.getMap(IMAP_NAME);
        mapData.forEach((key, value) -> {
            logger.info(key + ": " + value);
        });

        logger.info("Hazelcast still running in case you want to examine " +
                "maps or pipelines through management center.  Ctrl+C to exit");
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down Hazelcast");
            hazelcast.shutdown();
        }));
    }



    private static void waitForKafka(String bootstrapServer, Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        boolean ok = false;
        while (System.currentTimeMillis() < deadline) {
            try (AdminClient adminClient = AdminClient.create(Map.of("bootstrap.servers", bootstrapServer)))  {
                adminClient.listTopics().names().get();
                ok = true;
                break;
            } catch (Throwable e) {
                logger.info("Waiting for Kafka broker at " + bootstrapServer);
                Thread.sleep(1000);
            }
        }
        if (!ok) throw new IllegalStateException("Kafka did not become ready");
    }
}
