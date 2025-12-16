package org.nfcu;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.jet.JetService;
import com.hazelcast.jet.kafka.KafkaSinks;
import com.hazelcast.jet.pipeline.*;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;
import java.util.Properties;

public class HazelcastMapJournalToKafka {

    public static void main(String[] args) {

        // --- Hazelcast client connection ---
        ClientConfig cfg = new ClientConfig();
        // cfg.getNetworkConfig().addAddress("127.0.0.1:5701");
        JetService jet = HazelcastClient.newHazelcastClient(cfg).getJet();

        // --- Kafka configuration for Jet’s Kafka sink ---
        Properties kafkaProps = new Properties();
        kafkaProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        kafkaProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        kafkaProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        String sourceMapName = "myMap";
        String kafkaTopic = "hazelcast-events";

        // --- Jet Pipeline ---
        Pipeline pipeline = Pipeline.create();

        StreamSource<Map.Entry<Object, Object>> source =
                Sources.mapJournal(
                        sourceMapName,
                        JournalInitialPosition.START_FROM_OLDEST
                );

        pipeline
                .readFrom(source)
                .withIngestionTimestamps()
                // It would be typical to do a transformation here but in this
                // simple example we pass through the map journal entry unchanged
//                .map(event -> {
//                    // example transformation
//                    String key = (String) event.getKey();
//                    String value = (String) event.getValue();
//                    return key + ":" + value;
//                })
                .writeTo(KafkaSinks.kafka(kafkaProps, kafkaTopic));

        // --- Start job ---
        jet.newJob(pipeline);
    }
}
