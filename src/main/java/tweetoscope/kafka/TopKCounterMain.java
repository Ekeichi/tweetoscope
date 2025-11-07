package tweetoscope.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import tweetoscope.serializersDeserializers.MapSerializer;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

import static tweetoscope.kafka.KafkaCommon.*;

public class TopKCounterMain {

    private static final int K = 10;

    public static void main(String[] args) {
        Map<String,Integer> counts = new ConcurrentHashMap<>();

        Properties cp = new Properties();
        cp.put("bootstrap.servers", KafkaCommon.BOOTSTRAP);
        cp.put("group.id", "topk-service");
        cp.put("auto.offset.reset", "earliest");
        cp.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        cp.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        Properties pp = new Properties();
        pp.put("bootstrap.servers", KafkaCommon.BOOTSTRAP);
        pp.put("acks", "all");
        pp.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        pp.put("value.serializer", MapSerializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cp);
             KafkaProducer<String, Map<String,Integer>> producer = new KafkaProducer<>(pp)) {

            consumer.subscribe(Collections.singletonList(T_EXTRACTED));
            System.out.println("[topk] listening on " + T_EXTRACTED);

            long lastEmit = 0;
            while (true) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(500));
                recs.forEach(r -> counts.merge(r.key(), 1, Integer::sum));

                long now = System.currentTimeMillis();
                if (now - lastEmit > 1000 && !counts.isEmpty()) {
                    Map<String,Integer> snapshot = new LinkedHashMap<>();
                    counts.entrySet().stream()
                            .sorted((a,b) -> Integer.compare(b.getValue(), a.getValue()))
                            .limit(K)
                            .forEach(e -> snapshot.put(e.getKey(), e.getValue()));

                    producer.send(new ProducerRecord<>(T_TOPK, "topk", snapshot));
                    producer.flush();
                    lastEmit = now;
                }
            }
        }
    }
}
