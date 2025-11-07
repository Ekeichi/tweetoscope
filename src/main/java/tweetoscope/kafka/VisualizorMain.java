package tweetoscope.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import tweetoscope.Visualizor;
import tweetoscope.serializersDeserializers.MapDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;

import static tweetoscope.kafka.KafkaCommon.*;

public class VisualizorMain {

    public static void main(String[] args) {
        // Build a Kafka consumer that reads the Top-K snapshots (Map<String,Integer>)
        Properties cp = new Properties();
        cp.put("bootstrap.servers", BOOTSTRAP);
        cp.put("group.id", "visualizor-service");
        cp.put("auto.offset.reset", "earliest");
        cp.put("enable.auto.commit", "true");
        cp.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        cp.put("value.deserializer", MapDeserializer.class.getName());

        // Your Swing/JFreeChart visualizer
        Visualizor viz = new Visualizor(10);

        try (KafkaConsumer<String, Map<String, Integer>> consumer = new KafkaConsumer<>(cp)) {
            consumer.subscribe(Collections.singletonList(T_TOPK));
            System.out.println("[visualizor] listening on " + T_TOPK + " (bootstrap=" + BOOTSTRAP + ")");

            while (true) {
                ConsumerRecords<String, Map<String, Integer>> recs = consumer.poll(Duration.ofMillis(500));
                recs.forEach(r -> {
                    Map<String, Integer> topk = r.value();
                    if (topk != null && !topk.isEmpty()) {
                        // Call the method your Visualizor actually exposes
                        viz.onNext(topk);
                    }
                });
            }
        }
    }
}
