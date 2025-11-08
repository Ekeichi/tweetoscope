package tweetoscope.kafka;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;

import static tweetoscope.kafka.KafkaCommon.*;

public class VisualizerMain {

    static final Gson G = new GsonBuilder().disableHtmlEscaping().create();

    public static class TopKHashtags {
        Map<String, Integer> hashtags;
        long timestamp;
    }

    public static void main(String[] args) {
        new VisualizerMain().run();
    }

    public void run() {
        // Consumer properties
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "visualizer");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {

            consumer.subscribe(Collections.singletonList(T_TOPK));

            System.out.println("[visualizer] Starting hashtag visualization...");
            System.out.println("===========================================");

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    TopKHashtags topK = G.fromJson(record.value(), TopKHashtags.class);

                    // Clear console and display
                    System.out.print("\033[2J\033[H"); // Clear screen
                    System.out.println("===========================================");
                    System.out.println("         TOP HASHTAGS LEADERBOARD");
                    System.out.println("===========================================");
                    System.out.println("Updated at: " + new java.util.Date(topK.timestamp));
                    System.out.println();

                    if (topK.hashtags.isEmpty()) {
                        System.out.println("No hashtags yet...");
                    } else {
                        int rank = 1;
                        for (Map.Entry<String, Integer> entry : topK.hashtags.entrySet()) {
                            String medal = getMedal(rank);
                            System.out.printf("%s %2d. %-20s : %d%n",
                                medal, rank, entry.getKey(), entry.getValue());
                            rank++;
                        }
                    }

                    System.out.println("===========================================");
                    System.out.println("[visualizer] Waiting for updates...");
                }
            }
        }
    }

    private String getMedal(int rank) {
        switch (rank) {
            case 1: return "🥇";
            case 2: return "🥈";
            case 3: return "🥉";
            default: return "  ";
        }
    }
}
