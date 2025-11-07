package tweetoscope.kafka;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonDeserializer;
import com.twitter.clientlib.model.Tweet;
import com.twitter.twittertext.Extractor;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static tweetoscope.kafka.KafkaCommon.*;

public class HashtagExtractorMain {
    public static void main(String[] args) {
        Gson G = new GsonBuilder()
                .registerTypeAdapter(OffsetDateTime.class,
                        (JsonDeserializer<OffsetDateTime>) (json, type, ctx) ->
                                OffsetDateTime.parse(json.getAsString(), DateTimeFormatter.ISO_OFFSET_DATE_TIME))
                .create();
        Extractor extractor = new Extractor();

        Properties cp = new Properties();
        cp.put("bootstrap.servers", KafkaCommon.BOOTSTRAP);
        cp.put("group.id", "extractor-service");
        cp.put("auto.offset.reset", "earliest");
        cp.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        cp.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        Properties pp = new Properties();
        pp.put("bootstrap.servers", KafkaCommon.BOOTSTRAP);
        pp.put("acks", "all");
        pp.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        pp.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cp);
             KafkaProducer<String, String> producer = new KafkaProducer<>(pp)) {

            consumer.subscribe(Collections.singletonList(T_FILTERED));
            System.out.println("[extract] listening on " + T_FILTERED);

            while (true) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(500));
                recs.forEach(r -> {
                    Tweet t = G.fromJson(r.value(), Tweet.class);
                    if (t != null && t.getText() != null) {
                        List<String> tags = extractor.extractHashtags(t.getText());
                        for (String tag : tags) {
                            String hashtag = tag.toLowerCase();
                            producer.send(new ProducerRecord<>(T_EXTRACTED, hashtag, hashtag));
                        }
                    }
                });
                producer.flush();
            }
        }
    }
}
