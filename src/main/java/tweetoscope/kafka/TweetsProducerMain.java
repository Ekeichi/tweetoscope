package tweetoscope.kafka;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonSerializer;
import com.twitter.clientlib.model.Tweet;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import tweetoscope.tweetsProducer.MockTwitterStreamRecorded;
import tweetoscope.tweetsProducer.OfflineTweetsProducer;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Properties;
import java.util.concurrent.Flow;

import static tweetoscope.kafka.KafkaCommon.*;

public class TweetsProducerMain {

    public static void main(String[] args) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", KafkaCommon.BOOTSTRAP);
        p.put("acks", "all");
        p.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        Gson G = new GsonBuilder()
                .registerTypeAdapter(OffsetDateTime.class,
                        (JsonSerializer<OffsetDateTime>) (src, t, ctx) ->
                                src == null ? null : ctx.serialize(src.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME)))
                .create();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            // you can switch to random/scenario later; mini base is good for tests
            OfflineTweetsProducer src = new MockTwitterStreamRecorded("TestBases/miniTestBase.txt");

            src.subscribe(new Flow.Subscriber<>() {
                @Override public void onSubscribe(Flow.Subscription s) { s.request(Long.MAX_VALUE); }
                @Override public void onNext(Tweet t) {
                    String key = t.getId() == null ? "" : t.getId();
                    String json = G.toJson(t);
                    producer.send(new ProducerRecord<>(T_RAW, key, json));
                }
                @Override public void onError(Throwable throwable) { throwable.printStackTrace(); }
                @Override public void onComplete() { System.out.println("[producer] done"); }
            });

            src.run();          // read the file & publish
            producer.flush();   // ensure delivery
        }
    }
}
