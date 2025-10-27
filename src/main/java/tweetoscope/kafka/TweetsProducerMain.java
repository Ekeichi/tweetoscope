package tweetoscope.kafka;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.twitter.clientlib.model.Tweet;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import tweetoscope.tweetsProducer.OfflineTweetsProducer;
import tweetoscope.tweetsProducer.MockTwitterStreamRecorded;

import java.time.OffsetDateTime;
import java.util.Properties;
import java.util.concurrent.Flow;

import static tweetoscope.kafka.KafkaCommon.*;

public class TweetsProducerMain {
    static final Gson G = new GsonBuilder().disableHtmlEscaping().create();

    static class SimpleTweet {
        String tweetId, text, lang; long timestamp_ms;
        SimpleTweet(Tweet t){
            this.tweetId = t.getId();
            this.text = t.getText();
            this.lang = t.getLang();
            OffsetDateTime c = t.getCreatedAt();
            this.timestamp_ms = (c==null)?0:c.toInstant().toEpochMilli();
        }
    }

    public static void main(String[] args) {
        String file = System.getProperty("tweetoscope.file", "TestBases/miniTestBase.txt");

        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        try (KafkaProducer<String,String> producer = new KafkaProducer<>(p)) {
            OfflineTweetsProducer src = new MockTwitterStreamRecorded(file);

            src.subscribe(new Flow.Subscriber<>() {
                @Override public void onSubscribe(Flow.Subscription s){ s.request(Long.MAX_VALUE); }
                @Override public void onNext(Tweet t){
                    String key = (t.getId()==null? "" : t.getId());
                    String val = G.toJson(new SimpleTweet(t));
                    producer.send(new ProducerRecord<>(T_RAW, key, val));
                }
                @Override public void onError(Throwable e){ e.printStackTrace(); }
                @Override public void onComplete(){ System.out.println("[producer] done"); }
            });

            src.run(); // reuse your existing file reader
            producer.flush();
        }
    }
}