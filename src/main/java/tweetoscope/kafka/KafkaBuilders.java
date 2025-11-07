package tweetoscope.kafka;

import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class KafkaBuilders {
    public static KafkaProducer<String, byte[]> buildProducer() {
        Properties p = new Properties();
        p.put("bootstrap.servers", KafkaCommon.BOOTSTRAP);
        p.put("acks","all");
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer","org.apache.kafka.common.serialization.ByteArraySerializer");
        return new KafkaProducer<>(p);
    }
    public static KafkaConsumer<String, byte[]> buildConsumer(String group) {
        Properties p = new Properties();
        p.put("bootstrap.servers", KafkaCommon.BOOTSTRAP);
        p.put("group.id", group);
        p.put("auto.offset.reset","earliest");
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer","org.apache.kafka.common.serialization.ByteArrayDeserializer");
        return new KafkaConsumer<>(p);
    }
    private KafkaBuilders(){}
}
