
package tweetoscope.serializersDeserializers;

import org.apache.kafka.common.serialization.Serializer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

public class MapSerializer implements Serializer<Map<String, Integer>> {

    @Override
    public byte[] serialize(String topic, Map<String, Integer> data) {
        if (data == null) return null;

        StringBuilder stringBuilder = new StringBuilder();
        data.forEach((key, value) -> {
            stringBuilder.append(key)
                         .append("=")
                         .append(value)
                         .append(";");
        });

        return stringBuilder.toString().getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void close() {
        // No resources to close
    }
}