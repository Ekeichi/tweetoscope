package tweetoscope.serializersDeserializers;

import org.apache.kafka.common.serialization.Deserializer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

public class MapDeserializer implements Deserializer<Map<String, Integer>> {

    @Override
    public Map<String, Integer> deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0) return null;

        Map<String, Integer> map = new HashMap<>();
        String decoded = new String(data, StandardCharsets.UTF_8).trim();
        if (decoded.isEmpty()) return map;

        String[] entries = decoded.split(";");
        for (String entry : entries) {
            if (entry == null || entry.isEmpty()) continue;
            String[] kv = entry.split("=", 2);
            if (kv.length == 2) {
                String key = kv[0].trim();
                String v = kv[1].trim();
                if (!key.isEmpty() && !v.isEmpty()) {
                    try {
                        map.put(key, Integer.parseInt(v));
                    } catch (NumberFormatException ignore) { }
                }
            }
        }
        return map;
    }

    @Override
    public void close() { }
}
