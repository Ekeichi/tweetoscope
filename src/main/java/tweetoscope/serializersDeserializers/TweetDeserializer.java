package tweetoscope.serializersDeserializers;

import org.apache.kafka.common.serialization.Deserializer;
import java.nio.charset.StandardCharsets;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonDeserializer;
import com.twitter.clientlib.model.Tweet;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;

public class TweetDeserializer implements Deserializer<Tweet> {
    private final Gson gson = new GsonBuilder()
            .registerTypeAdapter(
                    OffsetDateTime.class,
                    (JsonDeserializer<OffsetDateTime>) (json, typeOfT, context) ->
                            OffsetDateTime.parse(json.getAsString(), DateTimeFormatter.ISO_OFFSET_DATE_TIME)
            ).create();

    @Override
    public Tweet deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0) return null;
        String jsonString = new String(data, StandardCharsets.UTF_8);
        return gson.fromJson(jsonString, Tweet.class);
    }
}
