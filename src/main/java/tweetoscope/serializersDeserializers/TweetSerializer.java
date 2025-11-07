package tweetoscope.serializersDeserializers;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonSerializer;
import com.twitter.clientlib.model.Tweet;
import org.apache.kafka.common.serialization.Serializer;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;

public class TweetSerializer implements Serializer<Tweet> {
    private final Gson gson = new GsonBuilder()
        .registerTypeAdapter(OffsetDateTime.class,
            (JsonSerializer<OffsetDateTime>) (src, t, ctx) ->
                src == null ? null : ctx.serialize(src.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME)))
        .create();

    @Override
    public byte[] serialize(String topic, Tweet data) {
        if (data == null) return null;
        return gson.toJson(data).getBytes(StandardCharsets.UTF_8);
    }
}
