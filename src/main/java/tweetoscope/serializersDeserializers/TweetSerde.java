package tweetoscope.serializersDeserializers;

import org.apache.kafka.common.serialization.Serdes;

import com.twitter.clientlib.model.Tweet;

public class TweetSerde extends Serdes.WrapperSerde<Tweet> {
    public TweetSerde() {
        super(new TweetSerializer(), new TweetDeserializer());
    }
}