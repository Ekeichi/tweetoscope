package tweetoscope.kafka;

public final class KafkaCommon {
    public static final String BOOTSTRAP =
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");

    public static final String T_RAW       = "tweets.raw";
    public static final String T_FILTERED  = "tweets.filtered";
    public static final String T_EXTRACTED = "hashtags.extracted";
    public static final String T_TOPK      = "hashtags.topk";

    private KafkaCommon() {}
}
