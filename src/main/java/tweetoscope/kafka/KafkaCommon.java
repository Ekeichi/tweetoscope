package tweetoscope.kafka;

public final class KafkaCommon {
    public static final String BOOTSTRAP = initBootstrap();
    
    private static String initBootstrap() {
        String kafkaServiceHost = System.getenv("KAFKA_SERVICE_HOST");
        String kafkaServicePort = System.getenv("KAFKA_SERVICE_PORT");
        
        if (kafkaServiceHost != null && !kafkaServiceHost.isEmpty() && 
            kafkaServicePort != null && !kafkaServicePort.isEmpty()) {
            return kafkaServiceHost + ":" + kafkaServicePort;
        }
        
        return System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
    }

    public static final String T_RAW       = "tweets.raw";
    public static final String T_FILTERED  = "tweets.filtered";
    public static final String T_EXTRACTED = "hashtags.extracted";
    public static final String T_TOPK      = "hashtags.topk";

    private KafkaCommon() {}
}
