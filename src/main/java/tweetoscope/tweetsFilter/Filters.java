
package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;

/** Bridge utilities for using Flow-based filters in non-Flow contexts (Kafka services). */
public final class Filters {
    private Filters() {}
    /** Null-safe wrapper that calls the protected match(...) from within the same package. */
    public static boolean accept(TweetFilter filter, Tweet tweet) {
        return filter != null && tweet != null && filter.match(tweet);
    }
}
