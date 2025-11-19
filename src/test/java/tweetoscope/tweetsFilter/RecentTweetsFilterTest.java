package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecentTweetsFilterTest {

    private final RecentTweetsFilter filter = new RecentTweetsFilter();

    @Test
    void tweetWithinAllowedWindowIsAccepted() {
        Tweet tweet = tweetWithTimestamp(OffsetDateTime.now().minusYears(5));

        assertTrue(filter.match(tweet), "recent tweets should pass the filter");
    }

    @Test
    void tweetTooOldIsRejected() {
        Tweet tweet = tweetWithTimestamp(OffsetDateTime.now().minusYears(30));

        assertFalse(filter.match(tweet), "old tweets should be filtered out");
    }

    @Test
    void tweetWithoutTimestampIsRejected() {
        assertFalse(filter.match(new Tweet()), "tweets without timestamp cannot be considered recent");
    }

    private Tweet tweetWithTimestamp(OffsetDateTime timestamp) {
        Tweet tweet = new Tweet();
        tweet.setCreatedAt(timestamp);
        return tweet;
    }
}
