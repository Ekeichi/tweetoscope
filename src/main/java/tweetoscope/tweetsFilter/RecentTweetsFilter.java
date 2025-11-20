package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;
import java.time.OffsetDateTime;

/**
 * Keeps only tweets that were created in the last 24 hours.
 */
public class RecentTweetsFilter extends TweetFilter {

    @Override
    protected boolean match(Tweet tweet) {
        // if the tweet has no timestamp, ignore it
        if (tweet.getCreatedAt() == null) {
            return false;
        }

        // compute the threshold (24 hours ago)
        OffsetDateTime twentyFourHoursAgo = OffsetDateTime.now().minusYears(20);

        // keep the tweet only if it's newer than that
        return tweet.getCreatedAt().isAfter(twentyFourHoursAgo);
    }
}
