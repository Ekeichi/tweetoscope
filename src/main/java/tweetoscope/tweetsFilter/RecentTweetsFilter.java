package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;
import java.time.OffsetDateTime;

public class RecentTweetsFilter extends TweetFilter {

	@Override
	protected boolean match(Tweet tweet) {
		return tweet.getCreatedAt().isAfter(OffsetDateTime.now().minusYears(2023));
	}
}