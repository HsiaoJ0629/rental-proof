package dev.rentalproof.verification;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class VerificationTopic {

	static final String NAME = "verification-requests";

	// A topic is a named, ordered log of messages. Producers append to it and consumers read it at
	// their own pace. Spring creates it at start-up if it is missing; without this bean, sending
	// would rely on the broker's auto-create setting.
	//
	// A topic is split into partitions. Each partition is its own ordered log, and one consumer in a
	// group reads each partition, so 3 partitions let up to 3 app instances share the work.
	//
	// The message key decides the partition: the same key always goes to the same partition. So
	// messages about one verification id stay in order, and never end up on two consumers at once.
	//
	// One replica because there is one broker (see compose.yaml): if it is lost, its messages are
	// lost. Real systems keep at least 3 copies.
	@Bean
	NewTopic verificationRequests() {
		return TopicBuilder.name(NAME).partitions(3).replicas(1).build();
	}

}
