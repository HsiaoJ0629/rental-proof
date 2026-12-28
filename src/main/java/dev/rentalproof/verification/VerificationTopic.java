package dev.rentalproof.verification;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.LoggingProducerListener;
import org.springframework.kafka.support.ProducerListener;

@Configuration
class VerificationTopic {

	static final String NAME = "verification-requests";

	static final String DLT_NAME = NAME + ".DLT";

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

	// A dead-letter topic holds the messages the listener could not process, so someone can look at
	// them later. Without it the listener logs an error and moves on, and the message is easy to lose
	// track of.
	//
	// A failed message keeps its partition number, so this topic needs at least as many partitions as
	// the one above. With fewer, Spring logs a warning and lets the producer pick another partition, so
	// the dead letter no longer sits in the same partition as the original.
	@Bean
	NewTopic verificationRequestsDeadLetters() {
		return TopicBuilder.name(DLT_NAME).partitions(3).replicas(1).build();
	}

	// Decides what happens when the listener throws. Spring Boot gives this bean to the listener.
	//
	// A poison message (one that fails the same way every time) is not retried: retries cannot fix it,
	// and other messages would wait while they run.
	//
	// Most other failures may pass (a deadlock, a lost connection), so they are retried 3 times, after 1, 2
	// and 4 s; Spring never retries a few that cannot pass, such as a ClassCastException. Retrying at once
	// would use up every attempt before the problem had time to go away. The wait grows so that a short
	// blip is retried soon and a longer one still gets some time to end.
	//
	// The retries are blocking: the one consumer thread sleeps. That keeps messages about one id in order,
	// but it costs time. Messages behind the failed one on its partition wait for all the attempts.
	// Messages on this instance's other partitions wait for each sleep and each attempt. The sleeps are 7 s
	// in total, plus the attempts themselves: little if they fail at once, but up to 30 s each while no
	// database connection can be opened (Hikari, the connection pool, waits that long), so about 2 minutes.
	// A longer outage still sends a valid id to the dead-letter topic, and its verification stays PENDING
	// until the message is sent again.
	@Bean
	DefaultErrorHandler verificationErrorHandler(KafkaTemplate<String, String> kafka) {
		var recoverer = new DeadLetterPublishingRecoverer(kafka,
				(record, exception) -> new TopicPartition(DLT_NAME, record.partition()));
		var backOff = new ExponentialBackOffWithMaxRetries(3);
		backOff.setInitialInterval(1000);
		backOff.setMultiplier(2);
		var handler = new DefaultErrorHandler(recoverer, backOff);
		// By default a different exception type can restart the count, so a failure that keeps changing type
		// might never reach the dead-letter topic. A real outage can change type: the running query is cut off
		// first, then no connection can be opened.
		handler.setResetStateOnExceptionChange(false);
		handler.addNotRetryableExceptions(NotAVerificationIdException.class);
		return handler;
	}

	// By default a failed send is logged with its key and the start of its value. Dead letters are sent
	// through the same producer and can contain anything, so leave both out of the log.
	@Bean
	ProducerListener<Object, Object> kafkaProducerListener() {
		var listener = new LoggingProducerListener<>();
		listener.setIncludeContents(false);
		return listener;
	}

}
