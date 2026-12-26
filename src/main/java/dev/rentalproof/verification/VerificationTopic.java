package dev.rentalproof.verification;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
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

	// A dead-letter topic holds the messages the listener could never process, so someone can look at
	// them later. Without it they are thrown away and nobody can tell what was sent.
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
	// and the messages behind it on the partition would wait while they run.
	@Bean
	DefaultErrorHandler verificationErrorHandler(KafkaTemplate<String, String> kafka) {
		var recoverer = new DeadLetterPublishingRecoverer(kafka,
				(record, exception) -> new TopicPartition(DLT_NAME, record.partition()));
		var handler = new DefaultErrorHandler(recoverer);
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
