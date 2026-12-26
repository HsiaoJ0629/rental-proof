package dev.rentalproof.verification;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
class VerificationListener {

	private static final Logger log = LoggerFactory.getLogger(VerificationListener.class);

	private final VerificationService verifications;

	VerificationListener(VerificationService verifications) {
		this.verifications = verifications;
	}

	// Consumer group: every instance with the same group id (rental-proof, set in application.yaml)
	// shares the topic's partitions, and each message is handled by only one of them. Without a
	// group, two app instances would both decide every verification.
	//
	// At-least-once: the position (offset) is saved only after this method returns. If the app
	// crashes between decide and that save, the message comes again. The outbox relay can also resend a message (a crash after Kafka
	// acknowledged it but before the outbox row was deleted). Both are harmless because decide
	// only changes rows that are still PENDING.
	//
	// A throw goes to the error handler in VerificationTopic. NotAVerificationIdException goes straight
	// to the dead-letter topic; most other exceptions are retried first.
	@KafkaListener(topics = VerificationTopic.NAME)
	// required = false: a record with a null value (a "tombstone") would otherwise fail before reaching us.
	void on(@Payload(required = false) String message) {
		UUID id;
		try {
			id = UUID.fromString(message == null ? "" : message);
		}
		catch (IllegalArgumentException e) {
			// The payload is not logged: it could be anything.
			log.warn("Message on {} is not a verification id; sending it to the dead-letter topic",
					VerificationTopic.NAME);
			throw new NotAVerificationIdException();
		}
		if (verifications.decide(id) == 0) {
			log.info("Verification {} skipped: unknown or already decided", id);
		}
	}

}
