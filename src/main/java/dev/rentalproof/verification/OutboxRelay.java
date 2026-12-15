package dev.rentalproof.verification;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

// Transactional outbox: VerificationService commits the verification and an outbox row in one
// PostgreSQL transaction, and this relay sends the message later. Without it the app would commit
// and then send; a crash between the two leaves the verification PENDING for ever, because the
// message was never sent and nothing would send it again.
@Component
class OutboxRelay {

	/** How long one send may take. The producer's own timeouts (application.yaml) must stay below it. */
	static final Duration SEND_WAIT = Duration.ofSeconds(10);

	private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

	private final JdbcClient db;

	private final KafkaTemplate<String, String> kafka;

	private final TransactionTemplate transaction;

	OutboxRelay(JdbcClient db, KafkaTemplate<String, String> kafka, TransactionTemplate transaction) {
		this.db = db;
		this.kafka = kafka;
		this.transaction = transaction;
	}

	// initialDelay: without it a huge poll-delay would still run one round at startup, so tests could
	// not turn the scheduler off.
	@Scheduled(fixedDelayString = "${rentalproof.outbox.poll-delay-ms:500}",
			initialDelayString = "${rentalproof.outbox.poll-delay-ms:500}")
	void relay() {
		// One transaction for the whole round, on purpose (TransactionTemplate: see VerificationService).
		// Row lock: PostgreSQL's "for update" marks the selected rows as being changed; no other
		// transaction can lock or delete them until this one commits or rolls back.
		// With several app instances there are three choices:
		//  - no lock: two instances select the same rows and both send them (duplicates);
		//  - plain "for update": the second instance waits at the select until the first finishes, so
		//    the instances take turns and one idles while the other is stuck on a slow broker;
		//  - "for update skip locked": the second instance skips rows the first has locked and takes
		//    others, or none. Nobody waits and nothing is sent twice at once.
		// The transaction must span the send: a lock lasts only as long as its transaction, so
		// selecting in one transaction and deleting in another would drop the lock before the send.
		// The cost is that a round holds one database connection (and its locks) while it talks to
		// Kafka. Each send takes at most max.block.ms + delivery.timeout.ms (about 5 + 8 s) and the
		// round stops at the first failure, so a dead broker costs one such wait per round. A slow
		// broker that still answers can make a round longer.
		// At shutdown the scheduler waits for a running round only up to
		// spring.lifecycle.timeout-per-shutdown-phase, and the producer's close also waits for an
		// in-flight send. Only a round that outlives both waits is rolled back, so its messages are
		// sent again later (harmless: decide only changes PENDING rows).
		transaction.executeWithoutResult(status -> {
			List<UUID> ids = db.sql("""
					select verification_id from verification_outbox
					order by created_at limit 100
					for update skip locked
					""").query(UUID.class).list();
			List<UUID> acked = new ArrayList<>();
			for (UUID id : ids) {
				try {
					kafka.send(VerificationTopic.NAME, id.toString(), id.toString())
						.get(SEND_WAIT.toMillis(), TimeUnit.MILLISECONDS);
					acked.add(id);
				}
				catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					break;
				}
				catch (Exception e) {
					// The first id only, never names or incomes. The exception goes last so the log
					// keeps the cause and its stack trace.
					log.warn("Could not send verification(s) to Kafka; will retry. Unsent: {}, first: {}",
							ids.size() - acked.size(), id, e);
					break;
				}
			}
			// Delete only after Kafka acknowledged the message. Deleting first would lose the message
			// if the send then failed. If the app crashes between the ack and the commit, the message
			// is sent again (at-least-once). That is harmless: decide only changes PENDING rows.
			if (!acked.isEmpty()) {
				db.sql("delete from verification_outbox where verification_id in (:ids)").param("ids", acked).update();
			}
		});
	}

}
