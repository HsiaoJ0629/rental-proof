package dev.rentalproof.verification;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

// Transactional outbox: VerificationService commits the verification and an outbox row in one
// PostgreSQL transaction, and this relay sends the message later. Without it the app would commit
// and then send; a crash between the two leaves the verification PENDING for ever, because the
// message was never sent and nothing would send it again.
@Component
class OutboxRelay {

	private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

	private final JdbcClient db;

	private final KafkaTemplate<String, String> kafka;

	OutboxRelay(JdbcClient db, KafkaTemplate<String, String> kafka) {
		this.db = db;
		this.kafka = kafka;
	}

	@Scheduled(fixedDelay = 500)
	void relay() {
		try {
			List<String> ids = db.sql("select verification_id::text from verification_outbox order by created_at limit 100")
				.query(String.class)
				.list();
			List<String> acked = new ArrayList<>();
			for (String id : ids) {
				try {
					kafka.send(VerificationTopic.NAME, id, id).get(10, TimeUnit.SECONDS);
					acked.add(id);
				}
				catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					break;
				}
				catch (Exception e) {
					break;
				}
			}
			// Delete only after Kafka acknowledged the message. Deleting first would lose the message
			// if the send then failed. If the app crashes between the ack and this delete, the message
			// is sent again (at-least-once). That is harmless: decide only changes PENDING rows.
			if (!acked.isEmpty()) {
				db.sql("delete from verification_outbox where verification_id::text in (:ids)").param("ids", acked).update();
			}
			if (acked.size() < ids.size()) {
				// The first id only, never names or incomes.
				log.warn("Could not send verification(s) to Kafka; will retry. Unsent: {}, first: {}",
						ids.size() - acked.size(), ids.get(acked.size()));
			}
		}
		catch (Exception e) {
			// Nothing may escape: an escaping exception is logged as ERROR by the scheduler.
			log.warn("Outbox relay failed; will retry ({})", e.getClass().getSimpleName());
		}
	}

}
