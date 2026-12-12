package dev.rentalproof.verification;

import java.math.BigDecimal;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Service
class VerificationService {

	private static final Logger log = LoggerFactory.getLogger(VerificationService.class);

	record Answer(UUID id, String status, String result, LocalDate asOfDate) {
	}

	private final JdbcClient db;

	private final ShareCodeService codes;

	private final TransactionTemplate transaction;

	private final KafkaTemplate<String, String> kafka;

	VerificationService(JdbcClient db, ShareCodeService codes, TransactionTemplate transaction,
			KafkaTemplate<String, String> kafka) {
		this.kafka = kafka;
		this.db = db;
		this.codes = codes;
		this.transaction = transaction;
	}

	UUID request(String agentUsername, String code, BigDecimal minimum) {
		// TransactionTemplate and not @Transactional: a method calling another method of its own
		// class skips Spring's proxy, so the annotation would silently do nothing.
		UUID id = transaction.execute(status -> {
			try {
				var redeemed = codes.redeem(code).orElseThrow(() -> new ResponseStatusException(
						HttpStatus.BAD_REQUEST, "This share code can't be used"));
				// Same text for unknown, used and expired codes: different answers would tell an
				// attacker which codes exist.
				// No ON CONFLICT: a re-POST fails at redeem, so this insert is never retried. A
				// share_code_id unique violation would be a bug and must fail loudly (500).
				return db.sql("""
						insert into verification (share_code_id, agent_username, minimum_annual_income)
						values (?, ?, ?) returning id
						""").params(redeemed.shareCodeId(), agentUsername, minimum).query(UUID.class).single();
			}
			catch (NoSuchAlgorithmException e) {
				throw new IllegalStateException(e);
			}
		});
		// Published after the commit. Inside the transaction the listener could look before the commit,
		// find no row, skip the message, and the row would stay PENDING for ever.
		// The message holds only the id: Kafka keeps messages on disk for days and anyone with access
		// to the topic can read them. The listener reads the rest from PostgreSQL.
		// The key is the id, so all messages about one verification go to the same partition.
		// shortcut: the row is committed before the message is sent, so if sending fails the code is used up and the row stays PENDING for ever (the "dual write" problem). Upgrade to a transactional outbox when a lost request matters.
		try {
			kafka.send(VerificationTopic.NAME, id.toString(), id.toString()).get(10, TimeUnit.SECONDS);
		}
		catch (ExecutionException | TimeoutException | KafkaException e) {
			log.warn("Could not queue verification {}", id);
			throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Could not queue the verification");
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Could not queue the verification");
		}
		return id;
	}

	/** Returns how many rows changed: 0 means unknown or already decided. */
	int decide(UUID id) {
		// The status = 'PENDING' guard makes this safe to run twice: the second run changes nothing.
		// The existing unique index (employer_id, employee_ref, as_of_date) makes the lookup fast.
		// The income stays in SQL; it is never read into Java.
		return db.sql("""
				update verification v set status = 'DONE', decided_at = now(),
				  result = case when p.annual_income is null then 'NO_DATA'
				                when p.annual_income >= v.minimum_annual_income then 'MEETS'
				                else 'DOES_NOT_MEET' end,
				  as_of_date = p.as_of_date
				from share_code s
				left join lateral (
				  select annual_income, as_of_date from payroll_record
				  where employer_id = s.employer_id and employee_ref = s.employee_ref
				  order by as_of_date desc limit 1
				) p on true
				where v.id = ? and v.status = 'PENDING' and s.id = v.share_code_id
				""").param(id).update();
	}

	Optional<Answer> find(UUID id, String agentUsername) {
		return db.sql("select id, status, result, as_of_date from verification where id = ? and agent_username = ?")
			.params(id, agentUsername)
			.query(Answer.class)
			.optional();
	}

}
