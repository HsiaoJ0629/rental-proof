package dev.rentalproof.verification;

import java.math.BigDecimal;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;


import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Service
class VerificationService {

	record Answer(UUID id, String status, String result, LocalDate asOfDate) {
	}

	private final JdbcClient db;

	private final ShareCodeService codes;

	private final TransactionTemplate transaction;

	VerificationService(JdbcClient db, ShareCodeService codes, TransactionTemplate transaction) {
		this.db = db;
		this.codes = codes;
		this.transaction = transaction;
	}

	UUID request(String agentUsername, String code, BigDecimal minimum) {
		// TransactionTemplate and not @Transactional: a method calling another method of its own
		// class skips Spring's proxy, so the annotation would silently do nothing.
		return transaction.execute(status -> {
			try {
				var redeemed = codes.redeem(code).orElseThrow(() -> new ResponseStatusException(
						HttpStatus.BAD_REQUEST, "This share code can't be used"));
				// Same text for unknown, used and expired codes: different answers would tell an
				// attacker which codes exist.
				// No ON CONFLICT: a re-POST fails at redeem, so this insert is never retried. A
				// share_code_id unique violation would be a bug and must fail loudly (500).
				UUID id = db.sql("""
						insert into verification (share_code_id, agent_username, minimum_annual_income)
						values (?, ?, ?) returning id
						""").params(redeemed.shareCodeId(), agentUsername, minimum).query(UUID.class).single();
				// Outbox: this row and the verification commit together, and OutboxRelay sends the Kafka
				// message afterwards. Sending inside the request would be a "dual write" (database and
				// Kafka, which cannot commit together); a crash between them loses the message.
				// The message is the id only: Kafka keeps messages on disk for days and anyone with
				// access to the topic can read them. The listener reads the rest from PostgreSQL.
				// No ON CONFLICT: same transaction as the insert above and never retried alone, so a
				// conflict would be a bug and must fail loudly.
				db.sql("insert into verification_outbox (verification_id) values (?)").param(id).update();
				return id;
			}
			catch (NoSuchAlgorithmException e) {
				throw new IllegalStateException(e);
			}
		});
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
