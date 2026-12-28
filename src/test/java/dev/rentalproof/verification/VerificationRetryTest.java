package dev.rentalproof.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doAnswer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import dev.rentalproof.TestcontainersConfiguration;

/** Separate from VerificationKafkaTest because the spy needs its own application context. */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Import(TestcontainersConfiguration.class)
class VerificationRetryTest {

	@Autowired
	JdbcClient db;

	@Autowired
	KafkaTemplate<String, String> kafka;

	@Autowired
	ConsumerFactory<String, String> consumerFactory;

	@MockitoSpyBean
	VerificationService verifications;

	// System.nanoTime() of each call to decide for the test's own id.
	private final List<Long> attempts = new CopyOnWriteArrayList<>();

	@BeforeEach
	@AfterEach
	void cleanTables() {
		db.sql("delete from verification").update();
		db.sql("delete from share_code").update();
	}

	@Test
	void aTemporaryFailureIsRetriedUntilItRecovers() throws Exception {
		UUID id = pendingVerification();
		doAnswer(call -> {
			attempts.add(System.nanoTime());
			if (attempts.size() <= 2) {
				// Not a database exception, so a handler that retries only those is caught.
				throw new IllegalStateException("made-up failure");
			}
			return call.callRealMethod();
		}).when(verifications).decide(id);

		kafka.send("verification-requests", 1, id.toString(), id.toString()).get();

		await().atMost(Duration.ofSeconds(30)).until(() -> "DONE".equals(status(id)));
		// Same partition, so once this is in the dead-letter topic, the id would be there too.
		String poison = "poison-" + UUID.randomUUID();
		kafka.send("verification-requests", 1, poison, "not-a-uuid").get();
		assertThat(deadLettersUpTo(poison)).noneMatch(r -> id.toString().equals(r.key()));
		assertThat(attempts).hasSize(3);
	}

	@Test
	void aLastingFailureGoesToTheDeadLetterTopicAfterFourAttempts() throws Exception {
		UUID id = pendingVerification();
		doAnswer(call -> {
			attempts.add(System.nanoTime());
			// The type changes after the first attempt, as when an outage cuts off a running query.
			if (attempts.size() == 1) {
				throw new DataAccessResourceFailureException("made-up failure");
			}
			throw new CannotGetJdbcConnectionException("made-up failure");
		}).when(verifications).decide(id);

		kafka.send("verification-requests", 2, id.toString(), id.toString()).get();

		List<ConsumerRecord<String, String>> mine = deadLettersUpTo(id.toString()).stream()
			.filter(r -> id.toString().equals(r.key()))
			.toList();
		assertThat(mine).hasSize(1);
		assertThat(mine.get(0).value()).isEqualTo(id.toString());
		assertThat(mine.get(0).partition()).isEqualTo(2);
		assertThat(attempts).hasSize(4);
		List<Long> gaps = IntStream.range(1, attempts.size())
			.mapToObj(i -> Duration.ofNanos(attempts.get(i) - attempts.get(i - 1)).toMillis())
			.toList();
		assertThat(gaps.get(0)).as("gaps in ms: %s", gaps).isBetween(900L, 1900L);
		assertThat(gaps.get(1)).as("gaps in ms: %s", gaps).isBetween(1900L, 3900L);
		assertThat(gaps.get(2)).as("gaps in ms: %s", gaps).isBetween(3900L, 7900L);
		assertThat(status(id)).isEqualTo("PENDING");

		// The partition moves on.
		UUID next = pendingVerification();
		kafka.send("verification-requests", 2, next.toString(), next.toString()).get();
		await().atMost(Duration.ofSeconds(10)).until(() -> "DONE".equals(status(next)));
	}

	// Inserted directly, without an outbox row, so the relay sends nothing.
	private UUID pendingVerification() {
		long code = db.sql("""
				insert into share_code (code_hash, employer_id, employee_ref, expires_at)
				select convert_to(gen_random_uuid()::text, 'UTF8'), id, 'E1', now() + interval '1 day'
				from employer where name = 'Acme Pty Ltd' returning id
				""").query(Long.class).single();
		return db.sql("""
				insert into verification (share_code_id, agent_username, minimum_annual_income)
				values (?, 'agent', 75000) returning id
				""").param(code).query(UUID.class).single();
	}

	private String status(UUID id) {
		return db.sql("select status from verification where id = ?").param(id).query(String.class).single();
	}

	// Reads the dead-letter topic until a record with this key arrives, then 2 s longer so that a second
	// copy would be seen too. Returns everything read.
	private List<ConsumerRecord<String, String>> deadLettersUpTo(String key) {
		try (Consumer<String, String> reader = consumerFactory.createConsumer("dlt-reader-" + UUID.randomUUID(),
				null)) {
			reader.subscribe(List.of("verification-requests.DLT"));
			List<ConsumerRecord<String, String>> all = new ArrayList<>();
			// 30 s: longer than all the waits, even with one retry too many.
			await("a dead-letter record with key " + key).atMost(Duration.ofSeconds(30)).until(() -> {
				reader.poll(Duration.ofMillis(200)).forEach(all::add);
				return all.stream().anyMatch(r -> key.equals(r.key()));
			});
			long end = System.nanoTime() + Duration.ofSeconds(2).toNanos();
			while (System.nanoTime() < end) {
				reader.poll(Duration.ofMillis(200)).forEach(all::add);
			}
			return all;
		}
	}

}
