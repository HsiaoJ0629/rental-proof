package dev.rentalproof.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import javax.sql.DataSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import dev.rentalproof.TestcontainersConfiguration;

/**
 * Calls the relay round directly. The scheduler is effectively off (one hour), so only the test
 * decides when a round runs. Not @Transactional: the locks and the listener need real commits.
 */
@SpringBootTest(properties = "rentalproof.outbox.poll-delay-ms=3600000")
@ActiveProfiles("local")
@Import(TestcontainersConfiguration.class)
class OutboxRelayTest {

	@Autowired
	OutboxRelay relay;

	@Autowired
	JdbcClient db;

	@Autowired
	DataSource dataSource;

	// KafkaTemplate<?, ?> because Boot declares the bean with wildcards; <String, String> finds no bean.
	@MockitoSpyBean
	KafkaTemplate<?, ?> kafka;

	@BeforeEach
	@AfterEach
	void cleanTables() {
		for (String table : List.of("verification", "share_code", "payroll_record", "import_error", "import_job")) {
			db.sql("delete from " + table).update();
		}
	}

	@Test
	void aRowLockedByAnotherInstanceIsSkippedNotWaitedFor() throws Exception {
		UUID a = queued("1 minute");
		UUID b = queued("0 minutes");

		try (Connection other = dataSource.getConnection()) {
			other.setAutoCommit(false);
			try {
				lock(other, a);
				// Without SKIP LOCKED the round would block on A's row until we let go: the timeout fails it.
				assertTimeoutPreemptively(Duration.ofSeconds(15), relay::relay);
				assertThat(outboxIds()).containsExactly(a);
			}
			finally {
				other.rollback();
			}
		}
		relay.relay();
		assertThat(outboxIds()).isEmpty();
		await().atMost(Duration.ofSeconds(10)).until(() -> doneCount(a, b) == 2);
	}

	@Test
	@SuppressWarnings("unchecked")
	void theRowStaysLockedWhileTheMessageIsBeingSent() throws Exception {
		UUID a = queued("0 minutes");
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		doAnswer(invocation -> {
			entered.countDown();
			release.await(30, TimeUnit.SECONDS);
			return invocation.callRealMethod();
		}).when((KafkaTemplate<Object, Object>) kafka).send(eq(VerificationTopic.NAME), eq(a.toString()), any());

		ExecutorService pool = Executors.newSingleThreadExecutor();
		try {
			Future<?> round = pool.submit(relay::relay);
			assertThat(entered.await(15, TimeUnit.SECONDS)).isTrue();
			try (Connection other = dataSource.getConnection(); Statement st = other.createStatement()) {
				// count(*) cannot be combined with FOR UPDATE directly, hence the subquery.
				ResultSet rs = st.executeQuery("""
						select count(*) from (select 1 from verification_outbox
						where verification_id = '%s' for update skip locked) x
						""".formatted(a));
				rs.next();
				// 0: the first round still holds the row, so a second instance would skip it.
				assertThat(rs.getInt(1)).isZero();
			}
			finally {
				release.countDown();
			}
			round.get(30, TimeUnit.SECONDS);
		}
		finally {
			release.countDown();
			pool.shutdownNow();
		}
		assertThat(outboxIds()).isEmpty();
	}

	/** A verification and its outbox row; the outbox row's age is set so the order is known. */
	private UUID queued(String age) {
		long employerId = db.sql("select id from employer where name = 'Acme Pty Ltd'").query(Long.class).single();
		long code = db.sql("""
				insert into share_code (code_hash, employer_id, employee_ref, expires_at)
				values (decode(md5(random()::text), 'hex'), ?, 'E1', now() + interval '1 day') returning id
				""").param(employerId).query(Long.class).single();
		UUID id = db.sql("""
				insert into verification (share_code_id, agent_username, minimum_annual_income)
				values (?, 'agent', 1) returning id
				""").param(code).query(UUID.class).single();
		// Older rows sort first: "1 minute" is A, "0 minutes" is B.
		db.sql("insert into verification_outbox (verification_id, created_at) values (?, now() - ?::interval)")
			.params(id, age)
			.update();
		return id;
	}

	private static void lock(Connection connection, UUID id) throws Exception {
		try (Statement st = connection.createStatement()) {
			st.executeQuery("select verification_id from verification_outbox where verification_id = '%s' for update"
				.formatted(id));
		}
	}

	private List<UUID> outboxIds() {
		return db.sql("select verification_id from verification_outbox").query(UUID.class).list();
	}

	private long doneCount(UUID a, UUID b) {
		return db.sql("select count(*) from verification where status = 'DONE' and id in (?, ?)")
			.params(a, b)
			.query(Long.class)
			.single();
	}

}
