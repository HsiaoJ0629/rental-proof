package dev.rentalproof.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.jayway.jsonpath.JsonPath;

import dev.rentalproof.TestcontainersConfiguration;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Import(TestcontainersConfiguration.class)
@ExtendWith(OutputCaptureExtension.class)
class VerificationPublishFailureTest {

	@Autowired
	MockMvc mvc;

	@Autowired
	JdbcClient db;

	@MockitoBean
	KafkaTemplate<String, String> kafka;

	@Value("${rentalproof.demo-password}")
	String password;

	@BeforeEach
	@AfterEach
	void cleanTables() {
		for (String table : List.of("verification", "share_code", "payroll_record", "import_error", "import_job")) {
			db.sql("delete from " + table).update();
		}
	}

	@Test
	void aRequestIsKeptWhileKafkaIsDown(CapturedOutput output) throws Exception {
		// Stubbed once, before the POST: re-stubbing while the relay thread calls the mock is not thread-safe.
		AtomicBoolean up = new AtomicBoolean(false);
		when(kafka.send(anyString(), anyString(), anyString())).thenAnswer(i -> up.get()
				? CompletableFuture.completedFuture(null)
				: CompletableFuture.failedFuture(new org.springframework.kafka.KafkaException("test: broker down")));
		MockHttpServletResponse created = mvc
			.perform(post("/share-codes").with(httpBasic("acme", password))
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"employeeRef\":\"E1\"}"))
			.andReturn()
			.getResponse();
		String code = JsonPath.read(created.getContentAsString(), "$.code");

		assertThat(verify(code)).isEqualTo(202);

		assertThat(db.sql("select status from verification").query(String.class).list()).containsExactly("PENDING");
		await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> outboxCount() == 1);
		assertThat(db.sql("select count(*) from share_code where used_at is null").query(Long.class).single()).isZero();
		assertThat(verify(code)).isEqualTo(400);
		assertThat(output.getAll()).contains("will retry").doesNotContain(" ERROR ").doesNotContain(code);

		up.set(true);
		await().atMost(Duration.ofSeconds(5)).until(() -> outboxCount() == 0);
	}

	@Test
	void aFailedOutboxInsertLeavesNoVerificationAndKeepsTheCode() throws Exception {
		String code = JsonPath.read(mvc
			.perform(post("/share-codes").with(httpBasic("acme", password))
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"employeeRef\":\"E1\"}"))
			.andReturn()
			.getResponse()
			.getContentAsString(), "$.code");
		// A trigger is SQL that PostgreSQL runs on every insert into a table. This one makes the outbox
		// insert fail, standing in for a crash between the two inserts. If the outbox insert ran in its
		// own transaction, the verification and the used-up code would already be committed here, and
		// the request would stay PENDING forever with no message to send.
		db.sql("""
				create function fail_outbox_insert() returns trigger language plpgsql
				as $$ begin raise exception 'test: outbox insert failed'; end $$
				""").update();
		db.sql("""
				create trigger fail_outbox_insert before insert on verification_outbox
				for each row execute function fail_outbox_insert()
				""").update();
		try {
			try {
				verify(code);
			}
			catch (Exception expected) {
				// MockMvc rethrows the unhandled database error instead of answering 500.
			}
		}
		finally {
			db.sql("drop trigger fail_outbox_insert on verification_outbox").update();
			db.sql("drop function fail_outbox_insert()").update();
		}

		assertThat(db.sql("select count(*) from verification").query(Long.class).single()).isZero();
		assertThat(db.sql("select count(*) from share_code where used_at is null").query(Long.class).single()).isOne();
	}

	private long outboxCount() {
		return db.sql("select count(*) from verification_outbox").query(Long.class).single();
	}

	private int verify(String code) throws Exception {
		return mvc
			.perform(post("/verifications").with(httpBasic("agent", password))
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"shareCode\":\"" + code + "\",\"minimumAnnualIncome\":1}"))
			.andReturn()
			.getResponse()
			.getStatus();
	}

}
