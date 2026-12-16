package dev.rentalproof.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import com.jayway.jsonpath.JsonPath;

import dev.rentalproof.TestcontainersConfiguration;

/** Not @Transactional, for the same reason as VerificationTest: the listener runs on another thread. */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Import(TestcontainersConfiguration.class)
@ExtendWith(OutputCaptureExtension.class)
class VerificationKafkaTest {

	private static final String UUID_PATTERN = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";

	@Autowired
	MockMvc mvc;

	@Autowired
	JdbcClient db;

	@Autowired
	KafkaTemplate<String, String> kafka;

	@Autowired
	ConsumerFactory<String, String> consumerFactory;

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
	void aRepeatedMessageDoesNotChangeTheAnswer(CapturedOutput output) throws Exception {
		seedPayroll();
		String id = requestAndWait("75000");
		String decidedAt = decidedAt(id);

		db.sql("update payroll_record set annual_income = 1").update();
		kafka.send("verification-requests", id, id).get();

		await().atMost(Duration.ofSeconds(10)).until(() -> output.getAll().contains("Verification " + id + " skipped"));
		assertThat(JsonPath.<String>read(answerOf(id).getContentAsString(), "$.result")).isEqualTo("MEETS");
		assertThat(decidedAt(id)).isEqualTo(decidedAt);
	}

	@Test
	void unknownAndMalformedMessagesAreSkipped(CapturedOutput output) throws Exception {
		seedPayroll();
		String unknown = UUID.randomUUID().toString();
		kafka.send("verification-requests", unknown, unknown).get();
		kafka.send("verification-requests", "not-a-uuid", "not-a-uuid").get();

		String skippedUnknown = "Verification " + unknown + " skipped";
		String skippedBad = "is not a verification id; skipped";
		await().atMost(Duration.ofSeconds(10))
			.until(() -> output.getAll().contains(skippedUnknown) && output.getAll().contains(skippedBad));
		// No retries on either path: both counts must stay at exactly 1.
		await().during(Duration.ofSeconds(2))
			.atMost(Duration.ofSeconds(5))
			.until(() -> count(output.getAll(), skippedUnknown) == 1 && count(output.getAll(), skippedBad) == 1);
		assertThat(output.getAll()).doesNotContain("not-a-uuid");

		requestAndWait("75000");
	}

	@Test
	void aMessageWithNoValueIsSkippedWithoutAnError(CapturedOutput output) throws Exception {
		String key = "tombstone-" + UUID.randomUUID();
		kafka.send("verification-requests", key, null).get();

		await().atMost(Duration.ofSeconds(10)).until(() -> output.getAll().contains("is not a verification id; skipped"));
		// Give a retry or the error handler time to show up: the count must stay at exactly 1.
		await().during(Duration.ofSeconds(2))
			.atMost(Duration.ofSeconds(5))
			.until(() -> count(output.getAll(), "is not a verification id; skipped") == 1);
		// Only errors about this topic: an unrelated ERROR line from another bean must not fail this test.
		assertThat(output.getAll().lines().filter(l -> l.contains(" ERROR ") && l.contains(VerificationTopic.NAME)))
			.isEmpty();
		assertThat(output.getAll()).doesNotContain(key);
	}

	@Test
	void aVerificationCommittedButNeverSentIsStillDecided() throws Exception {
		seedPayroll();
		code("E1");
		long sc = db.sql("select id from share_code").query(Long.class).single();
		// Simulates a commit followed by a crash before any send: the row and its outbox row exist, no message.
		UUID id = db.sql("""
				insert into verification (share_code_id, agent_username, minimum_annual_income)
				values (?, 'agent', 75000) returning id
				""").param(sc).query(UUID.class).single();
		db.sql("insert into verification_outbox (verification_id) values (?)").param(id).update();

		await().atMost(Duration.ofSeconds(10))
			.until(() -> "DONE".equals(JsonPath.read(answerOf(id.toString()).getContentAsString(), "$.status")));
		assertThat(JsonPath.<String>read(answerOf(id.toString()).getContentAsString(), "$.result")).isEqualTo("MEETS");
		await().atMost(Duration.ofSeconds(10))
			.until(() -> db.sql("select count(*) from verification_outbox").query(Long.class).single() == 0);
	}

	@Test
	void theProducerGivesUpBeforeTheRelayStopsWaiting() {
		var config = kafka.getProducerFactory().getConfigurationProperties();
		// containsKey first: a missing setting must fail clearly, not with a NullPointerException.
		assertThat(config).containsKey("delivery.timeout.ms").containsKey("max.block.ms");
		// If the producer could keep trying longer than the relay waits, a send the relay gave up on
		// could still be delivered later and then be sent again.
		assertThat(Long.parseLong(config.get("delivery.timeout.ms").toString()))
			.isLessThan(OutboxRelay.SEND_WAIT.toMillis());
	}

	@Test
	void theMessageIsJustTheId() throws Exception {
		String id = JsonPath.read(request("75000").getContentAsString(), "$.id");

		try (Consumer<String, String> reader = consumerFactory.createConsumer("test-reader", null)) {
			reader.subscribe(List.of("verification-requests"));
			List<ConsumerRecord<String, String>> mine = new ArrayList<>();
			await().atMost(Duration.ofSeconds(10)).until(() -> {
				reader.poll(Duration.ofMillis(200)).forEach(r -> {
					if (id.equals(r.key())) {
						mine.add(r);
					}
				});
				return !mine.isEmpty();
			});
			assertThat(mine).hasSize(1);
			assertThat(mine.get(0).value()).isEqualTo(id).matches(UUID_PATTERN);
		}
	}

	@Test
	void nothingPrivateIsLogged(CapturedOutput output) throws Exception {
		seedPayroll();
		String code = code("E1");
		MockHttpServletResponse response = verify(code, "75000");
		assertThat(response.getStatus()).isEqualTo(202);
		await().atMost(Duration.ofSeconds(10)).until(() -> "DONE"
			.equals(JsonPath.read(answerOf(JsonPath.read(response.getContentAsString(), "$.id")).getContentAsString(),
					"$.status")));

		assertThat(output.getAll()).doesNotContain(code, "80123.45", "70123.45", "199999.00", "Test Person");
	}

	private static int count(String text, String part) {
		return text.split(java.util.regex.Pattern.quote(part), -1).length - 1;
	}

	private String decidedAt(String id) {
		return db.sql("select decided_at::text from verification where id = ?::uuid").param(id).query(String.class).single();
	}

	private String requestAndWait(String minimum) throws Exception {
		String id = JsonPath.read(request(minimum).getContentAsString(), "$.id");
		await().atMost(Duration.ofSeconds(10))
			.until(() -> "DONE".equals(JsonPath.read(answerOf(id).getContentAsString(), "$.status")));
		return id;
	}

	private MockHttpServletResponse request(String minimum) throws Exception {
		MockHttpServletResponse response = verify(code("E1"), minimum);
		assertThat(response.getStatus()).isEqualTo(202);
		return response;
	}

	private MockHttpServletResponse verify(String code, String minimum) throws Exception {
		return mvc
			.perform(post("/verifications").with(httpBasic("agent", password))
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"shareCode\":\"" + code + "\",\"minimumAnnualIncome\":" + minimum + "}"))
			.andReturn()
			.getResponse();
	}

	private MockHttpServletResponse answerOf(String id) throws Exception {
		return mvc.perform(get("/verifications/" + id).with(httpBasic("agent", password))).andReturn().getResponse();
	}

	private String code(String employeeRef) throws Exception {
		MockHttpServletResponse response = mvc
			.perform(post("/share-codes").with(httpBasic("acme", password))
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"employeeRef\":\"" + employeeRef + "\"}"))
			.andReturn()
			.getResponse();
		assertThat(response.getStatus()).isEqualTo(201);
		return JsonPath.read(response.getContentAsString(), "$.code");
	}

	private void seedPayroll() {
		insertRow("Acme Pty Ltd", "70123.45", "2026-11-01");
		insertRow("Acme Pty Ltd", "80123.45", "2026-12-01");
		insertRow("Globex Pty Ltd", "199999.00", "2026-12-15");
	}

	private void insertRow(String employer, String income, String date) {
		long employerId = db.sql("select id from employer where name = ?").param(employer).query(Long.class).single();
		UUID job = db.sql("insert into import_job (employer_id, file_name) values (?, 'test.csv') returning id")
			.param(employerId)
			.query(UUID.class)
			.single();
		db.sql("""
				insert into payroll_record
				  (employer_id, import_job_id, employee_ref, full_name, annual_income, employment_status, as_of_date)
				values (?, ?, 'E1', 'Test Person', ?::numeric, 'FULL_TIME', ?::date)
				""").params(employerId, job, income, date).update();
	}

}
