package dev.rentalproof.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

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
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import com.jayway.jsonpath.JsonPath;

import dev.rentalproof.TestcontainersConfiguration;

/**
 * Not @Transactional: the race test needs rows that are really committed, so we clean the tables
 * ourselves, as PayrollImportTest does.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Import(TestcontainersConfiguration.class)
@ExtendWith(OutputCaptureExtension.class)
class VerificationTest {

	@Autowired
	MockMvc mvc;

	@Autowired
	JdbcClient db;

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
	void decidesFromTheNewestRowOfTheRightEmployer() throws Exception {
		seedPayroll();

		assertThat(verifyAndWait(code("E1"), "75000")).containsEntry("result", "MEETS")
			.containsEntry("asOfDate", "2026-12-01");
		// The globex row (199999, newer) must not count: 90000 is above acme's newest 80123.45.
		assertThat(verifyAndWait(code("E1"), "90000")).containsEntry("result", "DOES_NOT_MEET")
			.containsEntry("asOfDate", "2026-12-01");
		assertThat(verifyAndWait(code("NOPE"), "1")).containsEntry("result", "NO_DATA").containsEntry("asOfDate", null);
	}

	@Test
	void theAnswerHoldsNothingPrivate() throws Exception {
		seedPayroll();

		assertThat(verifyAndWait(code("E1"), "75000").keySet()).containsExactlyInAnyOrder("id", "status", "result",
				"asOfDate");
	}

	@Test
	void everyUnusableCodeGetsTheSameAnswer() throws Exception {
		String used = code("E1");
		assertThat(request("agent", used, "1").getStatus()).isEqualTo(202);
		long before = count("verification");

		String expired = code("E1");
		db.sql("update share_code set expires_at = created_at + interval '1 millisecond' where code_hash = sha256(convert_to(:code, 'UTF8'))")
			.param("code", expired)
			.update();

		MockHttpServletResponse again = request("agent", used, "1");
		MockHttpServletResponse unknown = request("agent", "x".repeat(22), "1");
		MockHttpServletResponse late = request("agent", expired, "1");

		assertThat(List.of(again.getStatus(), unknown.getStatus(), late.getStatus())).containsOnly(400);
		assertThat(again.getErrorMessage()).isNotNull().isEqualTo(unknown.getErrorMessage())
			.isEqualTo(late.getErrorMessage());
		assertThat(count("verification")).isEqualTo(before);
	}

	@Test
	void aCodeCanBeUsedOnlyOnceEvenWhenTwoRequestsRace() throws Exception {
		ExecutorService pool = Executors.newFixedThreadPool(2);
		try {
			for (int round = 0; round < 10; round++) {
				String code = code("E1");
				Callable<Integer> post = () -> request("agent", code, "1").getStatus();
				Future<Integer> a = pool.submit(post);
				Future<Integer> b = pool.submit(post);
				List<Integer> statuses = new ArrayList<>(List.of(a.get(), b.get()));
				statuses.sort(null);
				assertThat(statuses).containsExactly(202, 400);
			}
		}
		finally {
			pool.shutdownNow();
		}
		assertThat(count("verification")).isEqualTo(10);
		assertThat(db.sql("select count(*) from share_code where used_at is null").query(Long.class).single()).isZero();
	}

	@Test
	void badInputLeavesTheCodeUsable() throws Exception {
		String code = code("E1");
		for (String minimum : List.of("null", "-1", "12345678901", "1.001")) {
			assertThat(postJson("agent", "{\"shareCode\":\"" + code + "\",\"minimumAnnualIncome\":" + minimum + "}")
				.getStatus()).isEqualTo(400);
		}
		for (String shareCode : List.of("null", "\"  \"", "\"" + "x".repeat(101) + "\"")) {
			assertThat(postJson("agent", "{\"shareCode\":" + shareCode + ",\"minimumAnnualIncome\":1}").getStatus())
				.isEqualTo(400);
		}
		assertThat(db.sql("select used_at is null from share_code where code_hash = sha256(convert_to(:code, 'UTF8'))")
			.param("code", code)
			.query(Boolean.class)
			.single()).isTrue();
		assertThat(request("agent", code, "1").getStatus()).isEqualTo(202);
	}

	@Test
	void onlyTheAskingAgentCanSeeTheVerification() throws Exception {
		String id = JsonPath.read(request("agent", code("E1"), "1").getContentAsString(), "$.id");

		assertThat(getAs("agent2", "/verifications/" + id).getStatus()).isEqualTo(404);
		assertThat(getAs("acme", "/verifications/" + id).getStatus()).isEqualTo(403);
		assertThat(getAs("agent", "/verifications/" + UUID.randomUUID()).getStatus()).isEqualTo(404);
	}

	@Test
	void theAgentComesFromTheLoginNotTheBody() throws Exception {
		String body = "{\"shareCode\":\"" + code("E1") + "\",\"minimumAnnualIncome\":1,\"agentUsername\":\"agent2\"}";
		String id = JsonPath.read(postJson("agent", body).getContentAsString(), "$.id");

		assertThat(db.sql("select agent_username from verification where id = ?::uuid")
			.param(id)
			.query(String.class)
			.single()).isEqualTo("agent");
	}

	@Test
	void nothingPrivateIsLogged(CapturedOutput output) throws Exception {
		seedPayroll();
		String code = code("E1");
		MockHttpServletResponse response = request("agent", code, "75000");
		assertThat(response.getStatus()).isEqualTo(202);
		answer(JsonPath.read(response.getContentAsString(), "$.id"));

		assertThat(output.getAll()).doesNotContain(code, "80123", "70123", "199999", "Test Person");
	}

	@Test
	void theVerificationTableHoldsNoEmployerOrEmployeeData() {
		assertThat(db.sql("""
				select count(*) from information_schema.columns where table_name = 'verification'
				and column_name in ('employer_id', 'employee_ref', 'full_name', 'annual_income')
				""").query(Long.class).single()).isZero();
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

	private String code(String employeeRef) throws Exception {
		MockHttpServletResponse response = mvc
			.perform(post("/share-codes").with(httpBasic("acme", password)).contentType(MediaType.APPLICATION_JSON)
				.content("{\"employeeRef\":\"" + employeeRef + "\"}"))
			.andReturn()
			.getResponse();
		assertThat(response.getStatus()).isEqualTo(201);
		return JsonPath.read(response.getContentAsString(), "$.code");
	}

	private MockHttpServletResponse request(String user, String code, String minimum) throws Exception {
		return postJson(user, "{\"shareCode\":\"" + code + "\",\"minimumAnnualIncome\":" + minimum + "}");
	}

	private MockHttpServletResponse postJson(String user, String json) throws Exception {
		return mvc
			.perform(post("/verifications")
				.with(httpBasic(user, password))
				.contentType(MediaType.APPLICATION_JSON)
				.content(json))
			.andReturn()
			.getResponse();
	}

	private MockHttpServletResponse getAs(String user, String path) throws Exception {
		return mvc.perform(get(path).with(httpBasic(user, password))).andReturn().getResponse();
	}

	private Map<String, Object> answer(String id) throws Exception {
		await().atMost(Duration.ofSeconds(10)).until(() -> {
			MockHttpServletResponse r = getAs("agent", "/verifications/" + id);
			return r.getStatus() == 200 && "DONE".equals(JsonPath.read(r.getContentAsString(), "$.status"));
		});
		return JsonPath.read(getAs("agent", "/verifications/" + id).getContentAsString(), "$");
	}

	private Map<String, Object> verifyAndWait(String code, String minimum) throws Exception {
		MockHttpServletResponse response = request("agent", code, minimum);
		assertThat(response.getStatus()).isEqualTo(202);
		String id = JsonPath.read(response.getContentAsString(), "$.id");
		assertThat(response.getHeader("Location")).isEqualTo("/verifications/" + id);
		return answer(id);
	}

	private long count(String table) {
		return db.sql("select count(*) from " + table).query(Long.class).single();
	}

}
