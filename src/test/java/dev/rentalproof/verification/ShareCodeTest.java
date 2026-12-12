package dev.rentalproof.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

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
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

import com.jayway.jsonpath.JsonPath;

import dev.rentalproof.TestcontainersConfiguration;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Import(TestcontainersConfiguration.class)
@Transactional
@ExtendWith(OutputCaptureExtension.class)
class ShareCodeTest {

	@Autowired
	JdbcClient db;

	@Autowired
	MockMvc mvc;

	@Value("${rentalproof.demo-password}")
	String demoPassword;

	private String create(String user, String body, int expectedStatus) throws Exception {
		return mvc.perform(post("/share-codes").with(httpBasic(user, demoPassword))
				.contentType(MediaType.APPLICATION_JSON).content(body))
			.andExpect(status().is(expectedStatus))
			.andReturn().getResponse().getContentAsString();
	}

	private long count() {
		return db.sql("select count(*) from share_code").query(Long.class).single();
	}

	private long employerId(String name) {
		return db.sql("select id from employer where name = ?").param(name).query(Long.class).single();
	}

	@Test
	void createsAHashedSingleUseCodeForTheLoggedInEmployer() throws Exception {
		long acme = employerId("Acme Pty Ltd");
		long globex = employerId("Globex Pty Ltd");

		String json = create("acme", "{\"employeeRef\":\"E1\",\"employerId\":" + globex + "}", 201);

		String code = JsonPath.read(json, "$.code");
		assertThat(code).matches("^[A-Za-z0-9_-]{22,}$");
		Instant expires = Instant.parse(JsonPath.<String>read(json, "$.expiresAt"));
		assertThat(Duration.between(Instant.now().plus(Duration.ofDays(7)), expires).abs())
			.isLessThan(Duration.ofMinutes(1));

		assertThat(db.sql("select employer_id from share_code").query(Long.class).single()).isEqualTo(acme);
		assertThat(db.sql("select count(*) from share_code where code_hash = sha256(convert_to(:code, 'UTF8'))")
			.param("code", code).query(Long.class).single()).isEqualTo(1);
		assertThat(db.sql("select employee_ref from share_code").query(String.class).single()).isEqualTo("E1");
		List<String> textColumns = db.sql("""
				select column_name from information_schema.columns
				where table_name = 'share_code' and data_type in ('text', 'character varying', 'character')
				""").query(String.class).list();
		assertThat(textColumns).containsExactly("employee_ref");
	}

	@Test
	void badEmployeeRefsAreRejected() throws Exception {
		String[] bodies = { "{\"employeeRef\":\"  \"}", "{}", "{\"employeeRef\":null}",
				"{\"employeeRef\":\"" + "x".repeat(51) + "\"}", "{\"employeeRef\":\"a\\u0007b\"}" };
		for (String body : bodies) {
			create("acme", body, 400);
		}
		assertThat(count()).isZero();
	}

	@Test
	void twoRequestsGiveTwoDifferentCodes() throws Exception {
		String a = JsonPath.read(create("acme", "{\"employeeRef\":\"E1\"}", 201), "$.code");
		String b = JsonPath.read(create("acme", "{\"employeeRef\":\"E1\"}", 201), "$.code");
		assertThat(a).isNotEqualTo(b);
		assertThat(count()).isEqualTo(2);
	}

	@Test
	void theCodeIsNeverLogged(CapturedOutput output) throws Exception {
		String code = JsonPath.read(create("acme", "{\"employeeRef\":\"E1\"}", 201), "$.code");
		assertThat(output.getAll()).doesNotContain(code);
	}

}
