package dev.rentalproof;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

/**
 * Runs the whole app against a real PostgreSQL, which Testcontainers starts in Docker and throws
 * away afterwards. An in-memory database such as H2 would be faster, but it handles constraints and
 * ON CONFLICT differently, so a passing test wouldn't prove much.
 *
 * Transactional on a test means every change is rolled back, so tests can't affect each other.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Import(TestcontainersConfiguration.class)
@Transactional
class DatabaseTest {

	@Autowired
	JdbcClient db;

	@Autowired
	MockMvc mvc;

	@Value("${rentalproof.demo-password}")
	String demoPassword;

	@Test
	void demoUsersCanLogInAndEachEmployerHasItsOwnId() throws Exception {
		mvc.perform(get("/me").with(httpBasic("acme", demoPassword)))
			.andExpect(status().isOk())
			.andExpect(jsonPath("$.employerId").value(employerId("Acme Pty Ltd")));
		mvc.perform(get("/me").with(httpBasic("agent", demoPassword)))
			.andExpect(status().isOk())
			.andExpect(jsonPath("$.role").value("AGENT"));
		assertThat(employerId("Acme Pty Ltd")).isNotEqualTo(employerId("Globex Pty Ltd"));
	}

	@Test
	void theSamePayrollRowCannotBeSavedTwice() {
		long acme = employerId("Acme Pty Ltd");
		insertRecord(acme, newJob(acme), "E1", "75000.00");

		UUID secondJob = newJob(acme);
		assertThatThrownBy(() -> insertRecord(acme, secondJob, "E1", "75000.00"))
			.isInstanceOf(DuplicateKeyException.class);
	}

	@Test
	void twoEmployersCanUseTheSameEmployeeRef() {
		long acme = employerId("Acme Pty Ltd");
		long globex = employerId("Globex Pty Ltd");

		insertRecord(acme, newJob(acme), "E1", "75000.00");
		insertRecord(globex, newJob(globex), "E1", "82000.00");

		assertThat(db.sql("select count(*) from payroll_record where employee_ref = 'E1'").query(Long.class).single())
			.isEqualTo(2);
	}

	@Test
	void negativeIncomeIsRejectedByTheDatabase() {
		long acme = employerId("Acme Pty Ltd");
		UUID job = newJob(acme);

		assertThatThrownBy(() -> insertRecord(acme, job, "E1", "-1.00"))
			.isInstanceOf(DataIntegrityViolationException.class);
	}

	@Test
	void anEmployerLoginMustBelongToAnEmployer() {
		assertThatThrownBy(() -> db
			.sql("insert into app_user (username, password_hash, role, employer_id) values ('x', 'x', 'EMPLOYER', null)")
			.update()).isInstanceOf(DataIntegrityViolationException.class);
	}

	private long employerId(String name) {
		return db.sql("select id from employer where name = ?").param(name).query(Long.class).single();
	}

	private UUID newJob(long employerId) {
		return db.sql("insert into import_job (employer_id, file_name) values (?, 'test.csv') returning id")
			.param(employerId)
			.query(UUID.class)
			.single();
	}

	private void insertRecord(long employerId, UUID jobId, String employeeRef, String income) {
		db.sql("""
				insert into payroll_record
				  (employer_id, import_job_id, employee_ref, full_name, annual_income, employment_status, as_of_date)
				values (?, ?, ?, 'Test Person', ?::numeric, 'FULL_TIME', date '2026-12-01')
				""").params(employerId, jobId, employeeRef, income).update();
	}

}
