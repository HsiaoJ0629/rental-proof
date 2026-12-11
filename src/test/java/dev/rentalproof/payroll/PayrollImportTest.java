package dev.rentalproof.payroll;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.startsWith;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;

import com.jayway.jsonpath.JsonPath;

import dev.rentalproof.TestcontainersConfiguration;

/**
 * Uploads real files and checks what ends up in a real PostgreSQL.
 *
 * Unlike DatabaseTest, this can't use @Transactional to undo its changes. The import runs on another
 * thread with its own transactions, so it wouldn't see this test's data and rolling back wouldn't
 * remove its rows. We clean the tables ourselves instead.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Import(TestcontainersConfiguration.class)
@ExtendWith(OutputCaptureExtension.class)
class PayrollImportTest {

	@Autowired
	MockMvc mvc;

	@Autowired
	JdbcClient db;

	@Autowired
	TransactionTemplate transaction;

	@Value("${rentalproof.demo-password}")
	String password;

	@Value("${rentalproof.upload-dir}")
	Path uploadDir;

	@TempDir
	Path folder;

	@BeforeEach
	@AfterEach
	void cleanTables() {
		for (String table : List.of("payroll_record", "import_error", "import_job")) {
			db.sql("delete from " + table).update();
		}
	}

	@Test
	void savesGoodRowsAndReportsBadOnesByLineNumber() throws Exception {
		// Every 100th of 5,000 rows is bad: 50 in total, 10 of each kind. The 10 that repeat an
		// employee look fine on their own, so they count as duplicates and not as rejected.
		String job = uploadAndWait("acme", generate(5000, 100));

		assertProgress(job, "COMPLETED", 5000, 4950, 40, 10);
		assertThat(count("payroll_record")).isEqualTo(4950);
		// Row 100 is on line 101, because line 1 is the header. Line 401 is a duplicate.
		assertThat(db.sql("select line_number from import_error order by line_number limit 4").query(Long.class).list())
			.containsExactly(101L, 201L, 301L, 501L);
	}

	@Test
	void importingTheSameFileTwiceChangesNothing() throws Exception {
		byte[] file = generate(2500, 0);
		uploadAndWait("acme", file);

		String secondJob = uploadAndWait("acme", file);

		assertProgress(secondJob, "COMPLETED", 2500, 0, 0, 2500);
		assertThat(count("payroll_record")).isEqualTo(2500);
	}

	@Test
	void anotherEmployerCannotSeeTheImport() throws Exception {
		String job = uploadAndWait("acme", generate(10, 0));

		mvc.perform(get("/imports/" + job).with(httpBasic("globex", password))).andExpect(status().isNotFound());
	}

	@Test
	void aFileWithTheWrongColumnsIsRefusedStraightAway() throws Exception {
		for (String content : List.of("", "name,salary\nAva,1\n", "employee_ref,full_name\n")) {
			mvc.perform(multipart("/imports").file(upload(content.getBytes())).with(httpBasic("acme", password)))
				.andExpect(status().isBadRequest());
		}
		assertThat(count("import_job")).isZero();
	}

	@Test
	void everyRowIsCountedEvenInAnExcelFile() throws Exception {
		// Excel adds an invisible first character and Windows line endings. Batch also treats lines
		// starting with # as comments unless told not to, and those rows would silently vanish.
		String file = "\uFEFF" + PayrollLineParser.HEADER + "\r\n" + "E1,Ava Chen,75000.00,FULL_TIME,2026-12-01\r\n"
				+ "#E2,Leo Kim,80000.00,CASUAL,2026-12-01\r\n" + "\r\n" + "E3,Mia Smith,unknown,CASUAL,2026-12-01\r\n";

		String job = uploadAndWait("acme", file.getBytes(StandardCharsets.UTF_8));

		assertProgress(job, "COMPLETED", 3, 2, 1, 0);
		assertThat(db.sql("select line_number from import_error").query(Long.class).single()).isEqualTo(5);
	}

	@Test
	void theUploadedFileIsDeletedAfterwards() throws Exception {
		String job = uploadAndWait("acme", generate(10, 0));

		assertThat(uploadDir.resolve(job + ".csv")).doesNotExist();
	}

	@Test
	void twoUploadsAtTheSameMomentBothComplete() throws Exception {
		byte[] file = generate(1, 0);
		// Whether they clash depends on timing, so one round could pass by luck. Ten make that unlikely.
		for (int round = 0; round < 10; round++) {
			try (var pool = Executors.newFixedThreadPool(2)) {
				var acme = pool.submit(() -> uploadAndWait("acme", file));
				var globex = pool.submit(() -> uploadAndWait("globex", file));
				acme.get();
				globex.get();
			}
		}

		assertThat(db.sql("select status from import_job").query(String.class).list()).hasSize(20)
			.containsOnly("COMPLETED");
	}

	@Test
	void aFailedImportKeepsNamesAndIncomesOutOfTheLog(CapturedOutput output) throws Exception {
		String file = PayrollLineParser.HEADER + "\nE1,Zelda Private,98765.43,CASUAL,2026-12-01\n";
		// Our parser catches bad rows, so add a temporary rule that makes PostgreSQL refuse this one.
		db.sql("alter table payroll_record add constraint refuse_e1 check (employee_ref <> 'E1')").update();
		String job;
		try {
			job = uploadAndWait("acme", file.getBytes(StandardCharsets.UTF_8));
		}
		finally {
			db.sql("alter table payroll_record drop constraint refuse_e1").update();
		}

		assertProgress(job, "FAILED", 0, 0, 0, 0);
		// The log must still say what went wrong, or nobody could fix it.
		assertThat(output).contains("refuse_e1").doesNotContain("Zelda Private").doesNotContain("98765.43");
	}

	/**
	 * A deadlock needs two transactions that each hold a row the other wants. This test plays the part of
	 * a second import, saving E1 and then E2, so the clash happens every time instead of now and then.
	 */
	@Test
	void importsWithTheSameEmployeesInAnotherOrderDoNotDeadlock() throws Exception {
		byte[] e2First = (PayrollLineParser.HEADER + "\nE2,Leo Kim,80000.00,CASUAL,2026-12-01\n"
				+ "E1,Ava Chen,75000.00,CASUAL,2026-12-01\n").getBytes(StandardCharsets.UTF_8);

		try (var pool = Executors.newSingleThreadExecutor()) {
			var job = transaction.execute(status -> {
				UUID other = db.sql("""
						insert into import_job (employer_id, file_name)
						select id, 'other.csv' from employer where name = 'Acme Pty Ltd' returning id
						""").query(UUID.class).single();
				save(other, "E1");
				var upload = pool.submit(() -> uploadAndWait("acme", e2First));
				// pg_locks lists who holds or waits for what. Continue once the import is waiting for our E1.
				await().until(() -> db.sql("select count(*) from pg_locks where not granted").query(Long.class).single() > 0);
				save(other, "E2");
				return upload;
			});

			assertProgress(job.get(), "COMPLETED", 2, 0, 0, 2);
		}
	}

	private byte[] generate(int rows, int badEvery) throws Exception {
		Path file = folder.resolve("payroll.csv");
		PayrollFileGenerator.generate(file, rows, badEvery);
		return Files.readAllBytes(file);
	}

	private void save(UUID job, String employeeRef) {
		db.sql("""
				insert into payroll_record
				  (employer_id, import_job_id, employee_ref, full_name, annual_income, employment_status, as_of_date)
				select employer_id, id, ?, 'Test Person', 1, 'CASUAL', date '2026-12-01' from import_job where id = ?
				""").params(employeeRef, job).update();
	}

	private MockMultipartFile upload(byte[] content) {
		// The odd name proves we never use the caller's file name as a path on our disk.
		return new MockMultipartFile("file", "../../payroll.csv", "text/csv", content);
	}

	private String uploadAndWait(String user, byte[] content) throws Exception {
		String response = mvc.perform(multipart("/imports").file(upload(content)).with(httpBasic(user, password)))
			.andExpect(status().isAccepted())
			.andExpect(header().string("Location", startsWith("/imports/")))
			.andReturn()
			.getResponse()
			.getContentAsString();
		String job = JsonPath.read(response, "$.id");
		// The import runs in the background, so keep checking until it's done. A fixed sleep would be
		// either too short on a slow computer or a waste of time on a fast one.
		await().atMost(Duration.ofSeconds(30))
			.until(() -> db.sql("select finished_at is not null from import_job where id = ?")
				.param(UUID.fromString(job))
				.query(Boolean.class)
				.single());
		return job;
	}

	private void assertProgress(String job, String status, int read, int imported, int rejected, int duplicates)
			throws Exception {
		String json = mvc.perform(get("/imports/" + job).with(httpBasic("acme", password)))
			.andExpect(status().isOk())
			.andReturn()
			.getResponse()
			.getContentAsString();
		assertThat(JsonPath.<String>read(json, "$.status")).isEqualTo(status);
		assertThat(JsonPath.<Integer>read(json, "$.rowsRead")).isEqualTo(read);
		assertThat(JsonPath.<Integer>read(json, "$.rowsImported")).isEqualTo(imported);
		assertThat(JsonPath.<Integer>read(json, "$.rowsRejected")).isEqualTo(rejected);
		assertThat(JsonPath.<Integer>read(json, "$.rowsDuplicate")).isEqualTo(duplicates);
	}

	private long count(String table) {
		return db.sql("select count(*) from " + table).query(Long.class).single();
	}

}
