package dev.rentalproof.payroll;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.startsWith;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.JobInstance;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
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

	@Autowired
	ImportStatusListener listener;

	@Autowired
	ImportService service;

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

		waitUntilFileIsGone(job);
	}

	/** The first rule makes the import fail while saving rows. The second stops Batch from starting it. */
	@ParameterizedTest
	@CsvSource(delimiter = '|', textBlock = """
			payroll_record     | annual_income < 0
			batch_job_instance | job_name <> 'payrollImport'
			""", quoteCharacter = '"')
	void theUploadedFileIsDeletedAfterAFailureToo(String table, String rule) throws Exception {
		String job = withRule(table, rule, () -> uploadAndWait("acme", generate(10, 0)));

		assertThat(db.sql("select status from import_job").query(String.class).single()).isEqualTo("FAILED");
		waitUntilFileIsGone(job);
	}

	/**
	 * If the app is stopped during a long import, the database connection closes first and the result
	 * can't be saved. The import still says RUNNING, so it needs its file to continue later.
	 */
	@Test
	void theUploadedFileIsKeptIfTheResultCannotBeSaved() throws Exception {
		UUID job = db.sql("insert into import_job (employer_id, file_name) select min(id), 'a.csv' from employer returning id")
			.query(UUID.class)
			.single();
		Path file = Files.createDirectories(uploadDir).resolve(job + ".csv");
		Files.writeString(file, "still needed");
		var execution = new JobExecution(1, new JobInstance(1, "payrollImport"),
				new JobParametersBuilder().addString("importId", job.toString()).toJobParameters());
		execution.setStatus(BatchStatus.FAILED);

		try {
			withRule("import_job", "status <> 'FAILED'", () -> assertThatThrownBy(() -> listener.afterJob(execution)));
			assertThat(file).exists();
		}
		finally {
			Files.deleteIfExists(file);
		}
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

		// Our parser catches bad rows, so make PostgreSQL refuse this one.
		String job = withRule("payroll_record", "employee_ref <> 'E1'",
				() -> uploadAndWait("acme", file.getBytes(StandardCharsets.UTF_8)));

		assertProgress(job, "FAILED", 0, 0, 0, 0);
		// The log must still say what went wrong, or nobody could fix it.
		assertThat(output).contains("test_rule").doesNotContain("Zelda Private").doesNotContain("98765.43");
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

	@Test
	void aDamagedNameIsRejectedAndCanBeUploadedAgain() throws Exception {
		// \u00e9 is an e with an accent. Written as a code, so this test doesn't depend on how this file is saved.
		String file = PayrollLineParser.HEADER + "\nE1,Jos\u00e9 Silva,75000.00,CASUAL,2026-12-01\n"
				+ "E2,Leo Kim,80000.00,CASUAL,2026-12-01\n";

		// Excel's plain "CSV" on Windows is often saved like this instead of as UTF-8.
		String damaged = uploadAndWait("acme", file.getBytes(Charset.forName("windows-1252")));
		assertProgress(damaged, "COMPLETED", 2, 1, 1, 0);
		assertThat(db.sql("select line_number || ' ' || reason from import_error").query(String.class).single())
			.startsWith("2 ")
			.contains("UTF-8");

		String corrected = uploadAndWait("acme", file.getBytes(StandardCharsets.UTF_8));
		assertProgress(corrected, "COMPLETED", 2, 1, 0, 1);
		assertThat(db.sql("select full_name from payroll_record where employee_ref = 'E1'").query(String.class).single())
			.isEqualTo("Jos\u00e9 Silva");
	}

	@Test
	void anInterruptedImportContinuesFromItsLastSavedChunk() throws Exception {
		String executions = """
				select e.status from batch_job_execution e
				join batch_job_execution_params p on p.job_execution_id = e.job_execution_id
				where p.parameter_name = 'importId' and p.parameter_value = ?
				""";
		String job = null;
		try {
			// Batch saves FAILED before our listener runs, and our listener would then mark the import
			// FAILED too. This rule makes that update fail, so the import stays RUNNING like after a crash.
			job = withRule("import_job", "status <> 'FAILED'", () -> {
				// Row 3,500 fails, so chunks of 1,000 are saved up to row 3,000.
				String id = withRule("payroll_record", "employee_ref <> 'E0003500'", () -> {
					String started = startUpload("acme", generate(5000, 0));
					await().atMost(Duration.ofSeconds(30))
						.until(() -> db.sql(executions).param(started).query(String.class).list().contains("FAILED"));
					return started;
				});
				UUID uuid = UUID.fromString(id);
				assertThat(db.sql("select rows_read from import_job where id = ?").param(uuid).query(Long.class).single())
					.isEqualTo(3000);
				assertThat(db.sql("select status from import_job where id = ?").param(uuid).query(String.class).single())
					.isEqualTo("RUNNING");
				assertThat(uploadDir.resolve(id + ".csv")).exists();

				service.resumeUnfinished(dbNow());

				await().atMost(Duration.ofSeconds(30))
					.until(() -> db.sql("select finished_at is not null from import_job where id = ?")
						.param(uuid)
						.query(Boolean.class)
						.single());
				return id;
			});

			assertProgress(job, "COMPLETED", 5000, 5000, 0, 0);
			waitUntilFileIsGone(job);
			// One instance, two executions: the restart did not start a new import.
			assertThat(db.sql(executions).param(job).query(String.class).list()).hasSize(2);
		}
		finally {
			if (job != null) {
				Files.deleteIfExists(uploadDir.resolve(job + ".csv"));
			}
		}
	}

	@Test
	void anUnfinishedImportWithoutItsFileIsMarkedFailed(CapturedOutput output) {
		UUID job = insertRunningImport();

		service.resumeUnfinished(dbNow());

		assertThat(db.sql("select status || ' ' || (finished_at is not null) from import_job where id = ?")
			.param(job)
			.query(String.class)
			.single()).isEqualTo("FAILED true");
		assertThat(output).contains(job.toString());
	}

	@Test
	void importsCreatedAfterTheCutOffAreLeftAlone() {
		UUID job = insertRunningImport();
		Instant createdAt = db.sql("select created_at from import_job where id = ?")
			.param(job)
			.query(OffsetDateTime.class)
			.single()
			.toInstant();

		service.resumeUnfinished(createdAt.minus(Duration.ofMinutes(1)));

		assertThat(db.sql("select status || ' ' || (finished_at is null) from import_job where id = ?")
			.param(job)
			.query(String.class)
			.single()).isEqualTo("RUNNING true");
	}

	private static final String EXECUTIONS = """
			select e.status from batch_job_execution e
			join batch_job_execution_params p on p.job_execution_id = e.job_execution_id
			where p.parameter_name = 'importId' and p.parameter_value = ?
			""";

	@ParameterizedTest
	@ValueSource(strings = { "STARTING", "STARTED", "STOPPING" })
	void aKilledImportContinuesFromItsLastSavedChunk(String leftBehind, CapturedOutput output) throws Exception {
		String job = null;
		try {
			// Same interrupted state as the test above: rows saved up to 3,000, import_job still RUNNING.
			job = withRule("import_job", "status <> 'FAILED'", () -> {
				String id = withRule("payroll_record", "employee_ref <> 'E0003500'", () -> {
					String started = startUpload("acme", generate(5000, 0));
					// Batch logs this line after the listener ran, so nothing is still writing once it appears.
					await().atMost(Duration.ofSeconds(30))
						.until(() -> output.getAll()
							.lines()
							.anyMatch(line -> line.contains(started) && line.contains("status: [FAILED]")));
					return started;
				});
				return id;
			});
			UUID uuid = UUID.fromString(job);
			assertThat(db.sql("select rows_read from import_job where id = ?").param(uuid).query(Long.class).single())
				.isEqualTo(3000);
			assertThat(db.sql("select status from import_job where id = ?").param(uuid).query(String.class).single())
				.isEqualTo("RUNNING");
			assertThat(uploadDir.resolve(job + ".csv")).exists();

			// This is exactly the state a hard kill leaves: the execution never got to write its end.
			for (String table : List.of("batch_job_execution", "batch_step_execution")) {
				db.sql("update " + table + " set status = ?, exit_code = 'UNKNOWN', end_time = null where job_execution_id in "
						+ "(select p.job_execution_id from batch_job_execution_params p "
						+ "where p.parameter_name = 'importId' and p.parameter_value = ?)")
					.params(leftBehind, job)
					.update();
			}

			service.resumeUnfinished(dbNow());
			awaitFinished(uuid);

			assertProgress(job, "COMPLETED", 5000, 5000, 0, 0);
			waitUntilFileIsGone(job);
			assertThat(db.sql(EXECUTIONS).param(job).query(String.class).list()).hasSize(2);
		}
		finally {
			if (job != null) {
				awaitFinished(UUID.fromString(job));
				Files.deleteIfExists(uploadDir.resolve(job + ".csv"));
			}
		}
	}

	/**
	 * What a normal shutdown does: ask Batch to stop, and it finishes the chunk it is writing. The import
	 * stays RUNNING with its file, so the next start carries on.
	 */
	@Test
	void aStoppedImportKeepsItsFileAndContinuesLater(CapturedOutput output) throws Exception {
		String job = null;
		try (var pool = Executors.newFixedThreadPool(2)) {
			// Hold E0002500 so the import waits in chunk 3 (rows 2,001 to 3,000), like the deadlock test.
			var upload = transaction.execute(status -> {
				UUID other = db.sql("""
						insert into import_job (employer_id, file_name)
						select id, 'other.csv' from employer where name = 'Acme Pty Ltd' returning id
						""").query(UUID.class).single();
				save(other, "E0002500");
				var started = pool.submit(() -> startUpload("acme", generate(5000, 0)));
				await().until(() -> db.sql("select count(*) from pg_locks where not granted").query(Long.class).single() > 0);
				try {
					// On another thread: here, Batch's writes would join this transaction and be rolled back.
					// And stop must be saved before chunk 3 can commit, or the import would just complete.
					pool.submit(() -> service.stopRunningImports(Duration.ZERO)).get();
				}
				catch (Exception ex) {
					throw new IllegalStateException(ex);
				}
				status.setRollbackOnly();
				return started;
			});
			job = upload.get();
			String id = job;
			// Batch writes STOPPED before our listener runs; this line comes after it.
			await().atMost(Duration.ofSeconds(30))
				.until(() -> output.getAll()
					.lines()
					.anyMatch(line -> line.contains(id) && line.contains("status: [STOPPED]")));

			UUID uuid = UUID.fromString(job);
			assertThat(db.sql("select status || ' ' || (finished_at is null) from import_job where id = ?")
				.param(uuid)
				.query(String.class)
				.single()).isEqualTo("RUNNING true");
			assertThat(db.sql("select rows_read from import_job where id = ?").param(uuid).query(Long.class).single())
				.isEqualTo(3000);
			assertThat(uploadDir.resolve(job + ".csv")).exists();

			service.resumeUnfinished(dbNow());
			awaitFinished(uuid);

			assertProgress(job, "COMPLETED", 5000, 5000, 0, 0);
			waitUntilFileIsGone(job);
			assertThat(db.sql(EXECUTIONS).param(job).query(String.class).list()).hasSize(2);
		}
		finally {
			if (job != null) {
				awaitFinished(UUID.fromString(job));
				Files.deleteIfExists(uploadDir.resolve(job + ".csv"));
			}
		}
	}

	@Test
	void anImportThatNeverStartedIsStarted() throws Exception {
		UUID job = db.sql("""
				insert into import_job (employer_id, file_name)
				select id, 'queued.csv' from employer where name = 'Acme Pty Ltd' returning id
				""").query(UUID.class).single();
		Path file = Files.createDirectories(uploadDir).resolve(job + ".csv");
		try {
			Files.write(file, generate(2000, 0));

			service.resumeUnfinished(dbNow());
			awaitFinished(job);

			assertProgress(job.toString(), "COMPLETED", 2000, 2000, 0, 0);
			waitUntilFileIsGone(job.toString());
			assertThat(db.sql(EXECUTIONS).param(job.toString()).query(String.class).list()).hasSize(1);
		}
		finally {
			awaitFinished(job);
			Files.deleteIfExists(file);
		}
	}

	@Test
	void anImportWhoseResultWasNotSavedIsFinished() throws Exception {
		byte[] bytes = generate(10, 0);
		String job = uploadAndWait("acme", bytes);
		Path file = uploadDir.resolve(job + ".csv");
		try {
			loseTheResult(job, bytes);

			service.resumeUnfinished(dbNow());

			assertProgress(job, "COMPLETED", 10, 10, 0, 0);
			assertThat(db.sql("select finished_at is not null from import_job where id = ?")
				.param(UUID.fromString(job))
				.query(Boolean.class)
				.single()).isTrue();
			waitUntilFileIsGone(job);
			// Not run again.
			assertThat(db.sql(EXECUTIONS).param(job).query(String.class).list()).hasSize(1);
		}
		finally {
			Files.deleteIfExists(file);
		}
	}

	@Test
	void oneImportThatCannotBeFinishedDoesNotStopTheOthers(CapturedOutput output) throws Exception {
		byte[] bytes = generate(10, 0);
		String a = uploadAndWait("acme", bytes);
		String b = uploadAndWait("acme", bytes);
		Path fileA = uploadDir.resolve(a + ".csv");
		try {
			loseTheResult(a, bytes);
			loseTheResult(b, bytes);
			// A is handled first, so a failure on A would stop B if the loop didn't carry on.
			db.sql("update import_job set created_at = created_at - interval '1 minute' where id = ?")
				.param(UUID.fromString(a))
				.update();

			withRule("import_job", "id <> '" + a + "' or status <> 'COMPLETED'", () -> {
				service.resumeUnfinished(dbNow());
				return null;
			});

			// A is handled first (order by created_at): its failure is logged before B is finished.
			String log = output.getAll();
			int failedA = log.indexOf("Import " + a + " could not be continued");
			int savedB = log.indexOf("Import " + b + " completed in Batch but its result was not saved, saving it");
			assertThat(failedA).isNotNegative();
			assertThat(savedB).isGreaterThan(failedA);
			// A saved the same ten employees first, so for B they are duplicates.
			assertProgress(b, "COMPLETED", 10, 0, 0, 10);
			waitUntilFileIsGone(b);
			assertThat(db.sql("select status || ' ' || (finished_at is null) from import_job where id = ?")
				.param(UUID.fromString(a))
				.query(String.class)
				.single()).isEqualTo("RUNNING true");
			assertThat(fileA).exists();
		}
		finally {
			Files.deleteIfExists(fileA);
		}
	}

	/** Batch committed COMPLETED, then the app died before our own update: import_job and the file are back. */
	private void loseTheResult(String job, byte[] bytes) throws Exception {
		waitUntilFileIsGone(job);
		db.sql("update import_job set status = 'RUNNING', finished_at = null, rows_imported = null where id = ?")
			.param(UUID.fromString(job))
			.update();
		Files.write(uploadDir.resolve(job + ".csv"), bytes);
	}

	/** PostgreSQL's own clock: created_at comes from it, and it can differ from this computer's. */
	private Instant dbNow() {
		return db.sql("select clock_timestamp()").query(OffsetDateTime.class).single().toInstant();
	}

	private void awaitFinished(UUID job) {
		await().atMost(Duration.ofSeconds(30))
			.until(() -> db.sql("select finished_at is not null from import_job where id = ?")
				.param(job)
				.query(Boolean.class)
				.single());
	}

	private UUID insertRunningImport() {
		return db.sql("""
				insert into import_job (employer_id, file_name, status)
				select min(id), 'a.csv', 'RUNNING' from employer returning id
				""").query(UUID.class).single();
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

	/** Adds a temporary database rule, so something that normally works is refused. */
	private <T> T withRule(String table, String rule, Callable<T> action) throws Exception {
		// "not valid" means existing rows aren't checked, only new ones.
		db.sql("alter table " + table + " add constraint test_rule check (" + rule + ") not valid").update();
		try {
			return action.call();
		}
		finally {
			db.sql("alter table " + table + " drop constraint test_rule").update();
		}
	}

	/** The file is deleted just after the result is saved, so it can still be there for a moment. */
	private void waitUntilFileIsGone(String job) {
		await().untilAsserted(() -> assertThat(uploadDir.resolve(job + ".csv")).doesNotExist());
	}

	private MockMultipartFile upload(byte[] content) {
		// The odd name proves we never use the caller's file name as a path on our disk.
		return new MockMultipartFile("file", "../../payroll.csv", "text/csv", content);
	}

	private String startUpload(String user, byte[] content) throws Exception {
		String response = mvc.perform(multipart("/imports").file(upload(content)).with(httpBasic(user, password)))
			.andExpect(status().isAccepted())
			.andExpect(header().string("Location", startsWith("/imports/")))
			.andReturn()
			.getResponse()
			.getContentAsString();
		return JsonPath.read(response, "$.id");
	}

	private String uploadAndWait(String user, byte[] content) throws Exception {
		String job = startUpload(user, content);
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
