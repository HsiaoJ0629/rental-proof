package dev.rentalproof.payroll;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.mock.web.MockMultipartFile;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import dev.rentalproof.RentalProofApplication;

/**
 * Closes a real application while an import is running, the way Ctrl+C does, and reads the database
 * afterwards. This is the test for the shutdown order: the stop has to happen before the database
 * pool is closed.
 *
 * It starts its own application and its own containers, not @SpringBootTest. Spring's test cache owns
 * a @SpringBootTest context and fails the test if the test closes it, and a container that belongs to
 * the context is stopped by the close, so there would be no database left to read.
 */
@ExtendWith(OutputCaptureExtension.class)
class PayrollShutdownTest {

	@TempDir
	Path folder;

	@Test
	void closingTheApplicationStopsARunningImportAtAChunkBoundary(CapturedOutput output) throws Exception {
		Path uploads = folder.resolve("uploads");
		Path csv = folder.resolve("payroll.csv");
		PayrollFileGenerator.generate(csv, 5000, 0);

		try (var postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18.7"));
				var kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.3.2"))) {
			postgres.start();
			kafka.start();
			ConfigurableApplicationContext context = new SpringApplicationBuilder(RentalProofApplication.class)
				.profiles("local")
				// Arguments beat application-local.yaml, which points at the compose database.
				// The 1 s phase timeout is here because Spring's executor already waits up to 30 s by default
				// before the pool closes. Without it the lock below is released first, and a version of
				// ImportService with the wait removed would still pass.
				.run("--server.port=0", "--spring.lifecycle.timeout-per-shutdown-phase=1s", "--spring.datasource.url=" + postgres.getJdbcUrl(),
						"--spring.datasource.username=" + postgres.getUsername(),
						"--spring.datasource.password=" + postgres.getPassword(),
						"--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
						"--rentalproof.upload-dir=" + uploads);
			try (Connection lock = connect(postgres); Connection check = connect(postgres);
					var pool = Executors.newSingleThreadExecutor()) {
				// Not from the application's pool: that pool closes with the application, and our lock must outlive it.
				lock.setAutoCommit(false);
				UUID other = query(lock, """
						insert into import_job (employer_id, file_name)
						select id, 'other.csv' from employer where name = 'Acme Pty Ltd' returning id
						""", UUID.class);
				// Holding E0002500 makes the import wait in chunk 3 (rows 2,001 to 3,000) until we release it.
				try (Statement st = lock.createStatement()) {
					st.executeUpdate("""
							insert into payroll_record
							  (employer_id, import_job_id, employee_ref, full_name, annual_income, employment_status, as_of_date)
							select employer_id, id, 'E0002500', 'Test Person', 1, 'CASUAL', date '2026-12-01'
							from import_job where id = '%s'
							""".formatted(other));
				}
				long acme = query(check, "select id from employer where name = 'Acme Pty Ltd'", Long.class);
				UUID job = context.getBean(ImportService.class)
					.start(acme, new MockMultipartFile("file", "payroll.csv", "text/csv", Files.readAllBytes(csv)));
				await().atMost(Duration.ofSeconds(30))
					.until(() -> query(check, "select count(*) from pg_locks where not granted", Long.class) > 0);

				var closing = pool.submit(context::close);
				// close() asks Batch to stop, then waits for the import. Release the lock only once the stop is
				// saved, or chunk 3 could commit first and the import would simply complete.
				await().atMost(Duration.ofSeconds(30))
					.until(() -> query(check, "select count(*) from batch_job_execution where status = 'STOPPING'",
							Long.class) > 0);
				// Keep holding the lock while close() has the chance to finish. If it finishes (it did not wait
				// for the import), the database pool is already closed when we let go and the import breaks.
				try {
					closing.get(10, TimeUnit.SECONDS);
				}
				catch (TimeoutException waiting) {
					// close() is waiting for the import, as it should.
				}
				lock.rollback();
				closing.get(60, TimeUnit.SECONDS);

				assertThat(output.getAll().lines())
					.anyMatch(line -> line.contains(job.toString()) && line.contains("status: [STOPPED]"));
				assertThat(query(check, "select status || ' ' || (finished_at is null) from import_job where id = '" + job
						+ "'", String.class)).isEqualTo("RUNNING true");
				assertThat(query(check, "select count(*) from batch_job_execution", Long.class)).isEqualTo(1);
				assertThat(query(check, "select status from batch_job_execution", String.class)).isEqualTo("STOPPED");
				assertThat(uploads.resolve(job + ".csv")).exists();
			}
			finally {
				context.close();
			}
		}
	}

	private static Connection connect(PostgreSQLContainer postgres) throws Exception {
		return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
	}

	private static <T> T query(Connection connection, String sql, Class<T> type) throws Exception {
		try (Statement st = connection.createStatement(); ResultSet rs = st.executeQuery(sql)) {
			rs.next();
			return rs.getObject(1, type);
		}
	}

}
