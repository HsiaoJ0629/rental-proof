package dev.rentalproof.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import dev.rentalproof.RentalProofApplication;

/**
 * Closes a real application while a relay round is stuck in send() (Kafka is paused), then reads the
 * database afterwards. It proves that close() does not break such a round (no closed-pool errors) and
 * that the outbox row survives. It does not isolate the scheduler's shutdown wait: KafkaProducer.close
 * also waits for the in-flight send, and shortening the shutdown-phase timeout to 1 s still passed.
 * Own application and containers for the same reason as PayrollShutdownTest.
 */
@ExtendWith(OutputCaptureExtension.class)
class OutboxShutdownTest {

	@Test
	void closingTheApplicationWaitsForARoundStuckInSend(CapturedOutput output) throws Exception {
		try (var postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18.7"));
				var kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.3.2"))) {
			postgres.start();
			kafka.start();
			ConfigurableApplicationContext context = new SpringApplicationBuilder(RentalProofApplication.class)
				.profiles("local")
				.run("--server.port=0", "--spring.datasource.url=" + postgres.getJdbcUrl(),
						"--spring.datasource.username=" + postgres.getUsername(),
						"--spring.datasource.password=" + postgres.getPassword(),
						"--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers());
			boolean paused = false;
			try (Connection check = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(),
					postgres.getPassword())) {
				kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
				paused = true;
				try (Statement st = check.createStatement()) {
					st.executeUpdate("""
							insert into share_code (code_hash, employer_id, employee_ref, expires_at)
							select decode(md5('x'), 'hex'), id, 'E1', now() + interval '1 day'
							from employer where name = 'Acme Pty Ltd'
							""");
					st.executeUpdate("""
							insert into verification (share_code_id, agent_username, minimum_annual_income)
							select id, 'agent', 1 from share_code
							""");
					st.executeUpdate("insert into verification_outbox (verification_id) select id from verification");
				}
				// The relay polls every 500 ms. Its send cannot finish (Kafka is paused; it gives up after at
				// most 5 s), so a round is stuck in send() once the row is locked and nobody can take it.
				await().atMost(Duration.ofSeconds(4)).pollInterval(Duration.ofMillis(100)).until(() -> {
					try (Statement st = check.createStatement();
							ResultSet rs = st.executeQuery("""
									select count(*) from (select 1 from verification_outbox for update skip locked) x
									""")) {
						rs.next();
						return rs.getLong(1) == 0;
					}
				});
				context.close();

				// The round ended (and logged) before close() returned, without closed-pool errors. Which wait
				// (scheduler or producer close) made that true is not isolated here.
				assertThat(output.getAll()).contains("Could not send verification(s) to Kafka; will retry");
				assertThat(output.getAll()).doesNotContain("has been closed").doesNotContain("Connection is closed");
				try (Statement st = check.createStatement();
						ResultSet rs = st.executeQuery("select count(*) from verification_outbox")) {
					rs.next();
					assertThat(rs.getLong(1)).isEqualTo(1);
				}
			}
			finally {
				if (paused) {
					kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
				}
				context.close();
			}
		}
	}

}
