package dev.rentalproof.login;

import java.sql.Types;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;

/**
 * Creates made-up employers and logins when the app starts. Two employers exist so we can prove
 * that one can't see the other's data.
 *
 * It only runs with the "local" profile, so a deployed app never gets users with a known password.
 */
@Component
@Profile("local")
class DemoUsers implements ApplicationRunner {

	private final JdbcClient db;

	private final String passwordHash;

	DemoUsers(JdbcClient db, PasswordEncoder encoder, @Value("${rentalproof.demo-password}") String password) {
		this.db = db;
		this.passwordHash = encoder.encode(password);
	}

	@Override
	public void run(ApplicationArguments args) {
		addEmployer("acme", "Acme Pty Ltd");
		addEmployer("globex", "Globex Pty Ltd");
		addUser("agent", Role.AGENT, null);
		addUser("agent2", Role.AGENT, null);
	}

	private void addEmployer(String username, String company) {
		// ON CONFLICT DO NOTHING skips the row if it already exists, so restarting the app is safe.
		// MySQL's closest match is INSERT IGNORE, but that also hides other errors.
		db.sql("insert into employer (name) values (?) on conflict (name) do nothing").param(company).update();
		Long id = db.sql("select id from employer where name = ?").param(company).query(Long.class).single();
		addUser(username, Role.EMPLOYER, id);
	}

	private void addUser(String username, Role role, Long employerId) {
		db.sql("""
				insert into app_user (username, password_hash, role, employer_id)
				values (:username, :hash, :role, :employerId)
				on conflict (username) do nothing
				""")
			.param("username", username)
			.param("hash", passwordHash)
			.param("role", role.name())
			.param("employerId", employerId, Types.BIGINT)
			.update();
	}

}
