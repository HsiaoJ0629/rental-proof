package dev.rentalproof.login;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.stereotype.Service;

/**
 * Finds a user in the app_user table. Spring Security calls this on every request, then compares
 * the password itself, so we never handle the plain password here.
 */
@Service
class LoginUserService implements UserDetailsService {

	private final JdbcClient db;

	LoginUserService(JdbcClient db) {
		this.db = db;
	}

	@Override
	public LoginUser loadUserByUsername(String username) {
		// The ? keeps the username as data. Joining it into the SQL text would allow SQL injection.
		return db.sql("select username, password_hash, role, employer_id from app_user where username = ?")
			.param(username)
			.query((row, n) -> new LoginUser(row.getString("username"), row.getString("password_hash"),
					Role.valueOf(row.getString("role")), row.getObject("employer_id", Long.class)))
			.optional()
			.orElseThrow(() -> new UsernameNotFoundException("Unknown user"));
	}

}
