package dev.rentalproof.login;

import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.userdetails.User;

/**
 * The logged-in user, with one extra fact that Spring's own User doesn't hold: which employer they
 * work for.
 *
 * This is how we keep employers apart. Code reads the employer ID from here and never from the URL
 * or request body, because a caller can change those. Without this, employer 1 could ask for
 * employer 2's payroll just by changing a number in the request. That bug is so common it has a
 * name: IDOR, or "insecure direct object reference".
 */
public class LoginUser extends User {

	private final Role role;

	private final Long employerId;

	/** employerId is null for agents, who don't belong to an employer. */
	public LoginUser(String username, String passwordHash, Role role, Long employerId) {
		super(username, passwordHash, AuthorityUtils
			.createAuthorityList("ROLE_" + role.name()));
		this.role = role;
		this.employerId = employerId;
	}

	public Role getRole() {
		return role;
	}

	public Long getEmployerId() {
		return employerId;
	}

}
