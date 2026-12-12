package dev.rentalproof.login;

import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Checks who may call what. It loads only the web layer and uses fake users, so it runs in
 * seconds without Docker. DatabaseTest checks the same login against the real database.
 *
 * A 404 below means "security let the request in, but the page isn't built yet".
 */
@WebMvcTest(MeController.class)
@Import(SecurityConfig.class)
class SecurityRulesTest {

	@Autowired
	MockMvc mvc;

	@Test
	void noLoginIsRejected() throws Exception {
		mvc.perform(get("/me")).andExpect(status().isUnauthorized());
		mvc.perform(get("/imports")).andExpect(status().isUnauthorized());
	}

	@Test
	void wrongPasswordIsRejected() throws Exception {
		mvc.perform(get("/me").with(httpBasic("employer", "wrong"))).andExpect(status().isUnauthorized());
	}

	@Test
	void employerIdComesFromTheLogin() throws Exception {
		mvc.perform(get("/me?employerId=999").with(httpBasic("employer", "pw")))
			.andExpect(status().isOk())
			.andExpect(jsonPath("$.role").value("EMPLOYER"))
			.andExpect(jsonPath("$.employerId").value(42));
	}

	@Test
	void onlyEmployersReachImports() throws Exception {
		mvc.perform(get("/imports").with(httpBasic("employer", "pw"))).andExpect(status().isNotFound());
		mvc.perform(get("/imports").with(httpBasic("agent", "pw"))).andExpect(status().isForbidden());
	}

	@Test
	void onlyEmployersReachShareCodes() throws Exception {
		mvc.perform(post("/share-codes").with(httpBasic("employer", "pw"))).andExpect(status().isNotFound());
		mvc.perform(post("/share-codes").with(httpBasic("agent", "pw"))).andExpect(status().isForbidden());
	}

	@Test
	void onlyAgentsReachVerifications() throws Exception {
		mvc.perform(get("/verifications").with(httpBasic("agent", "pw"))).andExpect(status().isNotFound());
		mvc.perform(get("/verifications").with(httpBasic("employer", "pw"))).andExpect(status().isForbidden());
	}

	@Test
	void anUnlistedPathIsBlockedEvenWhenLoggedIn() throws Exception {
		mvc.perform(get("/something-new").with(httpBasic("employer", "pw"))).andExpect(status().isForbidden());
	}

	@TestConfiguration
	static class FakeUsers {

		@Bean
		UserDetailsService users(PasswordEncoder encoder) {
			String hash = encoder.encode("pw");
			return username -> switch (username) {
				case "employer" -> new LoginUser("employer", hash, Role.EMPLOYER, 42L);
				case "agent" -> new LoginUser("agent", hash, Role.AGENT, null);
				default -> throw new UsernameNotFoundException(username);
			};
		}

	}

}
