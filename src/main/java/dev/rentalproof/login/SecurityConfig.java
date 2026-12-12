package dev.rentalproof.login;

import jakarta.servlet.DispatcherType;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.web.SecurityFilterChain;

/**
 * Decides who may call which URL. Every request passes through these rules before it reaches a
 * controller. They're all in one place so they're easy to review.
 */
@Configuration
class SecurityConfig {

	@Bean
	SecurityFilterChain rules(HttpSecurity http) throws Exception {
		return http
			.authorizeHttpRequests(requests -> requests
				// When a request fails, Spring forwards it internally to its error page. Without
				// this line the last rule would block that page, and every 404 would look like a 403.
				.dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()
				.requestMatchers("/actuator/health").permitAll()
				.requestMatchers("/me").authenticated()
				.requestMatchers("/imports/**").hasRole(Role.EMPLOYER.name())
				.requestMatchers("/share-codes/**").hasRole(Role.EMPLOYER.name())
				.requestMatchers("/verifications/**").hasRole(Role.AGENT.name())
				// Block anything not listed above. If someone adds a URL and forgets its rule, it
				// stays closed instead of being open to everyone.
				.anyRequest().denyAll())
			.httpBasic(Customizer.withDefaults())
			// The caller sends their login with every request, so the server keeps no session.
			.sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
			// shortcut: CSRF protection is off because only scripts call this API. A browser resends
			// a saved login by itself, so turn it back on before adding web pages in Milestone 5.
			.csrf(csrf -> csrf.disable())
			.build();
	}

	/**
	 * Stores passwords as bcrypt hashes. Bcrypt is slow on purpose: if the database leaks, guessing
	 * each password takes an attacker far longer than with a fast hash such as SHA-256.
	 */
	@Bean
	PasswordEncoder passwordEncoder() {
		return PasswordEncoderFactories.createDelegatingPasswordEncoder();
	}

}
