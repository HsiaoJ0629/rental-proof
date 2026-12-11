package dev.rentalproof.login;

import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Shows who the server thinks you are. Handy for checking a login before trying anything else. */
@RestController
class MeController {

	record Me(String username, Role role, Long employerId) {
	}

	// @AuthenticationPrincipal passes in the user that Spring Security has already checked.
	@GetMapping("/me")
	Me me(@AuthenticationPrincipal LoginUser user) {
		return new Me(user.getUsername(), user.getRole(), user.getEmployerId());
	}

}
