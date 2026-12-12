package dev.rentalproof.verification;

import java.security.NoSuchAlgorithmException;

import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import dev.rentalproof.login.LoginUser;

/** Creates share codes. SecurityConfig lets only employers reach it. */
@RestController
class ShareCodeController {

	record Request(String employeeRef) {
	}

	private final ShareCodeService codes;

	ShareCodeController(ShareCodeService codes) {
		this.codes = codes;
	}

	@PostMapping("/share-codes")
	@ResponseStatus(HttpStatus.CREATED)
	ShareCodeService.Created create(@RequestBody Request request, @AuthenticationPrincipal LoginUser user)
			throws NoSuchAlgorithmException {
		String ref = request.employeeRef();
		if (ref == null || ref.isBlank() || ref.length() > 50 || ref.chars().anyMatch(Character::isISOControl)) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "employeeRef must have 1 to 50 normal characters");
		}
		return codes.create(user.getEmployerId(), ref);
	}

}
