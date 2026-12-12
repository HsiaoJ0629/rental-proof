package dev.rentalproof.verification;

import java.math.BigDecimal;
import java.net.URI;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import dev.rentalproof.login.LoginUser;

/** Agents redeem share codes here. SecurityConfig lets only agents reach it. */
@RestController
class VerificationController {

	record Request(String shareCode, BigDecimal minimumAnnualIncome) {
	}

	record Started(UUID id) {
	}

	private final VerificationService verifications;

	VerificationController(VerificationService verifications) {
		this.verifications = verifications;
	}

	@PostMapping("/verifications")
	ResponseEntity<Started> start(@RequestBody Request request, @AuthenticationPrincipal LoginUser user) {
		String code = request.shareCode();
		if (code == null || code.isBlank() || code.length() > 100) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "shareCode is required");
		}
		BigDecimal min = request.minimumAnnualIncome();
		if (min == null || min.signum() < 0 || min.precision() - min.scale() > 10 || min.scale() > 2) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
					"minimumAnnualIncome must be 0 or more with at most 10 digits before the point and 2 after");
		}
		UUID id = verifications.request(user.getUsername(), code, min);
		return ResponseEntity.accepted().location(URI.create("/verifications/" + id)).body(new Started(id));
	}

	@GetMapping("/verifications/{id}")
	VerificationService.Answer get(@PathVariable UUID id, @AuthenticationPrincipal LoginUser user) {
		// 404 and not 403 for another agent's verification: 403 would confirm that the ID exists.
		return verifications.find(id, user.getUsername())
			.orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
	}

}
