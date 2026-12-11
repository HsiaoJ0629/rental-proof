package dev.rentalproof.payroll;

import java.io.IOException;
import java.net.URI;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;

import dev.rentalproof.login.LoginUser;

/** The import API. SecurityConfig lets only employers reach it. */
@RestController
class ImportController {

	record Started(UUID id) {
	}

	private final ImportService imports;

	ImportController(ImportService imports) {
		this.imports = imports;
	}

	@PostMapping("/imports")
	ResponseEntity<Started> upload(@RequestParam("file") MultipartFile file, @AuthenticationPrincipal LoginUser user)
			throws IOException {
		if (!imports.hasPayrollHeader(file)) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
					"The first line must be: " + PayrollLineParser.HEADER);
		}
		UUID id = imports.start(user.getEmployerId(), file);
		// 202 Accepted means "I've taken the work but it isn't done yet". 201 Created would be wrong.
		return ResponseEntity.accepted().location(URI.create("/imports/" + id)).body(new Started(id));
	}

	@GetMapping("/imports/{id}")
	ImportService.Progress progress(@PathVariable UUID id, @AuthenticationPrincipal LoginUser user) {
		// 404 and not 403 for someone else's import: 403 would confirm that the ID exists.
		return imports.progress(id, user.getEmployerId())
			.orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
	}

}
