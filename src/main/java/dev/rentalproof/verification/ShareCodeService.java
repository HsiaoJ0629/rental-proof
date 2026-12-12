package dev.rentalproof.verification;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.OffsetDateTime;
import java.util.Base64;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class ShareCodeService {

	record Created(String code, OffsetDateTime expiresAt) {
	}

	// SecureRandom, not Random: Random's output can be predicted from a few values, which would let
	// an attacker guess other people's codes. SecureRandom is built for secrets.
	private final SecureRandom random = new SecureRandom();

	private final JdbcClient db;

	ShareCodeService(JdbcClient db) {
		this.db = db;
	}

	Created create(long employerId, String employeeRef) throws NoSuchAlgorithmException {
		byte[] bytes = new byte[16];
		random.nextBytes(bytes);
		String code = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
		byte[] hash = MessageDigest.getInstance("SHA-256").digest(code.getBytes(StandardCharsets.UTF_8));
		OffsetDateTime expiresAt = db.sql("""
				insert into share_code (code_hash, employer_id, employee_ref, expires_at)
				values (?, ?, ?, now() + interval '7 days') returning expires_at
				""").params(hash, employerId, employeeRef).query(OffsetDateTime.class).single();
		return new Created(code, expiresAt);
	}

}
