package dev.rentalproof.verification;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.OffsetDateTime;
import java.util.Base64;
import java.util.Optional;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class ShareCodeService {

	record Created(String code, OffsetDateTime expiresAt) {
	}

	record Redeemed(long shareCodeId) {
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
		OffsetDateTime expiresAt = db.sql("""
				insert into share_code (code_hash, employer_id, employee_ref, expires_at)
				values (?, ?, ?, now() + interval '7 days') returning expires_at
				""").params(hash(code), employerId, employeeRef).query(OffsetDateTime.class).single();
		return new Created(code, expiresAt);
	}

	/**
	 * Uses up a code, or returns empty if it is unknown, already used or expired. One statement, on
	 * purpose. Under READ COMMITTED (PostgreSQL's default), a second transaction updating the same
	 * row waits for the first one's row lock. When the first commits, PostgreSQL re-checks the where
	 * clause, sees used_at is set, and updates 0 rows. A select followed by an update would let both
	 * requests pass the select, and one code would be used twice.
	 */
	Optional<Redeemed> redeem(String code) throws NoSuchAlgorithmException {
		return db.sql("""
				update share_code set used_at = now()
				where code_hash = ? and used_at is null and expires_at > now()
				returning id
				""").param(hash(code)).query(Long.class).optional().map(Redeemed::new);
	}

	private static byte[] hash(String code) throws NoSuchAlgorithmException {
		return MessageDigest.getInstance("SHA-256").digest(code.getBytes(StandardCharsets.UTF_8));
	}

}
