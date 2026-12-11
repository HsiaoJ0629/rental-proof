package dev.rentalproof.login;

/** Who a login belongs to. The names must match the check on app_user.role in V1__login.sql. */
public enum Role {

	/** Uploads payroll files. */
	EMPLOYER,

	/** Asks whether a renter's income is high enough. */
	AGENT

}
