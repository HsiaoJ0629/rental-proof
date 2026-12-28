package dev.rentalproof.verification;

class NotAVerificationIdException extends RuntimeException {

	// Fixed text and no cause on purpose. The dead-letter record copies exception messages and stack
	// traces into its headers, and UUID.fromString's exception quotes the payload: passing it on would
	// copy the payload into the headers.
	NotAVerificationIdException() {
		super("Not a verification id");
	}

}
