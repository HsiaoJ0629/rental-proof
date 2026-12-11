package dev.rentalproof.payroll;

/** The result of checking one line. It has either a row to save or a problem to report, never both. */
record ParsedLine(long lineNumber, PayrollRow row, String problem) {

	boolean isGood() {
		return row != null;
	}

}
