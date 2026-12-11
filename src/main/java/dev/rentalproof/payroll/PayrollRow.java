package dev.rentalproof.payroll;

import java.math.BigDecimal;
import java.time.LocalDate;

/** One checked row, ready to save. BigDecimal is exact; double can't store some cents exactly. */
record PayrollRow(String employeeRef, String fullName, BigDecimal annualIncome, String employmentStatus,
		LocalDate asOfDate) {
}
