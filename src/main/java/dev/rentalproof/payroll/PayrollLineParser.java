package dev.rentalproof.payroll;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Set;

import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.batch.infrastructure.item.file.transform.DelimitedLineTokenizer;
import org.springframework.stereotype.Component;

/**
 * Checks one line and turns it into a row. This is the middle part of a Spring Batch step:
 * read -> process -> write.
 *
 * A bad line is returned as a result, not thrown as an exception. Bad rows are expected here, and an
 * exception would make Batch undo the whole chunk of 1,000 rows and retry to find the bad one. Batch
 * can do that for you (look up "skip policy"), but it's slower when many rows are bad.
 */
@Component
class PayrollLineParser implements ItemProcessor<PayrollLine, ParsedLine> {

	static final String HEADER = "employee_ref,full_name,annual_income,employment_status,as_of_date";

	private static final Set<String> STATUSES = Set.of("FULL_TIME", "PART_TIME", "CASUAL");

	@Override
	public ParsedLine process(PayrollLine line) {
		if (line.text().isBlank()) {
			// In Spring Batch, returning null means "leave this one out".
			return null;
		}
		// An encoding is the rule for turning bytes into letters. If a file isn't UTF-8, Java doesn't fail:
		// it swaps each byte it can't read for this one character. The real letter is lost, so saving the
		// row would store a wrong name, and a corrected upload would then be skipped as a duplicate.
		if (line.text().indexOf('\uFFFD') >= 0) {
			return new ParsedLine(line.number(), null, "Some characters can't be read. Save the file as UTF-8");
		}
		// Not line.split(","): that would cut a quoted name such as "Chen, Ava" in half.
		String[] values = new DelimitedLineTokenizer().tokenize(line.text()).getValues();
		String problem = findProblem(values);
		if (problem != null) {
			return new ParsedLine(line.number(), null, problem);
		}
		return new ParsedLine(line.number(), new PayrollRow(values[0], values[1], new BigDecimal(values[2]), values[3],
				LocalDate.parse(values[4])), null);
	}

	/**
	 * Returns what's wrong, or null if the row is fine. The messages never include the value itself,
	 * because it may be someone's name or salary and error messages get copied into logs and emails.
	 */
	private String findProblem(String[] values) {
		if (values.length != 5) {
			return "Expected 5 columns but found " + values.length;
		}
		if (!isStorableText(values[0], 50)) {
			return "employee_ref must have 1 to 50 normal characters";
		}
		if (!isStorableText(values[1], 200)) {
			return "full_name must have 1 to 200 normal characters";
		}
		// Up to 10 digits before the point, because that's what numeric(12, 2) in the table can hold.
		if (!values[2].matches("\\d{1,10}(\\.\\d{1,2})?")) {
			return "annual_income must be a number such as 75000.00";
		}
		if (!STATUSES.contains(values[3])) {
			return "employment_status must be FULL_TIME, PART_TIME or CASUAL";
		}
		if (!isRealDate(values[4])) {
			return "as_of_date must be a real date such as 2026-12-01";
		}
		return null;
	}

	/**
	 * Catches text that PostgreSQL would refuse: the invisible "null" character, and values too long
	 * for the unique index. One row like that would otherwise make the whole import fail.
	 */
	private boolean isStorableText(String value, int maxLength) {
		return !value.isBlank() && value.length() <= maxLength && value.chars().noneMatch(Character::isISOControl);
	}

	private boolean isRealDate(String value) {
		try {
			LocalDate.parse(value);
			return value.length() == 10;
		}
		catch (DateTimeParseException ex) {
			return false;
		}
	}

}
