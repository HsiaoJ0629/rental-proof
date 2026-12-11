package dev.rentalproof.payroll;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.LocalDate;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Checks how one line of the file becomes either a good row or a reason it was rejected. */
class PayrollLineParserTest {

	private final PayrollLineParser parser = new PayrollLineParser();

	@Test
	void readsAGoodRow() {
		ParsedLine result = parse("E0000001,Ava Chen,75000.50,FULL_TIME,2026-12-01");

		assertThat(result.problem()).isNull();
		assertThat(result.row()).isEqualTo(new PayrollRow("E0000001", "Ava Chen", new BigDecimal("75000.50"),
				"FULL_TIME", LocalDate.of(2026, 12, 1)));
	}

	@Test
	void aCommaInsideQuotesIsPartOfTheName() {
		assertThat(parse("E1,\"Chen, Ava\",75000,CASUAL,2026-12-01").row().fullName()).isEqualTo("Chen, Ava");
	}

	// ~ separates the two values here, because the lines themselves contain commas.
	@ParameterizedTest
	@CsvSource(delimiter = '~', quoteCharacter = '`', textBlock = """
			E1,Ava Chen,75000.00,FULL_TIME                ~ columns
			E1,Ava Chen,75000.00,FULL_TIME,2026-12-01,x   ~ columns
			,Ava Chen,75000.00,FULL_TIME,2026-12-01       ~ employee_ref
			E1,,75000.00,FULL_TIME,2026-12-01             ~ full_name
			E1,Ava Chen,-500.00,FULL_TIME,2026-12-01      ~ annual_income
			E1,Ava Chen,unknown,FULL_TIME,2026-12-01      ~ annual_income
			E1,Ava Chen,1.234,FULL_TIME,2026-12-01        ~ annual_income
			E1,Ava Chen,99999999999,FULL_TIME,2026-12-01  ~ annual_income
			E1,Ava Chen,75000.00,BOSS,2026-12-01          ~ employment_status
			E1,Ava Chen,75000.00,FULL_TIME,2026-13-45     ~ as_of_date
			E1,Ava Chen,75000.00,FULL_TIME,01/12/2026     ~ as_of_date
			""")
	void saysWhichColumnIsWrong(String line, String expected) {
		ParsedLine result = parse(line);

		assertThat(result.row()).isNull();
		assertThat(result.lineNumber()).isEqualTo(7);
		assertThat(result.problem()).contains(expected);
	}

	// PostgreSQL can't store this character, and its unique index can't hold a very long value. Either
	// one would make the insert fail and stop the whole import, so they must be caught here.
	@Test
	void rejectsValuesTheDatabaseCannotStore() {
		assertThat(parse("E1\0,Ava Chen,75000.00,FULL_TIME,2026-12-01").problem()).contains("employee_ref");
		assertThat(parse("E".repeat(5000) + ",Ava Chen,75000.00,FULL_TIME,2026-12-01").problem())
			.contains("employee_ref");
	}

	@Test
	void theReasonNeverRepeatsThePersonalData() {
		assertThat(parse("E1,Ava Chen,secret-salary,FULL_TIME,2026-12-01").problem()).doesNotContain("secret-salary",
				"Ava Chen");
	}

	@Test
	void ignoresABlankLine() {
		assertThat(parse("")).isNull();
	}

	private ParsedLine parse(String text) {
		return parser.process(new PayrollLine(7, text));
	}

}
