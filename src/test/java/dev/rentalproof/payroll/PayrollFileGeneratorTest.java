package dev.rentalproof.payroll;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;


/** Checks the fake payroll files, because every import test later trusts their row counts. */
class PayrollFileGeneratorTest {

	// The month and day ranges matter: a plain \d{2} would accept the bad date 2026-13-45.
	private static final String GOOD_ROW =
			"E\\d{7},[A-Za-z]+ [A-Za-z]+,\\d+\\.00,(FULL_TIME|PART_TIME|CASUAL),"
					+ "\\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\\d|3[01])";

	@TempDir
	Path folder;

	@Test
	void writesAHeaderAndOnlyGoodRowsWhenBadRowsAreTurnedOff() throws Exception {
		Path file = folder.resolve("good.csv");

		int badRows = PayrollFileGenerator.generate(file, 100, 0);

		List<String> lines = Files.readAllLines(file);
		assertThat(badRows).isZero();
		assertThat(lines).hasSize(101).first().isEqualTo(PayrollFileGenerator.HEADER);
		assertThat(lines.subList(1, 101)).allMatch(line -> line.matches(GOOD_ROW)).doesNotHaveDuplicates();
	}

	@Test
	void reportsExactlyHowManyBadRowsItWrote() throws Exception {
		Path file = folder.resolve("mixed.csv");

		int badRows = PayrollFileGenerator.generate(file, 100, 10);

		List<String> rows = Files.readAllLines(file).subList(1, 101);
		assertThat(badRows).isEqualTo(10);
		assertThat(rows.stream().filter(row -> !row.matches(GOOD_ROW))).hasSize(8);
	}

	@Test
	void sameInputGivesTheSameFile() throws Exception {
		Path first = folder.resolve("first.csv");
		Path second = folder.resolve("second.csv");

		PayrollFileGenerator.generate(first, 100, 10);
		PayrollFileGenerator.generate(second, 100, 10);

		assertThat(first).hasSameTextualContentAs(second);
	}

	@Test
	void someBadRowsRepeatThePreviousEmployeeRef() throws Exception {
		Path file = folder.resolve("repeated.csv");
		PayrollFileGenerator.generate(file, 100, 10);
		List<String> rows = Files.readAllLines(file).subList(1, 101);

		int repeated = 0;
		for (int i = 1; i < rows.size(); i++) {
			String previousRef = rows.get(i - 1).split(",")[0];
			String ref = rows.get(i).split(",")[0];
			if (previousRef.equals(ref)) {
				repeated++;
			}
		}

		assertThat(repeated).isEqualTo(2);
	}

}
