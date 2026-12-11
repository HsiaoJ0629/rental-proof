package dev.rentalproof.payroll;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;

/**
 * Writes payroll files full of made-up people, so we can test big imports without real data.
 *
 * Java can run this one file directly, without building the project:
 *
 *   java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 1000000 data/payroll.csv 1000
 *
 * That writes 1,000,000 rows and makes every 1,000th row bad.
 */
public class PayrollFileGenerator {

	static final String HEADER = "employee_ref,full_name,annual_income,employment_status,as_of_date";

	private static final String AS_OF_DATE = "2026-12-01";

	private static final String[] FIRST_NAMES = { "Ava", "Noah", "Mia", "Leo", "Zoe", "Kai", "Ivy", "Max" };

	private static final String[] LAST_NAMES = { "Nguyen", "Smith", "Chen", "Patel", "Brown", "Kim", "Rossi", "Wilson" };

	private static final String[] STATUSES = { "FULL_TIME", "PART_TIME", "CASUAL" };

	public static void main(String[] args) throws IOException {
		if (args.length != 3) {
			System.err.println("Usage: <rows> <output file> <make every Nth row bad, or 0 for none>");
			System.exit(1);
		}
		int rows = Integer.parseInt(args[0]);
		int badRows = generate(Path.of(args[1]), rows, Integer.parseInt(args[2]));
		System.out.println("good=" + (rows - badRows) + " bad=" + badRows);
	}

	/** Returns how many bad rows it wrote, so a test knows exactly what the import should reject. */
	static int generate(Path file, int rows, int badEvery) throws IOException {
		// A fixed seed gives the same "random" file every time. If a test fails, you can repeat it.
		Random random = new Random(42);
		int badRows = 0;
		Files.createDirectories(file.toAbsolutePath().getParent());
		// Rows go to disk as we make them. Building the whole file in memory first would need
		// hundreds of megabytes for a million rows. The import in Milestone 2 uses the same idea.
		try (BufferedWriter out = Files.newBufferedWriter(file)) {
			out.write(HEADER + "\n");
			for (int i = 1; i <= rows; i++) {
				String ref = "E%07d".formatted(i);
				String name = pick(FIRST_NAMES, random) + " " + pick(LAST_NAMES, random);
		
				String income = (30_000 + random.nextInt(170_000)) + ".00";
				String status = pick(STATUSES, random);
				String date = AS_OF_DATE;
				if (badEvery > 0 && i % badEvery == 0) {
					// Take turns between four kinds of mistake that real files contain.
					switch (badRows++ % 5) {
						case 0 -> ref = "";
						case 1 -> income = "-500.00";
						case 2 -> income = "unknown";
						case 3 -> ref = "E%07d".formatted(i-1);
						default -> date = "2026-13-45";
					}
				}
				out.write(String.join(",", ref, name, income, status, date) + "\n");
			}
		}
		return badRows;
	}

	private static String pick(String[] values, Random random) {
		return values[random.nextInt(values.length)];
	}



}
