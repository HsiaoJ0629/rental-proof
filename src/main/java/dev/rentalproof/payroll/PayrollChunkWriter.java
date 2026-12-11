package dev.rentalproof.payroll;

import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Saves one chunk: good rows, bad rows and the progress counters.
 *
 * Batch wraps each call in one transaction, so all three are saved together or not at all. If the
 * app dies halfway through a chunk, the database undoes that chunk and the counters still match the
 * rows. Saving them separately could leave a counter that says 5,000 next to 4,000 saved rows.
 *
 * StepScope creates a new writer for each import. Without it, all imports would share one object, and
 * two running at once would mix up their import IDs.
 */
@Component
@StepScope
class PayrollChunkWriter implements ItemWriter<ParsedLine> {

	private final JdbcTemplate jdbc;

	private final UUID importId;

	private final long employerId;

	PayrollChunkWriter(JdbcTemplate jdbc, @Value("#{jobParameters['importId']}") String importId,
			@Value("#{jobParameters['employerId']}") long employerId) {
		this.jdbc = jdbc;
		this.importId = UUID.fromString(importId);
		this.employerId = employerId;
	}

	@Override
	public void write(Chunk<? extends ParsedLine> chunk) {
		// Inserting a row locks its unique key until the transaction ends. Suppose one import saves E1 then
		// E2 while another saves E2 then E1: each can end up waiting for the other forever. PostgreSQL
		// calls that a deadlock and cancels one, which failed the whole import. If everyone saves in the
		// same order, one simply waits its turn. If an employee is listed twice, the first one still wins,
		// because sorting keeps equal rows in file order.
		List<? extends ParsedLine> good = chunk.getItems()
			.stream()
			.filter(ParsedLine::isGood)
			.sorted(Comparator.comparing((ParsedLine line) -> line.row().employeeRef())
				.thenComparing(line -> line.row().asOfDate()))
			.toList();
		List<? extends ParsedLine> bad = chunk.getItems().stream().filter(line -> !line.isGood()).toList();

		// batchUpdate sends all the rows together. One insert per row would spend most of its time
		// waiting for the database to reply. ON CONFLICT DO NOTHING skips rows we already have, so
		// importing the same file again is safe.
		jdbc.batchUpdate("""
				insert into payroll_record
				  (employer_id, import_job_id, employee_ref, full_name, annual_income, employment_status, as_of_date)
				values (?, ?, ?, ?, ?, ?, ?)
				on conflict (employer_id, employee_ref, as_of_date) do nothing
				""", good, chunk.size(), (statement, line) -> {
			PayrollRow row = line.row();
			statement.setLong(1, employerId);
			statement.setObject(2, importId);
			statement.setString(3, row.employeeRef());
			statement.setString(4, row.fullName());
			statement.setBigDecimal(5, row.annualIncome());
			statement.setString(6, row.employmentStatus());
			statement.setObject(7, row.asOfDate());
		});

		jdbc.batchUpdate("""
				insert into import_error (import_job_id, line_number, reason) values (?, ?, ?)
				on conflict (import_job_id, line_number) do nothing
				""", bad, chunk.size(), (statement, line) -> {
			statement.setObject(1, importId);
			statement.setLong(2, line.lineNumber());
			statement.setString(3, line.problem());
		});

		jdbc.update("update import_job set rows_read = rows_read + ?, rows_rejected = rows_rejected + ? where id = ?",
				chunk.size(), bad.size(), importId);
	}

}
