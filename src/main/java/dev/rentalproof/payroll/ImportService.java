package dev.rentalproof.payroll;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

/**
 * Accepts an uploaded file, starts the import in the background and reports its progress.
 *
 * shortcut: the waiting list lives in memory, so if the app stops, waiting and running imports stay
 * unfinished. Milestone 4 makes them continue after a restart.
 */
@Service
class ImportService {

	private static final Logger log = LoggerFactory.getLogger(ImportService.class);

	/**
	 * rowsImported and rowsDuplicate are null until the import finishes. A duplicate is a good row we
	 * already had, either from an earlier import or from higher up in the same file.
	 */
	record Progress(UUID id, String fileName, String status, long rowsRead, Long rowsImported, long rowsRejected,
			Long rowsDuplicate, OffsetDateTime createdAt, OffsetDateTime finishedAt) {
	}

	private final JdbcClient db;

	private final UploadFolder uploads;

	private final JobOperator jobOperator;

	private final Job payrollImport;

	private final AsyncTaskExecutor background;

	ImportService(JdbcClient db, UploadFolder uploads, JobOperator jobOperator, Job payrollImport,
			AsyncTaskExecutor applicationTaskExecutor) {
		this.db = db;
		this.uploads = uploads;
		this.jobOperator = jobOperator;
		this.payrollImport = payrollImport;
		this.background = applicationTaskExecutor;
	}

	/** Checks only the first line, so a wrong file gets an answer now instead of failing later. */
	boolean hasPayrollHeader(MultipartFile file) throws IOException {
		try (var reader = new BufferedReader(new InputStreamReader(file.getInputStream(), StandardCharsets.UTF_8))) {
			// Read a fixed amount instead of readLine(): a file with no line breaks would otherwise be
			// loaded into memory as one enormous line.
			char[] start = new char[PayrollLineParser.HEADER.length() + 2];
			int length = reader.read(start);
			// Excel puts an invisible character (a "byte order mark") at the start of its CSV files.
			String text = new String(start, 0, Math.max(length, 0)).replace("﻿", "");
			return text.lines().findFirst().orElse("").equals(PayrollLineParser.HEADER);
		}
	}

	/**
	 * Saves the file and returns straight away. Importing inside the request would keep the caller
	 * waiting, and a dropped connection would leave them not knowing what happened.
	 */
	UUID start(long employerId, MultipartFile file) throws IOException {
		UUID id = UUID.randomUUID();
		Path saved = uploads.fileFor(id);
		Files.createDirectories(saved.getParent());
		try {
			file.transferTo(saved);
			db.sql("insert into import_job (id, employer_id, file_name) values (?, ?, ?)")
				.params(id, employerId, file.getOriginalFilename())
				.update();
		}
		catch (IOException | RuntimeException ex) {
			// Don't leave a file of salaries behind that no import knows about.
			Files.deleteIfExists(saved);
			throw ex;
		}
		background.execute(() -> runImport(id, employerId));
		return id;
	}

	private void runImport(UUID id, long employerId) {
		// The parameters identify this run. Batch uses them to recognise the same import if it's
		// started again, and continues it instead of starting over.
		JobParameters parameters = new JobParametersBuilder().addString("importId", id.toString())
			.addLong("employerId", employerId)
			.toJobParameters();
		try {
			jobOperator.start(payrollImport, parameters);
		}
		catch (Exception ex) {
			// Nobody is waiting for this thread, so an error here would disappear if we didn't log it.
			log.error("Import {} could not start", id, ex);
			db.sql("update import_job set status = 'FAILED', finished_at = now() where id = ?").param(id).update();
			uploads.delete(id);
		}
	}

	/** Returns nothing if the import belongs to another employer, the same as if it didn't exist. */
	Optional<Progress> progress(UUID id, long employerId) {
		return db.sql("""
				select id, file_name, status, rows_read, rows_imported, rows_rejected,
				       rows_read - rows_rejected - rows_imported as rows_duplicate, created_at, finished_at
				from import_job
				where id = ? and employer_id = ?
				""").params(id, employerId).query(Progress.class).optional();
	}

}
