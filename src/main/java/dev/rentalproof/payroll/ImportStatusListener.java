package dev.rentalproof.payroll;

import java.io.IOException;
import java.nio.file.Files;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.JobExecutionListener;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Updates import_job when an import starts and ends. Batch has its own status tables, but our API
 * reads ours, so callers don't depend on how Batch stores things.
 */
@Component
class ImportStatusListener implements JobExecutionListener {

	private static final Logger log = LoggerFactory.getLogger(ImportStatusListener.class);

	private final JdbcClient db;

	private final UploadFolder uploads;

	ImportStatusListener(JdbcClient db, UploadFolder uploads) {
		this.db = db;
		this.uploads = uploads;
	}

	@Override
	public void beforeJob(JobExecution execution) {
		db.sql("update import_job set status = 'RUNNING' where id = ?").param(importId(execution)).update();
	}

	@Override
	public void afterJob(JobExecution execution) {
		UUID id = importId(execution);
		boolean completed = execution.getStatus() == BatchStatus.COMPLETED;
		if (completed) {
			deleteFile(id);
		}
		// Count the saved rows once, here. Counting after every chunk would get slower and slower.
		db.sql("""
				update import_job
				set status = ?, finished_at = now(),
				    rows_imported = (select count(*) from payroll_record where import_job_id = import_job.id)
				where id = ?
				""").params(completed ? "COMPLETED" : "FAILED", id).update();
	}

	/** The file is full of names and salaries, so don't keep it once the rows are saved. */
	private void deleteFile(UUID id) {
		try {
			Files.deleteIfExists(uploads.fileFor(id));
		}
		catch (IOException ex) {
			// The import itself worked, so warn instead of reporting it as failed.
			log.warn("Could not delete the uploaded file for import {}", id, ex);
		}
	}

	private UUID importId(JobExecution execution) {
		return UUID.fromString(execution.getJobParameters().getString("importId"));
	}

}
