package dev.rentalproof.payroll;

import java.util.UUID;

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
		if (execution.getStatus() == BatchStatus.STOPPED) {
			// STOPPED means we asked it to pause (a normal shutdown) and it can continue: the chunk it
			// was writing is saved. FAILED means something broke. So leave import_job RUNNING and keep
			// the file, and resumeUnfinished carries on at the next start. Treating it as FAILED would
			// delete the file and the import could never finish.
			return;
		}
		boolean completed = execution.getStatus() == BatchStatus.COMPLETED;
		// Count the saved rows once, here. Counting after every chunk would get slower and slower.
		db.sql("""
				update import_job
				set status = ?, finished_at = now(),
				    rows_imported = (select count(*) from payroll_record where import_job_id = import_job.id)
				where id = ?
				""").params(completed ? "COMPLETED" : "FAILED", id).update();
		uploads.delete(id);
	}

	private UUID importId(JobExecution execution) {
		return UUID.fromString(execution.getJobParameters().getString("importId"));
	}

}
