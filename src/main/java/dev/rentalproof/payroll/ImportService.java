package dev.rentalproof.payroll;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.launch.JobRestartException;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

/**
 * Accepts an uploaded file, starts the import in the background and reports its progress.
 *
 * After a stop or crash, imports that were cut off finish the next time the app starts: ones Batch
 * marked FAILED or STOPPED, ones it still shows as running, ones that never started, and ones whose
 * result was never saved.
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

	private final JobRepository jobRepository;

	private final Job payrollImport;

	private final AsyncTaskExecutor background;

	private final ImportStatusListener listener;

	// Set once the app starts closing. Read by the import threads, so it must be volatile.
	private volatile boolean shuttingDown;

	// Set when this bean is created, which is before the web server takes any request.
	private final Instant startedAt;

	ImportService(JdbcClient db, UploadFolder uploads, JobOperator jobOperator, JobRepository jobRepository,
			Job payrollImport, AsyncTaskExecutor applicationTaskExecutor, ImportStatusListener listener) {
		this.listener = listener;
		// Read from PostgreSQL, because created_at comes from its clock. Docker's VM clock can drift from
		// this computer's, and a cut-off on the wrong clock would hide the import that was just killed.
		this.startedAt = db.sql("select now()").query(OffsetDateTime.class).single().toInstant();
		this.db = db;
		this.uploads = uploads;
		this.jobOperator = jobOperator;
		this.jobRepository = jobRepository;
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
		// shortcut: an import that passes this check just before shutdown and starts after stopRunningImports
		// looked is not stopped; it relies on the executor's phase wait. Upgrade by checking the flag again
		// after jobOperator.start.
		if (shuttingDown) {
			// The import stays PENDING with its file, and resumeUnfinished starts it on the next boot.
			log.info("Import {} not started: the app is shutting down", id);
			return;
		}
		try {
			jobOperator.start(payrollImport, parametersFor(id, employerId));
		}
		catch (Exception ex) {
			// Nobody is waiting for this thread, so an error here would disappear if we didn't log it.
			log.error("Import {} could not start", id, ex);
			db.sql("update import_job set status = 'FAILED', finished_at = now() where id = ?").param(id).update();
			uploads.delete(id);
		}
	}

	/**
	 * The parameters identify this run. Batch uses them to recognise the same import if it's started
	 * again, and continues it instead of starting over.
	 */
	private JobParameters parametersFor(UUID id, long employerId) {
		return new JobParametersBuilder().addString("importId", id.toString())
			.addLong("employerId", employerId)
			.toJobParameters();
	}

	/**
	 * Runs once the app is ready. The web server already takes uploads before this event fires, so only
	 * imports created before this bean existed are considered; without that, recovery would restart a
	 * live import. The cut-off is PostgreSQL's own clock, read when this bean was created.
	 */
	@EventListener(ApplicationReadyEvent.class)
	void resumeAtStartup() {
		resumeUnfinished(startedAt);
	}

	/**
	 * Continues imports that were cut off. A restart is the same Batch JobInstance with a new
	 * JobExecution. The reader's position is saved in the step execution context in the same
	 * transaction as each chunk, so the restart carries on after the last committed chunk. Rows in a
	 * chunk that was not committed are read again, which is safe because inserts use ON CONFLICT DO
	 * NOTHING.
	 *
	 * shortcut: only one app instance may run recovery; a second server would restart imports that are
	 * still running on the first. Upgrade by recording which instance owns an import.
	 *
	 * shortcut: no retry limit; an import that crashes the app every time is restarted on every boot.
	 * Upgrade by counting attempts.
	 */
	void resumeUnfinished(Instant createdBefore) {
		record Unfinished(UUID id, long employerId) {
		}
		var unfinished = db.sql("""
				select id, employer_id from import_job
				where status in ('PENDING', 'RUNNING') and created_at < ?
				order by created_at
				""").param(java.sql.Timestamp.from(createdBefore)).query(Unfinished.class).list();
		for (Unfinished item : unfinished) {
			try {
				if (!Files.exists(uploads.fileFor(item.id()))) {
					log.warn("Import {} is unfinished and its file is gone, marking it FAILED", item.id());
					db.sql("update import_job set status = 'FAILED', finished_at = now() where id = ?")
						.param(item.id())
						.update();
					continue;
				}
				JobExecution last = jobRepository.getLastJobExecution("payrollImport",
						parametersFor(item.id(), item.employerId()));
				if (last == null) {
					// The waiting list was in memory, so a stop loses it; the import_job row is the durable record.
					log.info("Import {} never started in Batch, starting it", item.id());
					background.execute(() -> runImport(item.id(), item.employerId()));
				}
				else if (last.getStatus().isRunning()) {
					// A kill leaves the execution STARTED with no end time (STARTING if the kill came between
					// launch and the job starting, STOPPING if it came during a stop). Batch refuses to restart it
					// (JobExecutionAlreadyRunningException) because it can't tell a dead run from a live one.
					// Only we know it's dead: it was created before this app started. Not abandon: Batch
					// refuses to abandon a STARTED execution, and an abandoned instance counts as finished,
					// so restart would throw JobInstanceAlreadyCompleteException and the rest of the file
					// would never be read.
					log.info("Import {} is {} in Batch but its app is gone, continuing it", item.id(), last.getStatus());
					JobExecution recovered = jobOperator.recover(last);
					background.execute(() -> restart(item.id(), recovered));
				}
				else if (last.getStatus() == BatchStatus.COMPLETED) {
					// A COMPLETED instance can't be restarted (JobInstanceAlreadyCompleteException). The rows are
					// all saved; only our result is missing.
					log.info("Import {} completed in Batch but its result was not saved, saving it", item.id());
					listener.afterJob(last);
				}
				else if (last.getStatus() == BatchStatus.FAILED || last.getStatus() == BatchStatus.STOPPED) {
					log.info("Continuing import {}", item.id());
					background.execute(() -> restart(item.id(), last));
				}
				else {
					log.info("Import {} is {} in Batch, leaving it", item.id(), last.getStatus());
				}
			}
			catch (RuntimeException ex) {
				// One bad import must not stop the others from continuing.
				log.error("Import {} could not be continued", item.id(), ex);
			}
		}
	}

	private void restart(UUID id, JobExecution last) {
		if (shuttingDown) {
			log.info("Import {} not restarted: the app is shutting down", id);
			return;
		}
		try {
			jobOperator.restart(last);
		}
		catch (JobRestartException | RuntimeException ex) {
			log.error("Import {} could not be restarted", id, ex);
		}
	}

	/**
	 * Runs when the app starts closing, before anything is shut down. Spring then stops lifecycle beans:
	 * the task executor waits for running imports, but only up to
	 * spring.lifecycle.timeout-per-shutdown-phase (30 s by default), and after that the database pool
	 * is closed. So we ask Batch to stop here, and wait here too, so the wait does not depend on that
	 * setting. spring.task.execution.shutdown.await-termination does not help: it waits only after the
	 * pool is gone, and it would run imports still in the queue against the closed pool.
	 *
	 * Without this stop, the pool closes under a running chunk. The import then ends FAILED (and the
	 * file is deleted, so it can never continue) or stays STARTED forever.
	 */
	@EventListener(ContextClosedEvent.class)
	void stopAtShutdown() {
		shuttingDown = true;
		stopRunningImports(Duration.ofSeconds(30));
	}

	/**
	 * Asks Batch to stop each running import, then waits until they have. STOPPING only asks: after the
	 * chunk it is writing commits, the step sees STOPPING, ends, and the job is saved as STOPPED. The next
	 * start continues after that chunk.
	 *
	 * Not jobOperator.stop(execution), for two reasons found in Batch 6.1.0:
	 * - It saves the job as STOPPED with an end time at once, while the chunk is still running, so waiting
	 *   for "not running" would return straight away and the database pool would close under the chunk.
	 * - It borrows the running step's StepScope on this thread and then closes it. Closing the scope closes
	 *   our step-scoped reader, which resets its line count to 0, so the chunk saves read.count 0 and the
	 *   restart reads the whole file again (rows_read 8000 for a 5000-row file).
	 *
	 * So we write STOPPING to Batch's own table, in one statement that only changes an execution still
	 * STARTING or STARTED. Reading the execution and saving it back would be a race: an import that
	 * finished in between would be set back to STOPPING with no end time, and every later shutdown would
	 * wait the full timeout for it.
	 */
	void stopRunningImports(Duration wait) {
		var running = jobRepository.findRunningJobExecutions("payrollImport");
		for (JobExecution execution : running) {
			try {
				db.sql("update batch_job_execution set status = 'STOPPING', version = version + 1, last_updated = now() "
						+ "where job_execution_id = ? and status in ('STARTING', 'STARTED')")
					.param(execution.getId())
					.update();
			}
			catch (RuntimeException ex) {
				// One failure must not stop the others being asked.
				log.warn("Could not stop import execution {}", execution.getId(), ex);
			}
		}
		var deadline = System.nanoTime() + wait.toNanos();
		while (running.stream().anyMatch(e -> jobRepository.getJobExecution(e.getId()).getStatus().isRunning())) {
			if (System.nanoTime() >= deadline) {
				log.warn("Imports were still running after {}, closing anyway", wait);
				return;
			}
			try {
				Thread.sleep(100);
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
				return;
			}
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
