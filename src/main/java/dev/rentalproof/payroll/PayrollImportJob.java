package dev.rentalproof.payroll;

import java.util.UUID;

import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.item.file.FlatFileItemReader;
import org.springframework.batch.infrastructure.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Puts the import together. In Spring Batch, a job is made of steps. Ours has one step, which repeats
 * this until the file ends:
 *
 *   read 1,000 lines -> check each one -> save them in one transaction
 *
 * Batch remembers the last saved chunk, so a stopped import can continue from there.
 */
@Configuration
class PayrollImportJob {

	/**
	 * Rows per transaction. Smaller means more commits, which is slower. Bigger uses more memory and
	 * loses more work if a chunk fails. 1,000 is a common starting point; measure before changing it.
	 */
	private static final int CHUNK_SIZE = 1000;

	@Bean
	Job payrollImport(JobRepository jobRepository, Step importRows, ImportStatusListener statusListener) {
		return new JobBuilder("payrollImport", jobRepository).listener(statusListener).start(importRows).build();
	}

	@Bean
	Step importRows(JobRepository jobRepository, PlatformTransactionManager transactionManager,
			FlatFileItemReader<PayrollLine> payrollReader, PayrollLineParser parser, PayrollChunkWriter writer) {
		return new StepBuilder("importRows", jobRepository).<PayrollLine, ParsedLine>chunk(CHUNK_SIZE)
			.transactionManager(transactionManager)
			.reader(payrollReader)
			.processor(parser)
			.writer(writer)
			.build();
	}

	/**
	 * Reads one line at a time, so a 50 MB file never sits in memory as a whole. StepScope gives each
	 * import its own reader, because a reader remembers its position in the file.
	 */
	@Bean
	@StepScope
	FlatFileItemReader<PayrollLine> payrollReader(UploadFolder uploads,
			@Value("#{jobParameters['importId']}") String importId) {
		return new FlatFileItemReaderBuilder<PayrollLine>().name("payrollReader")
			.resource(new FileSystemResource(uploads.fileFor(UUID.fromString(importId))))
			.encoding("UTF-8")
			.linesToSkip(1)
			// By default, lines starting with # are silently skipped as comments. Those rows would
			// vanish without being counted, so treat every line as data.
			.comments(new String[0])
			.lineMapper((text, number) -> new PayrollLine(number, text))
			.build();
	}

}
