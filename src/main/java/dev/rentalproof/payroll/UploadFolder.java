package dev.rentalproof.payroll;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Where uploaded files wait to be imported. Files are named after our own import ID and never after
 * the name the caller sent: a name like "../../app.jar" could overwrite files outside this folder.
 * That attack is called "path traversal".
 *
 * shortcut: files stay on this computer's disk, use shared storage such as S3 once the app runs on
 * more than one server.
 */
@Component
class UploadFolder {

	private static final Logger log = LoggerFactory.getLogger(UploadFolder.class);

	private final Path folder;

	UploadFolder(@Value("${rentalproof.upload-dir}") Path folder) {
		this.folder = folder.toAbsolutePath();
	}

	Path fileFor(UUID importId) {
		return folder.resolve(importId + ".csv");
	}

	/**
	 * The file is full of names and salaries, so don't keep it once the import has ended. Save the
	 * import's result before calling this. If the app is stopped during a long import, the database
	 * connection closes first and the result can't be saved. That import still says RUNNING, and needs
	 * its file to continue later.
	 */
	void delete(UUID importId) {
		try {
			Files.deleteIfExists(fileFor(importId));
		}
		catch (IOException ex) {
			// The import has already ended, so warn instead of changing its result.
			log.warn("Could not delete the uploaded file for import {}", importId, ex);
		}
	}

}
