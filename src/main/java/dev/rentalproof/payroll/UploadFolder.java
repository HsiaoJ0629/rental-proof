package dev.rentalproof.payroll;

import java.nio.file.Path;
import java.util.UUID;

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

	private final Path folder;

	UploadFolder(@Value("${rentalproof.upload-dir}") Path folder) {
		this.folder = folder.toAbsolutePath();
	}

	Path fileFor(UUID importId) {
		return folder.resolve(importId + ".csv");
	}

}
