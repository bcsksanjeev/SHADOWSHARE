use std::path::{Component, Path, PathBuf};

const MAX_FILENAME_LEN: usize = 240;

const WINDOWS_RESERVED_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

/// Strictly validates a remote-supplied filename to prevent path traversal,
/// directory injection, control characters, and reserved OS filenames.
pub fn sanitize_filename(raw: &str) -> Result<String, String> {
    if raw.is_empty() {
        return Err("Filename cannot be empty.".to_string());
    }
    if raw.len() > MAX_FILENAME_LEN {
        return Err(format!(
            "Filename exceeds maximum length of {MAX_FILENAME_LEN} bytes."
        ));
    }
    if raw.contains('\0')
        || raw.chars().any(|c| c.is_control())
        || raw.contains('/')
        || raw.contains('\\')
        || raw.contains(':')
    {
        return Err(
            "Unsafe filename: path separators, colons, or control characters are forbidden."
                .to_string(),
        );
    }

    // Reject Windows-invalid filename characters across both platforms for safe cross-platform transfer.
    const INVALID_CHARS: &[char] = &['<', '>', '"', '|', '?', '*'];
    if raw.chars().any(|c| INVALID_CHARS.contains(&c)) {
        return Err("Unsafe filename: contains forbidden OS filename characters.".to_string());
    }

    if raw == "." || raw == ".." || raw.contains("..") {
        return Err("Unsafe filename: relative traversal segments are forbidden.".to_string());
    }

    // Strip trailing dots/spaces which Windows silently drops and which could bypass checks.
    if raw.ends_with('.') || raw.ends_with(' ') {
        return Err("Unsafe filename: trailing dots or spaces are not permitted.".to_string());
    }

    let path = Path::new(raw);
    let mut components = path.components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) => {}
        _ => {
            return Err("Unsafe filename: must be a single normal filename component.".to_string());
        }
    }

    let stem = Path::new(raw)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(raw);
    if WINDOWS_RESERVED_NAMES
        .iter()
        .any(|res| res.eq_ignore_ascii_case(stem))
    {
        return Err("Unsafe filename: matches a reserved OS device name.".to_string());
    }

    Ok(raw.to_string())
}

/// Resolves `(final_path, temp_part_path)` inside `download_dir`, strictly preventing
/// path traversal and refusing to overwrite an existing destination file.
pub fn resolve_safe_destination(
    download_dir: &Path,
    raw_file_name: &str,
    transfer_id: &str,
) -> Result<(PathBuf, PathBuf), String> {
    let safe_name = sanitize_filename(raw_file_name)?;
    let safe_id: String = transfer_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();
    if safe_id.is_empty() {
        return Err("Invalid transfer ID for temporary file.".to_string());
    }

    let final_path = download_dir.join(&safe_name);
    if final_path.parent() != Some(download_dir) {
        return Err("Destination path escaped target download directory.".to_string());
    }
    if final_path.exists() {
        return Err(format!(
            "Destination file already exists ({safe_name}). Automatic overwrite is disabled."
        ));
    }

    let temp_name = format!(".shadowshare-{safe_id}-{safe_name}.sspart");
    let temp_path = download_dir.join(temp_name);
    if temp_path.parent() != Some(download_dir) {
        return Err("Temporary path escaped target download directory.".to_string());
    }
    if temp_path.exists() {
        return Err("Temporary transfer file already exists.".to_string());
    }

    Ok((final_path, temp_path))
}

/// Infers a clean, safe display file type label from a filename extension.
pub fn infer_file_type_label(file_name: &str) -> String {
    match Path::new(file_name)
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .as_deref()
    {
        Some(ext) if !ext.is_empty() => format!("{} File", ext.to_ascii_uppercase()),
        _ => "Binary File".to_string(),
    }
}

/// Verifies receiver-side file size and SHA-256 digest against sender metadata.
pub fn verify_transfer_integrity(
    expected_size: u64,
    actual_size: u64,
    expected_sha256: &str,
    actual_sha256: &str,
) -> Result<(), String> {
    if expected_size != actual_size {
        return Err(format!(
            "File size mismatch: expected {expected_size} bytes, received {actual_size} bytes."
        ));
    }
    if expected_sha256.len() != 64 || actual_sha256.len() != 64 {
        return Err("Invalid SHA-256 digest length.".to_string());
    }
    if !expected_sha256.eq_ignore_ascii_case(actual_sha256) {
        return Err(format!(
            "SHA-256 integrity verification failed (expected {expected_sha256}, computed {actual_sha256})."
        ));
    }
    Ok(())
}

pub fn encode_hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_filename_rejects_traversal_and_unsafe_names() {
        assert!(sanitize_filename("").is_err());
        assert!(sanitize_filename(".").is_err());
        assert!(sanitize_filename("..").is_err());
        assert!(sanitize_filename("../secret.txt").is_err());
        assert!(sanitize_filename("..\\secret.txt").is_err());
        assert!(sanitize_filename("folder/file.txt").is_err());
        assert!(sanitize_filename("folder\\file.txt").is_err());
        assert!(sanitize_filename("C:file.txt").is_err());
        assert!(sanitize_filename("bad\0name.txt").is_err());
        assert!(sanitize_filename("CON.txt").is_err());
        assert!(sanitize_filename("nul").is_err());
        assert!(sanitize_filename("trailing. ").is_err());
        assert!(sanitize_filename("trailing.").is_err());
        assert!(sanitize_filename("bad<name>.txt").is_err());
        assert!(sanitize_filename(&"a".repeat(245)).is_err());

        assert_eq!(
            sanitize_filename("archive.tar.gz").unwrap(),
            "archive.tar.gz"
        );
        assert_eq!(
            sanitize_filename("report 2026.pdf").unwrap(),
            "report 2026.pdf"
        );
    }

    #[test]
    fn resolve_safe_destination_refuses_overwrite() {
        let temp_dir =
            std::env::temp_dir().join(format!("shadowshare-sec-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();

        let existing = temp_dir.join("existing.txt");
        std::fs::write(&existing, b"keep-me").unwrap();

        let err = resolve_safe_destination(&temp_dir, "existing.txt", "tx-1").unwrap_err();
        assert!(err.contains("already exists"));

        let (final_p, part_p) = resolve_safe_destination(&temp_dir, "fresh.bin", "tx-2").unwrap();
        assert_eq!(final_p, temp_dir.join("fresh.bin"));
        assert!(part_p.to_string_lossy().ends_with(".sspart"));

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn verify_transfer_integrity_catches_size_and_hash_mismatches() {
        let valid_hash = "a".repeat(64);
        let other_hash = "b".repeat(64);

        assert!(verify_transfer_integrity(100, 100, &valid_hash, &valid_hash).is_ok());

        let size_err = verify_transfer_integrity(100, 99, &valid_hash, &valid_hash).unwrap_err();
        assert!(size_err.contains("size mismatch"));

        let hash_err = verify_transfer_integrity(100, 100, &valid_hash, &other_hash).unwrap_err();
        assert!(hash_err.contains("SHA-256 integrity verification failed"));
    }
}
