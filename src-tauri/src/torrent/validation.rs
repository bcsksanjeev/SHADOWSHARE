use std::path::{Component, Path, PathBuf};

use librqbit::{Magnet, torrent_from_bytes};

use crate::torrent::state::{TorrentFileEntry, TorrentMetadataPreview};
use crate::transfer::security::sanitize_filename;

/// Validates a magnet URI strictly (must start with `magnet:?` and contain a valid v1 or v2 info hash).
pub fn validate_magnet_uri(raw: &str) -> Result<(Magnet, TorrentMetadataPreview), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Magnet link cannot be empty.".to_string());
    }
    if !trimmed.to_ascii_lowercase().starts_with("magnet:?") {
        return Err("Invalid magnet link: URI must begin with 'magnet:?'.".to_string());
    }

    let magnet = Magnet::parse(trimmed).map_err(|err| format!("Invalid magnet URI: {err}"))?;

    let info_hash = if let Some(id20) = magnet.as_id20() {
        id20.as_string()
    } else if let Some(id32) = magnet.as_id32() {
        id32.as_string()
    } else {
        return Err("Magnet URI does not contain a valid BitTorrent info hash.".to_string());
    };

    let name = magnet
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("Torrent {}", &info_hash[..info_hash.len().min(12)]));

    let preview = TorrentMetadataPreview {
        source_kind: "magnet".to_string(),
        name,
        info_hash,
        total_size_bytes: 0,
        piece_length_bytes: None,
        files: Vec::new(),
        trackers: magnet.trackers.clone(),
        metadata_resolved: false,
    };

    Ok((magnet, preview))
}

/// Validates a relative file path inside a `.torrent` file against traversal, control chars,
/// drive letters, and reserved OS filenames.
pub fn validate_torrent_relative_path(raw_components: &[String]) -> Result<String, String> {
    if raw_components.is_empty() {
        return Err("Torrent contains an empty file path.".to_string());
    }

    let mut clean_parts = Vec::with_capacity(raw_components.len());
    for part in raw_components {
        let sanitized = sanitize_filename(part)?;
        clean_parts.push(sanitized);
    }

    Ok(clean_parts.join("/"))
}

/// Parses and validates `.torrent` metadata bytes, rejecting malformed bencode or unsafe paths.
pub fn validate_torrent_bytes(bytes: &[u8]) -> Result<TorrentMetadataPreview, String> {
    if bytes.is_empty() {
        return Err("Torrent file is empty.".to_string());
    }

    let meta =
        torrent_from_bytes(bytes).map_err(|err| format!("Invalid .torrent metadata: {err}"))?;

    let info_hash = meta.info_hash.as_string();
    let torrent_name = meta
        .info
        .data
        .name
        .as_ref()
        .and_then(|b| std::str::from_utf8(b.as_ref()).ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("torrent-{info_hash}"));

    // Validate top-level torrent name if multi-file or single-file
    let safe_root_name = sanitize_filename(torrent_name.trim())?;

    let mut files = Vec::new();
    let mut total_size_bytes: u64 = 0;

    if let Some(ref multi_files) = meta.info.data.files {
        for (index, entry) in multi_files.iter().enumerate() {
            let mut parts = Vec::with_capacity(entry.path.len());
            for seg in &entry.path {
                let s = std::str::from_utf8(seg.as_ref())
                    .map_err(|_| "Torrent contains non-UTF-8 path segment.".to_string())?;
                parts.push(s.to_string());
            }
            let safe_rel = validate_torrent_relative_path(&parts)?;
            total_size_bytes = total_size_bytes
                .checked_add(entry.length)
                .ok_or_else(|| "Torrent total size overflows u64.".to_string())?;
            files.push(TorrentFileEntry {
                index,
                relative_path: safe_rel,
                size_bytes: entry.length,
            });
        }
    } else if let Some(single_len) = meta.info.data.length {
        total_size_bytes = single_len;
        files.push(TorrentFileEntry {
            index: 0,
            relative_path: safe_root_name.clone(),
            size_bytes: single_len,
        });
    }

    if files.is_empty() {
        return Err("Torrent metadata contains no downloadable files.".to_string());
    }

    let piece_length = meta.info.data.piece_length;
    if piece_length == 0 {
        return Err("Torrent metadata has invalid 0-byte piece length.".to_string());
    }
    if total_size_bytes > 0 {
        let expected_pieces = total_size_bytes.div_ceil(piece_length as u64);
        let actual_pieces_len = meta.info.data.pieces.as_ref().len() as u64;
        if actual_pieces_len != expected_pieces * 20 {
            return Err(format!(
                "Invalid .torrent metadata: expected {} piece hash bytes for {} piece(s), found {}.",
                expected_pieces * 20,
                expected_pieces,
                actual_pieces_len
            ));
        }
    }

    let trackers: Vec<String> = meta
        .iter_announce()
        .filter_map(|u| std::str::from_utf8(u.as_ref()).ok())
        .map(str::to_string)
        .collect();

    Ok(TorrentMetadataPreview {
        source_kind: "torrentFile".to_string(),
        name: safe_root_name,
        info_hash,
        total_size_bytes,
        piece_length_bytes: Some(meta.info.data.piece_length as u64),
        files,
        trackers,
        metadata_resolved: true,
    })
}

/// Validates and ensures a user-selected download destination directory is safe.
pub fn validate_destination_folder(path: &Path) -> Result<PathBuf, String> {
    if path.as_os_str().is_empty() {
        return Err("Destination folder path cannot be empty.".to_string());
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("Destination folder cannot contain '..' traversal segments.".to_string());
    }
    if path.exists() && !path.is_dir() {
        return Err("Selected destination path is a file, not a directory.".to_string());
    }
    std::fs::create_dir_all(path)
        .map_err(|err| format!("Failed to prepare destination directory: {err}"))?;
    Ok(path.to_path_buf())
}

/// Validates a source file or directory for torrent creation and computes its total size & file count.
pub fn validate_create_torrent_source(
    path: &Path,
) -> Result<(PathBuf, String, bool, usize, u64), String> {
    if path.as_os_str().is_empty() {
        return Err("Source file or folder path cannot be empty.".to_string());
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("Source path cannot contain '..' traversal segments.".to_string());
    }
    if !path.exists() {
        return Err("Selected file or folder does not exist.".to_string());
    }

    let raw_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Unable to determine name of selected file or folder.".to_string())?;
    let safe_name = sanitize_filename(raw_name)?;

    if path.is_file() {
        let meta = std::fs::metadata(path)
            .map_err(|err| format!("Failed to read file metadata: {err}"))?;
        if meta.len() == 0 {
            return Err("Cannot create a torrent from an empty (0-byte) file.".to_string());
        }
        return Ok((path.to_path_buf(), safe_name, false, 1, meta.len()));
    }

    if path.is_dir() {
        let mut file_count = 0usize;
        let mut total_size = 0u64;
        let mut stack = vec![path.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let entries = std::fs::read_dir(&dir)
                .map_err(|err| format!("Failed to read folder '{}': {err}", dir.display()))?;
            for entry in entries {
                let entry =
                    entry.map_err(|err| format!("Failed to inspect folder entry: {err}"))?;
                let entry_path = entry.path();
                let ftype = entry
                    .file_type()
                    .map_err(|err| format!("Failed to inspect entry type: {err}"))?;
                if ftype.is_dir() {
                    stack.push(entry_path);
                } else if ftype.is_file() {
                    let meta = entry
                        .metadata()
                        .map_err(|err| format!("Failed to read file size: {err}"))?;
                    file_count += 1;
                    total_size = total_size
                        .checked_add(meta.len())
                        .ok_or_else(|| "Folder total size overflows u64.".to_string())?;
                }
            }
        }
        if file_count == 0 {
            return Err("Selected folder contains no files.".to_string());
        }
        if total_size == 0 {
            return Err("Selected folder contains only empty (0-byte) files.".to_string());
        }
        return Ok((path.to_path_buf(), safe_name, true, file_count, total_size));
    }

    Err("Selected path is neither a regular file nor a folder.".to_string())
}

pub fn recommend_piece_length(total_size_bytes: u64) -> u32 {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * 1024;
    if total_size_bytes < 16 * MB {
        (16 * KB) as u32
    } else if total_size_bytes < 64 * MB {
        (64 * KB) as u32
    } else if total_size_bytes < 256 * MB {
        (256 * KB) as u32
    } else if total_size_bytes < 512 * MB {
        (512 * KB) as u32
    } else if total_size_bytes < 1024 * MB {
        MB as u32
    } else {
        (2 * MB) as u32
    }
}

pub fn validate_piece_length(requested: Option<u32>, total_size_bytes: u64) -> Result<u32, String> {
    let val = requested.unwrap_or_else(|| recommend_piece_length(total_size_bytes));
    if !val.is_power_of_two() || !(16 * 1024..=16 * 1024 * 1024).contains(&val) {
        return Err("Piece size must be a power of 2 between 16 KB and 16 MB.".to_string());
    }
    Ok(val)
}

pub fn validate_tracker_urls(raw_trackers: &[String]) -> Result<Vec<String>, String> {
    let mut cleaned = Vec::new();
    for raw in raw_trackers {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(format!(
                "Invalid tracker URL '{trimmed}': contains whitespace or control characters."
            ));
        }
        let lower = trimmed.to_ascii_lowercase();
        let rest = if let Some(r) = lower.strip_prefix("http://") {
            r
        } else if let Some(r) = lower.strip_prefix("https://") {
            r
        } else if let Some(r) = lower.strip_prefix("udp://") {
            r
        } else if let Some(r) = lower.strip_prefix("ws://") {
            r
        } else if let Some(r) = lower.strip_prefix("wss://") {
            r
        } else {
            return Err(format!(
                "Invalid tracker URL '{trimmed}': must use http://, https://, udp://, ws://, or wss://."
            ));
        };
        let host = rest.split('/').next().unwrap_or("");
        if host.is_empty() {
            return Err(format!("Invalid tracker URL '{trimmed}': missing host."));
        }
        let normalized = trimmed.to_string();
        if !cleaned.contains(&normalized) {
            cleaned.push(normalized);
        }
    }
    Ok(cleaned)
}

pub fn validate_save_torrent_path(path: &Path) -> Result<PathBuf, String> {
    if path.as_os_str().is_empty() {
        return Err("Save file path cannot be empty.".to_string());
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("Save file path cannot contain '..' traversal segments.".to_string());
    }
    let mut final_path = path.to_path_buf();
    let is_torrent_ext = final_path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("torrent"))
        .unwrap_or(false);
    if !is_torrent_ext {
        let file_name = final_path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| "Invalid save filename.".to_string())?;
        final_path.set_file_name(format!("{file_name}.torrent"));
    }
    if let Some(parent) = final_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|err| format!("Failed to prepare save directory: {err}"))?;
        }
    }
    Ok(final_path)
}
