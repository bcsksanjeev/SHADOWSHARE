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

    let magnet = Magnet::parse(trimmed)
        .map_err(|err| format!("Invalid magnet URI: {err}"))?;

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

    let meta = torrent_from_bytes(bytes)
        .map_err(|err| format!("Invalid .torrent metadata: {err}"))?;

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
    if path
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return Err("Destination folder cannot contain '..' traversal segments.".to_string());
    }
    if path.exists() && !path.is_dir() {
        return Err("Selected destination path is a file, not a directory.".to_string());
    }
    std::fs::create_dir_all(path)
        .map_err(|err| format!("Failed to prepare destination directory: {err}"))?;
    Ok(path.to_path_buf())
}
