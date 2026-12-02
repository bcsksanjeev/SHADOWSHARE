use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TorrentFileEntry {
    pub index: usize,
    pub relative_path: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TorrentMetadataPreview {
    pub source_kind: String,
    pub name: String,
    pub info_hash: String,
    pub total_size_bytes: u64,
    pub piece_length_bytes: Option<u64>,
    pub files: Vec<TorrentFileEntry>,
    pub trackers: Vec<String>,
    pub metadata_resolved: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TorrentStatusKind {
    Initializing,
    ResolvingMetadata,
    Downloading,
    Verifying,
    Seeding,
    Completed,
    Paused,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentRecord {
    pub id: usize,
    pub info_hash: String,
    pub name: String,
    pub output_folder: String,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub uploaded_bytes: u64,
    pub progress_percent: f64,
    pub download_speed_bps: u64,
    pub upload_speed_bps: u64,
    pub eta_seconds: Option<u64>,
    pub connected_peers: u32,
    pub seen_peers: u32,
    pub status: TorrentStatusKind,
    pub verification_label: String,
    pub is_seeding: bool,
    pub files: Vec<TorrentFileEntry>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentEngineSnapshot {
    pub session_active: bool,
    pub default_download_dir: String,
    pub persistence_dir: String,
    pub dht_enabled: bool,
    pub seeding_enabled: bool,
    pub session_error: Option<String>,
    pub torrents: Vec<TorrentRecord>,
}
