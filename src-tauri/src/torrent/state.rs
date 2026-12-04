use serde::{Deserialize, Serialize};

use crate::torrent::nat::PortMappingRecord;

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
    FindingPeers,
    ConnectingToPeers,
    Downloading,
    WaitingForAvailablePieces,
    NoSeedersFound,
    Stalled,
    Verifying,
    ReadyToShare,
    Seeding,
    Completed,
    Paused,
    Error,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerFailureBreakdown {
    pub connection_timeout: u32,
    pub connection_refused: u32,
    pub handshake_or_disconnect: u32,
    pub invalid_or_unreachable: u32,
    pub nat_or_firewall: u32,
    pub total_attempts: u32,
    pub total_errors: u32,
    pub last_probe_summary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentDiagnostics {
    pub status_reason: Option<String>,
    pub dht_status: String,
    pub dht_routing_table_size: usize,
    pub tracker_status: String,
    pub tracker_count: usize,
    pub trackers: Vec<String>,
    pub discovered_peers: u32,
    pub queued_peers: u32,
    pub connecting_peers: u32,
    pub connected_peers: u32,
    pub live_tcp_peers: u32,
    pub live_utp_peers: u32,
    pub seeder_peers: u32,
    pub connected_downloaders: u32,
    pub failed_peers: u32,
    pub not_needed_peers: u32,
    pub downloaded_pieces: u64,
    pub fetched_bytes: u64,
    pub last_piece_at_ms: Option<u64>,
    pub seconds_since_last_progress: Option<u64>,
    pub seeding_duration_seconds: Option<u64>,
    pub listen_addr: Option<String>,
    pub failure_breakdown: PeerFailureBreakdown,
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
    pub diagnostics: TorrentDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NatConnectivityDiagnostics {
    pub overall_status: String,
    pub statuses: Vec<String>,
    pub reachability_status: String,
    pub tcp_status: String,
    pub udp_status: String,
    pub port_mapping_status: String,
    pub port_mapping_protocol: Option<String>,
    pub cgnat_suspected: bool,
    pub restricted_nat_detected: bool,
    pub ipv6_available: bool,
    pub ipv6_global_address: Option<String>,
    pub tcp_listen_port: Option<u16>,
    pub udp_listen_port: Option<u16>,
    pub dht_status: String,
    pub dht_nodes: usize,
    pub external_ip: Option<String>,
    pub active_mappings: Vec<PortMappingRecord>,
    pub last_checked_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentEngineSnapshot {
    pub session_active: bool,
    pub default_download_dir: String,
    pub persistence_dir: String,
    pub dht_enabled: bool,
    pub utp_enabled: bool,
    pub seeding_enabled: bool,
    pub upload_limit_bps: Option<u64>,
    pub session_error: Option<String>,
    pub nat_diagnostics: NatConnectivityDiagnostics,
    pub torrents: Vec<TorrentRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTorrentSourcePreview {
    pub source_path: String,
    pub name: String,
    pub is_directory: bool,
    pub file_count: usize,
    pub total_size_bytes: u64,
    pub recommended_piece_length_bytes: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreatedTorrentInfo {
    pub info_hash: String,
    pub name: String,
    pub source_path: String,
    pub output_folder: String,
    pub total_size_bytes: u64,
    pub file_count: usize,
    pub piece_length_bytes: u32,
    pub trackers: Vec<String>,
    pub magnet_uri: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalPeerInfo {
    pub peer_label: String,
    pub state: String,
    pub connection_type: Option<String>,
    pub client_name: Option<String>,
    pub country: Option<String>,
    pub downloaded_bytes: u64,
    pub uploaded_bytes: u64,
    pub download_speed_bps: u64,
    pub upload_speed_bps: u64,
    pub verified_pieces: u32,
    pub connection_attempts: u32,
    pub errors: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualPeerInfo {
    pub peer_addr: String,
    pub probe_status: String,
    pub connected: bool,
    pub added_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentPeersSnapshot {
    pub torrent_id: usize,
    pub torrent_name: String,
    pub connected_peers: u32,
    pub discovered_peers: u32,
    pub connecting_peers: u32,
    pub failed_peers: u32,
    pub connected_seeders: u32,
    pub connected_downloaders: u32,
    pub live_tcp_peers: u32,
    pub live_utp_peers: u32,
    pub download_speed_bps: u64,
    pub upload_speed_bps: u64,
    pub peers: Vec<GlobalPeerInfo>,
    pub manual_peers: Vec<ManualPeerInfo>,
}
