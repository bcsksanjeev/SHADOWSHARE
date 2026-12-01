use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum NodeLifecycleState {
    Stopped,
    Running,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ListenMode {
    Loopback,
    LocalNetwork,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum DiscoveryState {
    Inactive,
    Active,
    Error,
}

/// Real peer record discovered via mDNS on the local network.
/// A discovered peer is NOT automatically a connected peer.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredPeerInfo {
    pub peer_id: String,
    pub addresses: Vec<String>,
    pub first_discovered_at_ms: u64,
    pub last_discovered_at_ms: u64,
    pub is_connected: bool,
}

/// Snapshot returned by `get_discovered_peers`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredPeersSnapshot {
    pub local_peer_id: Option<String>,
    pub discovery_state: DiscoveryState,
    pub discovered_peers: Vec<DiscoveredPeerInfo>,
    pub discovery_error: Option<String>,
}

/// Real-time status of the local libp2p node returned over Tauri IPC.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NetworkNodeStatus {
    pub state: NodeLifecycleState,
    pub listen_mode: Option<ListenMode>,
    pub local_peer_id: Option<String>,
    pub listening_addresses: Vec<String>,
    pub is_listening: bool,
    pub discovery_state: DiscoveryState,
    pub discovery_error: Option<String>,
    pub discovered_peers: Vec<DiscoveredPeerInfo>,
    pub connected_peers: usize,
    pub transport: String,
    pub security: String,
    pub multiplexer: String,
    pub identify_status: String,
    pub ping_status: String,
    pub uptime_seconds: Option<u64>,
    pub last_error: Option<String>,
}
