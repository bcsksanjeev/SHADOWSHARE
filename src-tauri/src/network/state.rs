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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum PeerConnectionState {
    Disconnected,
    Connecting,
    Connected,
    Failed,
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

/// Authenticated libp2p connection record for a remote peer.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ConnectedPeerInfo {
    pub peer_id: String,
    pub address: String,
    pub connection_ids: Vec<String>,
    pub connected_at_ms: u64,
    pub duration_seconds: u64,
    pub state: PeerConnectionState,
}

/// Tracks the lifecycle state of a peer connection attempt (Connecting / Connected / Disconnected / Failed).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PeerConnectionAttemptInfo {
    pub peer_id: String,
    pub address: Option<String>,
    pub state: PeerConnectionState,
    pub last_error: Option<String>,
    pub updated_at_ms: u64,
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

/// Snapshot returned by `get_connected_peers`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ConnectedPeersSnapshot {
    pub local_peer_id: Option<String>,
    pub connected_peers: Vec<ConnectedPeerInfo>,
    pub connection_states: Vec<PeerConnectionAttemptInfo>,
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
    pub connected_peer_details: Vec<ConnectedPeerInfo>,
    pub peer_connection_states: Vec<PeerConnectionAttemptInfo>,
    pub transport: String,
    pub security: String,
    pub multiplexer: String,
    pub identify_status: String,
    pub ping_status: String,
    pub uptime_seconds: Option<u64>,
    pub last_error: Option<String>,
}
