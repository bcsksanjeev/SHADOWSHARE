use serde::Serialize;

use super::logging::ConnectionLifecycleLog;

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
    PendingApproval,
    Connected,
    Rejected,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum PeerDiscoverySource {
    LanMdns,
    InternetDht,
    Manual,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum InternetReachability {
    Unknown,
    Public,
    BehindNat,
    RestrictiveNat,
}

/// Explicit Direct-Only connection pipeline states (never displays a relayed connection as active).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum DirectConnectionStage {
    DiscoveringPeer,
    CheckingReachability,
    AttemptingDirectConnection,
    CoordinatingNatTraversal,
    EstablishingDirectConnection,
    WaitingForPeerApproval,
    ConnectedDirectly,
    DirectConnectionFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum InfrastructureStatus {
    Configured,
    Connecting,
    Connected,
    Failed,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InfrastructurePeerStatus {
    pub address: String,
    pub peer_id: String,
    pub status: InfrastructureStatus,
    pub signaling_ready: bool,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InternetConnectivitySnapshot {
    pub enabled: bool,
    pub stage: DirectConnectionStage,
    pub reachability: InternetReachability,
    pub reachability_confidence: usize,
    pub autonat_diagnostics: Option<String>,
    pub public_addresses: Vec<String>,
    pub shareable_peer_addresses: Vec<String>,
    pub dht_status: String,
    pub nat_traversal_summary: String,
    pub configured_bootstrap_addrs: Vec<String>,
    pub bootstrap_peers: Vec<InfrastructurePeerStatus>,
    pub last_lookup_error: Option<String>,
}

impl Default for InternetConnectivitySnapshot {
    fn default() -> Self {
        Self {
            enabled: false,
            stage: DirectConnectionStage::DiscoveringPeer,
            reachability: InternetReachability::Unknown,
            reachability_confidence: 0,
            autonat_diagnostics: None,
            public_addresses: Vec::new(),
            shareable_peer_addresses: Vec::new(),
            dht_status: "Inactive".to_string(),
            nat_traversal_summary: "Idle".to_string(),
            configured_bootstrap_addrs: Vec::new(),
            bootstrap_peers: Vec::new(),
            last_lookup_error: None,
        }
    }
}

/// Real peer record discovered via LAN mDNS or Internet discovery (DHT / manual lookup).
/// Exposes ONLY direct peer endpoints in `addresses`; signaling hints for DCUtR live strictly
/// inside internal Swarm state and are never exposed as application routes.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredPeerInfo {
    pub peer_id: String,
    pub addresses: Vec<String>,
    pub first_discovered_at_ms: u64,
    pub last_discovered_at_ms: u64,
    pub is_connected: bool,
    pub discovery_source: PeerDiscoverySource,
    pub nat_signaling_available: bool,
    pub expires_at_ms: Option<u64>,
}

/// Approved and Noise-authenticated DIRECT TCP connection record for a remote peer.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ConnectedPeerInfo {
    pub peer_id: String,
    pub address: String,
    pub connection_ids: Vec<String>,
    pub connected_at_ms: u64,
    pub duration_seconds: u64,
    pub state: PeerConnectionState,
    pub stage: DirectConnectionStage,
    pub established_via_nat_punch: bool,
    pub nat_diagnostics: Option<String>,
}

/// Tracks the lifecycle state of a peer connection attempt or closure.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PeerConnectionAttemptInfo {
    pub peer_id: String,
    pub address: Option<String>,
    pub state: PeerConnectionState,
    pub stage: DirectConnectionStage,
    pub last_error: Option<String>,
    pub updated_at_ms: u64,
}

/// Incoming Noise-authenticated connection awaiting explicit user Accept/Reject.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PendingConnectionRequest {
    pub request_id: String,
    pub peer_id: String,
    pub connection_id: String,
    pub remote_address: String,
    pub authentication_status: String,
    pub received_at_ms: u64,
    pub expires_at_ms: u64,
    pub remaining_seconds: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredPeersSnapshot {
    pub local_peer_id: Option<String>,
    pub discovery_state: DiscoveryState,
    pub discovery_generation: u64,
    pub status_version: u64,
    pub discovered_peers: Vec<DiscoveredPeerInfo>,
    pub discovery_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ConnectedPeersSnapshot {
    pub local_peer_id: Option<String>,
    pub connected_peers: Vec<ConnectedPeerInfo>,
    pub connection_states: Vec<PeerConnectionAttemptInfo>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PendingRequestsSnapshot {
    pub local_peer_id: Option<String>,
    pub pending_requests: Vec<PendingConnectionRequest>,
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
    pub discovery_generation: u64,
    pub status_version: u64,
    pub discovery_error: Option<String>,
    pub discovered_peers: Vec<DiscoveredPeerInfo>,
    pub connected_peers: usize,
    pub connected_peer_details: Vec<ConnectedPeerInfo>,
    pub peer_connection_states: Vec<PeerConnectionAttemptInfo>,
    pub pending_connection_requests: Vec<PendingConnectionRequest>,
    pub recent_lifecycle_events: Vec<ConnectionLifecycleLog>,
    pub transport: String,
    pub security: String,
    pub multiplexer: String,
    pub identify_status: String,
    pub ping_status: String,
    pub uptime_seconds: Option<u64>,
    pub last_error: Option<String>,
    pub internet_status: InternetConnectivitySnapshot,
}
