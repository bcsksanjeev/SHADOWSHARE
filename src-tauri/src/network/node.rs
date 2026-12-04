use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{
    Arc, Mutex as StdMutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use futures::StreamExt;
#[cfg(test)]
use libp2p::ping;
use libp2p::{
    Multiaddr, PeerId, StreamProtocol, Swarm, SwarmBuilder, autonat,
    core::{ConnectedPoint, multiaddr::Protocol},
    dcutr, identify, kad, noise, relay,
    request_response::{self, OutboundRequestId, ResponseChannel},
    swarm::{
        ConnectionId, SwarmEvent,
        dial_opts::{DialOpts, PeerCondition},
    },
    tcp, yamux,
};
use libp2p_identity::Keypair;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::identity::manager::IdentityService;
use crate::identity::storage::SecretStore;
use crate::messaging::{
    registry::MessagingRegistry,
    state::{
        ContactStatus, GlobalOnlinePeerInfo, GlobalPeerPresenceStatus, GlobalPresenceSnapshot,
        MessagingSnapshot,
    },
    store::MessageStore,
};
use crate::transfer::{
    protocol::{read_stream_header, receive_file_from_stream, send_file_over_stream},
    security::{infer_file_type_label, resolve_safe_destination, sanitize_filename},
    state::{
        LocalFileInfo, PendingIncomingTransfer, TransferDirection, TransferRecord, TransferStatus,
        TransfersSnapshot, VerificationStatus,
    },
    store::TransferHistoryStore,
    stream_behaviour::FileStreamEvent,
};

use super::behaviour::{
    ApprovalRequest, ApprovalResponse, DirectMessageAck, DirectMessageWire,
    GLOBAL_PRESENCE_PROTOCOL, MDNS_QUERY_INTERVAL, MDNS_RECORD_TTL, PeerControlAck,
    PeerControlMessage, PresenceAck, PresenceWire, ShadowBehaviour, ShadowBehaviourEvent,
};
use super::error::NetworkError;
use super::events::{
    PendingInboundRecord, RuntimeTelemetry, current_epoch_ms, format_dial_error,
    verify_expected_peer_id,
};
use super::internet::{
    GLOBAL_PRESENCE_TTL_SECS, INTERNET_PEER_DISCOVERY_TTL_SECS, INTERNET_PRESENCE_TTL_SECS,
    PeerLookupTarget, PresenceDirectory, PresenceStatus, SHADOWSHARE_KAD_PROTOCOL,
    ensure_peer_p2p_suffix, is_public_multiaddr, is_relayed_multiaddr, kad_record_key_for_peer,
    parse_infrastructure_multiaddr, parse_peer_lookup_target, peer_id_from_kad_key,
    sign_peer_presence, sign_presence_envelope, strip_trailing_p2p, verify_peer_presence,
};
use super::logging::ConnectionLifecycleLog;
use super::mdns_discovery::ShadowMdnsEvent;
use super::state::{
    ConnectedPeersSnapshot, DirectConnectionStage, DiscoveredPeersSnapshot, DiscoveryState,
    InfrastructureStatus, ListenMode, NetworkNodeStatus, NodeLifecycleState, PeerConnectionState,
    PeerDiscoverySource, PendingRequestsSnapshot,
};

pub const DEFAULT_LOOPBACK_LISTEN_ADDR: &str = "/ip4/127.0.0.1/tcp/0";
pub const DEFAULT_LAN_LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";
pub const DEFAULT_APPROVAL_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_TRANSFER_CONSENT_TIMEOUT: Duration = Duration::from_secs(60);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const DIRECT_DIAL_FALLBACK_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_DCUTR_PUNCH_TIMEOUT: Duration = Duration::from_secs(15);
const DHT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(12);
const PRESENCE_REPUBLISH_INTERVAL: Duration = Duration::from_secs(30);
const DIRECTORY_SYNC_INTERVAL: Duration = Duration::from_secs(12);

fn next_discovery_generation(current: u64) -> u64 {
    current.saturating_add(1).max(current_epoch_ms())
}

fn parse_env_infra_peers(var_name: &str) -> Vec<(PeerId, Multiaddr)> {
    let Ok(raw) = std::env::var(var_name) else {
        return Vec::new();
    };
    let mut parsed = Vec::new();
    for token in raw.split(|c: char| c == ',' || c == '\n' || c == '\r' || c == ';') {
        let trimmed = token.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(entry) = parse_infrastructure_multiaddr(trimmed) {
            if !parsed.contains(&entry) {
                parsed.push(entry);
            }
        }
    }
    parsed
}

enum SwarmCommand {
    DialPeer {
        peer_id: PeerId,
        direct_addresses: Vec<Multiaddr>,
        signaling_addresses: Vec<Multiaddr>,
        require_connection_approval: bool,
        reply: oneshot::Sender<Result<(), String>>,
    },
    SyncGlobalPresence {
        reply: oneshot::Sender<Result<(), String>>,
    },
    PublishOfflineNow {
        reply: oneshot::Sender<()>,
    },
    PromoteDirectMessagingPeer {
        peer_id: PeerId,
        reply: oneshot::Sender<bool>,
    },
    AcceptRequest {
        request_id: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    RejectRequest {
        request_id: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    DisconnectPeer {
        peer_id: PeerId,
        reply: oneshot::Sender<Result<(), String>>,
    },
    SetDiscovery {
        enabled: bool,
        generation: u64,
        reply: oneshot::Sender<Result<(), String>>,
    },
    SetInternetConnectivity {
        enabled: bool,
        reply: oneshot::Sender<Result<(), String>>,
    },
    UpdateBootstrapConfig {
        bootstrap_peers: Vec<(PeerId, Multiaddr)>,
        reply: oneshot::Sender<Result<(), String>>,
    },
    LookupPeer {
        peer_id: PeerId,
        reply: oneshot::Sender<Result<(), String>>,
    },
    RefreshInternetConnectivity {
        reply: oneshot::Sender<Result<(), String>>,
    },
    SendPeerControl {
        peer_id: PeerId,
        message: PeerControlMessage,
        reply: oneshot::Sender<Result<(), String>>,
    },
    SendDirectMessage {
        peer_id: PeerId,
        message: DirectMessageWire,
        reply: oneshot::Sender<Result<(), String>>,
    },
    #[cfg(test)]
    InjectPunchCandidateForTest { reply: oneshot::Sender<()> },
}

#[derive(Debug)]
enum DialPhase {
    DirectFirst {
        signaling_addrs: Vec<Multiaddr>,
        direct_deadline: Option<Instant>,
    },
    SignalingForDcutr {
        dcutr_deadline: Instant,
    },
}

struct PendingDialAttempt {
    current_dial_id: ConnectionId,
    require_connection_approval: bool,
    phase: DialPhase,
    reply: oneshot::Sender<Result<(), String>>,
}

struct PendingPostDcutrApproval {
    direct_conn_id: ConnectionId,
    direct_addr: String,
    require_connection_approval: bool,
    started_at: Instant,
    reply: Option<oneshot::Sender<Result<(), String>>>,
}

struct PendingInboundChannel {
    peer_id: PeerId,
    connection_id: ConnectionId,
    remote_address: String,
    channel: ResponseChannel<ApprovalResponse>,
    expires_at: Instant,
    expires_at_ms: u64,
}

struct PendingOutboundApproval {
    peer_id: PeerId,
    connection_id: ConnectionId,
    remote_address: String,
    reply: oneshot::Sender<Result<(), String>>,
}

#[derive(Clone)]
struct PendingIncomingOfferState {
    transfer_id: String,
    peer_id: String,
    file_name: String,
    file_size: u64,
    file_type: String,
    received_at_ms: u64,
    expires_at_ms: u64,
    expires_at: Instant,
}

#[derive(Clone)]
struct ApprovedInboundSlot {
    peer_id: String,
    expected_size: u64,
    temp_path: PathBuf,
    final_path: PathBuf,
    cancel_flag: Arc<AtomicBool>,
}

#[derive(Clone)]
struct OutboundSourceSlot {
    peer_id: String,
    file_path: PathBuf,
    file_size: u64,
    cancel_flag: Arc<AtomicBool>,
}

pub struct TransferRegistry {
    records: BTreeMap<String, TransferRecord>,
    pending_incoming: BTreeMap<String, PendingIncomingOfferState>,
    approved_inbound: BTreeMap<String, ApprovedInboundSlot>,
    outbound_sources: BTreeMap<String, OutboundSourceSlot>,
    cancel_flags: BTreeMap<String, Arc<AtomicBool>>,
    download_dir: PathBuf,
    history_store: Option<Arc<TransferHistoryStore>>,
    history_status: String,
    next_transfer_seq: u64,
}

impl Default for TransferRegistry {
    fn default() -> Self {
        let download_dir = std::env::temp_dir().join("shadowshare-downloads");
        let _ = std::fs::create_dir_all(&download_dir);
        Self {
            records: BTreeMap::new(),
            pending_incoming: BTreeMap::new(),
            approved_inbound: BTreeMap::new(),
            outbound_sources: BTreeMap::new(),
            cancel_flags: BTreeMap::new(),
            download_dir,
            history_store: None,
            history_status: "In-memory session store".to_string(),
            next_transfer_seq: 1,
        }
    }
}

impl TransferRegistry {
    fn persist(&self, record: &TransferRecord) {
        if let Some(store) = &self.history_store {
            let _ = store.upsert_record(record);
        }
    }

    fn set_terminal_status(
        &mut self,
        transfer_id: &str,
        status: TransferStatus,
        verification: VerificationStatus,
        sha256: Option<String>,
        destination_path: Option<String>,
        error_reason: Option<String>,
    ) -> Option<TransferRecord> {
        self.pending_incoming.remove(transfer_id);
        self.approved_inbound.remove(transfer_id);
        self.outbound_sources.remove(transfer_id);
        self.cancel_flags.remove(transfer_id);

        if let Some(rec) = self.records.get_mut(transfer_id) {
            rec.status = status;
            rec.verification_status = verification;
            if sha256.is_some() {
                rec.sha256 = sha256;
            }
            if destination_path.is_some() {
                rec.destination_path = destination_path;
            }
            rec.error_reason = error_reason;
            rec.speed_bytes_per_sec = 0;
            rec.eta_seconds = None;
            rec.completed_at_ms = Some(current_epoch_ms());
            let cloned = rec.clone();
            self.persist(&cloned);
            return Some(cloned);
        }
        None
    }

    fn update_progress(&mut self, transfer_id: &str, bytes: u64, speed: u64) {
        if let Some(rec) = self.records.get_mut(transfer_id) {
            rec.bytes_transferred = bytes;
            rec.speed_bytes_per_sec = speed;
            rec.eta_seconds = if speed > 0 && rec.file_size > bytes {
                Some((rec.file_size - bytes) / speed)
            } else {
                None
            };
        }
    }
}

struct NetworkInner {
    state: NodeLifecycleState,
    listen_mode: Option<ListenMode>,
    discovery_state: DiscoveryState,
    discovery_generation: u64,
    local_peer_id: Option<String>,
    telemetry: Arc<StdMutex<RuntimeTelemetry>>,
    transfers: Arc<StdMutex<TransferRegistry>>,
    messaging: Arc<StdMutex<MessagingRegistry>>,
    started_at: Option<Instant>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    command_tx: Option<mpsc::Sender<SwarmCommand>>,
    task_handle: Option<JoinHandle<()>>,
    last_error: Option<String>,
    discovery_error: Option<String>,
    approval_timeout: Duration,
    idle_connection_timeout: Duration,
    mdns_ttl: Duration,
    mdns_query_interval: Duration,
    transfer_consent_timeout: Duration,
    // Stage 2.6 Internet P2P config (direct P2P + optional signaling-only DCUtR helpers)
    internet_enabled: bool,
    configured_bootstrap_peers: Vec<(PeerId, Multiaddr)>,
    bootstrap_config_path: Option<PathBuf>,
    auto_presence_error: Option<String>,
    autonat_only_global_ips: bool,
    autonat_boot_delay: Duration,
    dcutr_punch_timeout: Duration,
    #[cfg(test)]
    simulate_symmetric_nat: bool,
}

impl Default for NetworkInner {
    fn default() -> Self {
        let mut configured_bootstrap_peers = parse_env_infra_peers("SHADOWSHARE_BOOTSTRAP_PEERS");
        for entry in parse_env_infra_peers("SHADOWSHARE_RELAY_PEERS") {
            if !configured_bootstrap_peers.contains(&entry) {
                configured_bootstrap_peers.push(entry);
            }
        }
        let telemetry = Arc::new(StdMutex::new(RuntimeTelemetry::default()));
        if let Ok(mut t) = telemetry.lock() {
            t.sync_configured_bootstrap(&configured_bootstrap_peers);
        }
        Self {
            state: NodeLifecycleState::Stopped,
            listen_mode: None,
            discovery_state: DiscoveryState::Inactive,
            discovery_generation: 0,
            local_peer_id: None,
            telemetry,
            transfers: Arc::new(StdMutex::new(TransferRegistry::default())),
            messaging: Arc::new(StdMutex::new(MessagingRegistry::default())),
            started_at: None,
            shutdown_tx: None,
            command_tx: None,
            task_handle: None,
            last_error: None,
            discovery_error: None,
            approval_timeout: DEFAULT_APPROVAL_TIMEOUT,
            idle_connection_timeout: DEFAULT_APPROVAL_TIMEOUT + Duration::from_secs(15),
            mdns_ttl: MDNS_RECORD_TTL,
            mdns_query_interval: MDNS_QUERY_INTERVAL,
            transfer_consent_timeout: DEFAULT_TRANSFER_CONSENT_TIMEOUT,
            internet_enabled: false,
            configured_bootstrap_peers,
            bootstrap_config_path: None,
            auto_presence_error: None,
            autonat_only_global_ips: true,
            autonat_boot_delay: Duration::from_secs(3),
            dcutr_punch_timeout: DEFAULT_DCUTR_PUNCH_TIMEOUT,
            #[cfg(test)]
            simulate_symmetric_nat: false,
        }
    }
}

impl Drop for NetworkInner {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.task_handle.take() {
            handle.abort();
        }
    }
}

/// Manages the lifecycle of the local libp2p Swarm node, mDNS discovery,
/// authenticated connection approval, and consent-based P2P file transfers.
#[derive(Clone, Default)]
pub struct NetworkManager {
    inner: Arc<Mutex<NetworkInner>>,
}

impl NetworkManager {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    pub fn with_timeouts(approval_timeout: Duration, idle_connection_timeout: Duration) -> Self {
        let mut inner = NetworkInner::default();
        inner.approval_timeout = approval_timeout;
        inner.idle_connection_timeout = idle_connection_timeout;
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    #[cfg(test)]
    pub fn with_stage25_timeouts(
        approval_timeout: Duration,
        idle_connection_timeout: Duration,
        mdns_ttl: Duration,
        transfer_consent_timeout: Duration,
        download_dir: PathBuf,
    ) -> Self {
        let _ = std::fs::create_dir_all(&download_dir);
        let mut inner = NetworkInner::default();
        inner.approval_timeout = approval_timeout;
        inner.idle_connection_timeout = idle_connection_timeout;
        inner.mdns_ttl = mdns_ttl;
        inner.mdns_query_interval = mdns_ttl / 2;
        inner.transfer_consent_timeout = transfer_consent_timeout;
        if let Ok(mut tr) = inner.transfers.lock() {
            tr.download_dir = download_dir;
            if let Ok(store) = TransferHistoryStore::open_in_memory() {
                tr.history_status = store.status_label().to_string();
                tr.history_store = Some(Arc::new(store));
            }
        }
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    #[cfg(test)]
    pub fn with_stage26_config(
        approval_timeout: Duration,
        idle_connection_timeout: Duration,
        download_dir: PathBuf,
        autonat_only_global_ips: bool,
        autonat_boot_delay: Duration,
    ) -> Self {
        let _ = std::fs::create_dir_all(&download_dir);
        let mut inner = NetworkInner::default();
        inner.approval_timeout = approval_timeout;
        inner.idle_connection_timeout = idle_connection_timeout;
        inner.autonat_only_global_ips = autonat_only_global_ips;
        inner.autonat_boot_delay = autonat_boot_delay;
        inner.configured_bootstrap_peers.clear();
        if let Ok(mut t) = inner.telemetry.lock() {
            t.sync_configured_bootstrap(&[]);
        }
        if let Ok(mut tr) = inner.transfers.lock() {
            tr.download_dir = download_dir;
            if let Ok(store) = TransferHistoryStore::open_in_memory() {
                tr.history_status = store.status_label().to_string();
                tr.history_store = Some(Arc::new(store));
            }
        }
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    #[cfg(test)]
    pub async fn set_dcutr_punch_timeout_for_test(&self, timeout: Duration) {
        let mut guard = self.inner.lock().await;
        guard.dcutr_punch_timeout = timeout;
    }

    #[cfg(test)]
    pub async fn set_simulate_symmetric_nat_for_test(&self, enabled: bool) {
        let mut guard = self.inner.lock().await;
        guard.simulate_symmetric_nat = enabled;
    }

    /// Configures real OS download directory and SQLite transfer history database path.
    pub async fn configure_storage(&self, download_dir: PathBuf, db_path: PathBuf) {
        let _ = std::fs::create_dir_all(&download_dir);
        let guard = self.inner.lock().await;
        if let Ok(mut tr) = guard.transfers.lock() {
            tr.download_dir = download_dir;
            match TransferHistoryStore::open(&db_path) {
                Ok(store) => {
                    tr.history_status = store.status_label().to_string();
                    if let Ok(existing) = store.list_records(100) {
                        for rec in existing {
                            tr.records.insert(rec.transfer_id.clone(), rec);
                        }
                    }
                    tr.history_store = Some(Arc::new(store));
                }
                Err(err) => {
                    tr.history_status = format!("SQLite unavailable: {err}");
                }
            }
        }
    }

    /// Configures SQLite persistence for private direct messages and contacts.
    pub async fn configure_messaging_storage(&self, db_path: PathBuf) {
        let guard = self.inner.lock().await;
        if let Ok(mut reg) = guard.messaging.lock() {
            match MessageStore::open(&db_path) {
                Ok(store) => {
                    if let Err(err) = reg.configure_store(Arc::new(store)) {
                        reg.storage_status = format!("SQLite initialization failed: {err}");
                    }
                }
                Err(err) => {
                    reg.storage_status = format!("SQLite unavailable: {err}");
                }
            }
        }
    }

    /// Configures persistent storage (`bootstrap_peers.json`) for configured Internet bootstrap helpers.
    pub async fn configure_bootstrap_storage(&self, config_path: PathBuf) {
        let mut loaded: Vec<(PeerId, Multiaddr)> = Vec::new();
        if let Ok(raw) = std::fs::read_to_string(&config_path) {
            if let Ok(entries) = serde_json::from_str::<Vec<String>>(&raw) {
                for token in entries {
                    if let Ok(entry) = parse_infrastructure_multiaddr(&token) {
                        if !loaded.contains(&entry) {
                            loaded.push(entry);
                        }
                    }
                }
            }
        }
        let mut guard = self.inner.lock().await;
        guard.bootstrap_config_path = Some(config_path);
        for entry in loaded {
            if !guard.configured_bootstrap_peers.contains(&entry) {
                guard.configured_bootstrap_peers.push(entry);
            }
        }
        let cfg_clone = guard.configured_bootstrap_peers.clone();
        if let Ok(mut t) = guard.telemetry.lock() {
            t.sync_configured_bootstrap(&cfg_clone);
        }
    }

    pub async fn start_with_identity<S: SecretStore>(
        &self,
        identity_service: &IdentityService<S>,
        listen_addr: &str,
    ) -> Result<NetworkNodeStatus, String> {
        self.start_with_mode(identity_service, listen_addr, ListenMode::Loopback, false)
            .await
    }

    /// Enables Local Network mode (`/ip4/0.0.0.0/tcp/0`) and mDNS discovery.
    /// If already running in LocalNetwork mode with mDNS paused, re-enables mDNS
    /// without restarting the Swarm or closing existing approved connections.
    pub async fn start_local_network_discovery<S: SecretStore>(
        &self,
        identity_service: &IdentityService<S>,
    ) -> Result<NetworkNodeStatus, String> {
        let toggle_cmd = {
            let mut guard = self.inner.lock().await;
            if guard.state == NodeLifecycleState::Running
                && guard.listen_mode == Some(ListenMode::LocalNetwork)
                && guard.task_handle.as_ref().is_some_and(|h| !h.is_finished())
            {
                if guard.discovery_state == DiscoveryState::Active {
                    return Ok(build_status_snapshot(&guard));
                }
                let next_gen = next_discovery_generation(guard.discovery_generation);
                guard.discovery_generation = next_gen;
                guard.command_tx.clone().map(|tx| (tx, next_gen))
            } else {
                None
            }
        };

        if let Some((cmd_tx, next_gen)) = toggle_cmd {
            let (reply_tx, reply_rx) = oneshot::channel();
            if cmd_tx
                .send(SwarmCommand::SetDiscovery {
                    enabled: true,
                    generation: next_gen,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                match tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await {
                    Ok(Ok(Ok(()))) => {
                        let mut guard = self.inner.lock().await;
                        guard.discovery_state = DiscoveryState::Active;
                        guard.discovery_error = None;
                        return Ok(build_status_snapshot(&guard));
                    }
                    Ok(Ok(Err(e))) => return Err(e),
                    _ => return Err("Timed out re-enabling mDNS discovery.".to_string()),
                }
            }
        }

        self.start_with_mode(
            identity_service,
            DEFAULT_LAN_LISTEN_ADDR,
            ListenMode::LocalNetwork,
            true,
        )
        .await
    }

    /// Stops mDNS advertising & discovery WITHOUT closing existing approved peer connections.
    /// Sends RFC 6762 goodbye (`TTL = 0`) + `PeerControlMessage::DiscoveryWithdrawn` with the
    /// active discovery generation, and clears local discovered state immediately.
    pub async fn stop_local_network_discovery(&self) -> Result<NetworkNodeStatus, String> {
        let (cmd_tx, withdrawn_gen) = {
            let mut guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Ok(build_status_snapshot(&guard));
            }
            let withdrawn_gen = guard.discovery_generation;
            let local_label = guard
                .local_peer_id
                .clone()
                .unwrap_or_else(|| "local".to_string());
            let was_active = guard.discovery_state != DiscoveryState::Inactive;
            guard.discovery_state = DiscoveryState::Inactive;
            guard.discovery_error = None;
            if let Ok(mut t) = guard.telemetry.lock() {
                if was_active || t.local_discovery_active || !t.discovered_peers.is_empty() {
                    t.set_local_discovery_stopped(
                        &local_label,
                        withdrawn_gen,
                        current_epoch_ms(),
                        "User stopped local network discovery",
                    );
                }
            }
            if !was_active {
                return Ok(build_status_snapshot(&guard));
            }
            (guard.command_tx.clone(), withdrawn_gen)
        };

        if let Some(tx) = cmd_tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(SwarmCommand::SetDiscovery {
                    enabled: false,
                    generation: withdrawn_gen,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await;
            }
        }

        let guard = self.inner.lock().await;
        Ok(build_status_snapshot(&guard))
    }

    async fn start_with_mode<S: SecretStore>(
        &self,
        identity_service: &IdentityService<S>,
        listen_addr: &str,
        mode: ListenMode,
        enable_mdns: bool,
    ) -> Result<NetworkNodeStatus, String> {
        let mut guard = self.inner.lock().await;

        if guard.state == NodeLifecycleState::Running {
            let still_running = guard
                .task_handle
                .as_ref()
                .is_some_and(|handle| !handle.is_finished());
            if still_running
                && guard.listen_mode == Some(mode)
                && (guard.discovery_state == DiscoveryState::Active) == enable_mdns
            {
                return Ok(build_status_snapshot(&guard));
            }
        }

        if guard.task_handle.is_some() {
            if let Some(peer) = &guard.local_peer_id {
                if let Ok(mut t) = guard.telemetry.lock() {
                    t.push_lifecycle_log(ConnectionLifecycleLog {
                        timestamp_ms: current_epoch_ms(),
                        local_peer_id: peer.clone(),
                        remote_peer_id: None,
                        connection_id: None,
                        remote_address: None,
                        discovery_generation: None,
                        event_type: "SwarmRestart".to_string(),
                        connection_state: "Restarting".to_string(),
                        request_id: None,
                        approval_deadline_ms: None,
                        reason: Some(format!("Switching node mode to {mode:?}")),
                        initiator: Some("local".to_string()),
                    });
                }
            }
        }

        cleanup_handles(&mut guard).await;

        let keypair = identity_service.load_keypair_for_runtime().map_err(|err| {
            let net_err = NetworkError::IdentityUnavailable(err);
            guard.state = NodeLifecycleState::Error;
            guard.listen_mode = None;
            guard.discovery_state = if enable_mdns {
                DiscoveryState::Error
            } else {
                DiscoveryState::Inactive
            };
            guard.last_error = Some(net_err.to_string());
            if enable_mdns {
                guard.discovery_error = Some(net_err.to_string());
            }
            net_err.to_string()
        })?;

        let local_peer_id = keypair.public().to_peer_id().to_string();
        let task_keypair = keypair.clone();
        let approval_timeout = guard.approval_timeout;
        let idle_timeout = guard.idle_connection_timeout;
        let mdns_ttl = guard.mdns_ttl;
        let mdns_query_interval = guard.mdns_query_interval;
        let transfer_consent_timeout = guard.transfer_consent_timeout;
        let internet_enabled_initial = guard.internet_enabled;
        let initial_bootstrap_peers = guard.configured_bootstrap_peers.clone();
        let autonat_only_global_ips = guard.autonat_only_global_ips;
        let autonat_boot_delay = guard.autonat_boot_delay;
        let dcutr_punch_timeout = guard.dcutr_punch_timeout;
        let discovery_gen = if enable_mdns {
            let next = next_discovery_generation(guard.discovery_generation);
            guard.discovery_generation = next;
            next
        } else {
            guard.discovery_generation
        };

        let parsed_addr: Multiaddr = listen_addr.parse().map_err(|err| {
            let net_err = NetworkError::InvalidListenAddress(format!("{err}"));
            guard.state = NodeLifecycleState::Error;
            guard.listen_mode = None;
            guard.last_error = Some(net_err.to_string());
            net_err.to_string()
        })?;

        let tcp_phase = SwarmBuilder::with_existing_identity(keypair)
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .map_err(|err| {
                let net_err = NetworkError::SwarmInitFailed(err.to_string());
                guard.state = NodeLifecycleState::Error;
                guard.last_error = Some(net_err.to_string());
                net_err.to_string()
            })?;

        let dns_phase = tcp_phase.with_dns().map_err(|err| {
            let net_err = NetworkError::SwarmInitFailed(err.to_string());
            guard.state = NodeLifecycleState::Error;
            guard.last_error = Some(net_err.to_string());
            net_err.to_string()
        })?;

        let relay_phase = dns_phase
            .with_relay_client(noise::Config::new, yamux::Config::default)
            .map_err(|err| {
                let net_err = NetworkError::SwarmInitFailed(err.to_string());
                guard.state = NodeLifecycleState::Error;
                guard.last_error = Some(net_err.to_string());
                net_err.to_string()
            })?;

        let mut swarm = relay_phase
            .with_behaviour(|key, relay_client| {
                ShadowBehaviour::new(
                    key.public(),
                    relay_client,
                    enable_mdns,
                    discovery_gen,
                    approval_timeout,
                    mdns_ttl,
                    mdns_query_interval,
                    autonat_only_global_ips,
                    autonat_boot_delay,
                )
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                    Box::new(std::io::Error::other(e))
                })
            })
            .map_err(|err| {
                let net_err = NetworkError::SwarmInitFailed(err.to_string());
                guard.state = NodeLifecycleState::Error;
                if enable_mdns {
                    guard.discovery_state = DiscoveryState::Error;
                    guard.discovery_error = Some(net_err.to_string());
                }
                guard.last_error = Some(net_err.to_string());
                net_err.to_string()
            })?
            .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(idle_timeout))
            .build();

        #[cfg(test)]
        if guard.simulate_symmetric_nat {
            swarm
                .behaviour_mut()
                .keepalive
                .set_simulate_symmetric_nat(true);
        }

        swarm.listen_on(parsed_addr).map_err(|err| {
            let net_err = NetworkError::BindFailed(err.to_string());
            guard.state = NodeLifecycleState::Error;
            if enable_mdns {
                guard.discovery_state = DiscoveryState::Error;
                guard.discovery_error = Some(net_err.to_string());
            }
            guard.last_error = Some(net_err.to_string());
            net_err.to_string()
        })?;

        let telemetry = Arc::new(StdMutex::new(RuntimeTelemetry::default()));
        if let Ok(mut t) = telemetry.lock() {
            t.sync_configured_bootstrap(&initial_bootstrap_peers);
            if enable_mdns {
                t.set_local_discovery_started(
                    &local_peer_id,
                    discovery_gen,
                    current_epoch_ms(),
                    "Local network node started with mDNS discovery enabled",
                );
            }
            if internet_enabled_initial {
                t.set_internet_connectivity_enabled(
                    &local_peer_id,
                    current_epoch_ms(),
                    "Internet-wide P2P connectivity enabled",
                );
            }
        }
        let task_telemetry = Arc::clone(&telemetry);
        let task_transfers = Arc::clone(&guard.transfers);
        let task_messaging = Arc::clone(&guard.messaging);
        let task_peer_id = local_peer_id.clone();

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let (command_tx, mut command_rx) = mpsc::channel::<SwarmCommand>(64);
        let (ready_tx, ready_rx) = oneshot::channel::<Result<String, String>>();
        let loop_cmd_tx = command_tx.clone();

        let task_handle = tokio::spawn(async move {
            run_swarm_loop(
                swarm,
                task_keypair,
                task_peer_id,
                task_telemetry,
                task_transfers,
                task_messaging,
                approval_timeout,
                mdns_ttl,
                mdns_query_interval,
                transfer_consent_timeout,
                internet_enabled_initial,
                initial_bootstrap_peers,
                autonat_only_global_ips,
                dcutr_punch_timeout,
                ready_tx,
                loop_cmd_tx,
                &mut shutdown_rx,
                &mut command_rx,
            )
            .await;
        });

        match tokio::time::timeout(STARTUP_TIMEOUT, ready_rx).await {
            Ok(Ok(Ok(_bound_addr))) => {
                guard.state = NodeLifecycleState::Running;
                guard.listen_mode = Some(mode);
                guard.discovery_state = if enable_mdns {
                    DiscoveryState::Active
                } else {
                    DiscoveryState::Inactive
                };
                guard.local_peer_id = Some(local_peer_id);
                guard.telemetry = telemetry;
                guard.started_at = Some(Instant::now());
                guard.shutdown_tx = Some(shutdown_tx);
                guard.command_tx = Some(command_tx);
                guard.task_handle = Some(task_handle);
                guard.last_error = None;
                guard.discovery_error = None;
                Ok(build_status_snapshot(&guard))
            }
            Ok(Ok(Err(bind_err))) => {
                let _ = shutdown_tx.send(());
                let _ = task_handle.await;
                let net_err = NetworkError::BindFailed(bind_err);
                guard.state = NodeLifecycleState::Error;
                guard.listen_mode = None;
                guard.discovery_state = if enable_mdns {
                    DiscoveryState::Error
                } else {
                    DiscoveryState::Inactive
                };
                guard.local_peer_id = Some(local_peer_id);
                guard.started_at = None;
                guard.last_error = Some(net_err.to_string());
                if enable_mdns {
                    guard.discovery_error = Some(net_err.to_string());
                }
                Err(net_err.to_string())
            }
            Ok(Err(_)) | Err(_) => {
                let _ = shutdown_tx.send(());
                task_handle.abort();
                let _ = task_handle.await;
                let msg = "Timed out waiting for TCP listener to bind.".to_string();
                guard.state = NodeLifecycleState::Error;
                guard.listen_mode = None;
                guard.discovery_state = if enable_mdns {
                    DiscoveryState::Error
                } else {
                    DiscoveryState::Inactive
                };
                guard.local_peer_id = Some(local_peer_id);
                guard.started_at = None;
                guard.last_error = Some(msg.clone());
                if enable_mdns {
                    guard.discovery_error = Some(msg.clone());
                }
                Err(msg)
            }
        }
    }

    /// Configures optional community/self-hosted bootstrap multiaddresses
    /// (must end with `/p2p/<PeerId>`) for DHT discovery, AutoNAT reachability, and
    /// ephemeral DCUtR NAT-traversal signaling. Updates a running Swarm live without restarting.
    pub async fn configure_bootstrap_peers(
        &self,
        bootstrap_addrs: Vec<String>,
    ) -> Result<NetworkNodeStatus, String> {
        let mut parsed_boot = Vec::new();
        for raw in bootstrap_addrs {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let entry = parse_infrastructure_multiaddr(trimmed)?;
            if !parsed_boot.contains(&entry) {
                parsed_boot.push(entry);
            }
        }

        let (cmd_tx, boot_cfg_path) = {
            let mut guard = self.inner.lock().await;
            guard.configured_bootstrap_peers = parsed_boot.clone();
            if let Ok(mut t) = guard.telemetry.lock() {
                t.sync_configured_bootstrap(&parsed_boot);
            }
            (
                if guard.state == NodeLifecycleState::Running {
                    guard.command_tx.clone()
                } else {
                    None
                },
                guard.bootstrap_config_path.clone(),
            )
        };

        if let Some(path) = boot_cfg_path {
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let as_strings: Vec<String> = parsed_boot.iter().map(|(_, a)| a.to_string()).collect();
            if let Ok(json) = serde_json::to_string_pretty(&as_strings) {
                let _ = std::fs::write(&path, json);
            }
        }

        if let Some(tx) = cmd_tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(SwarmCommand::UpdateBootstrapConfig {
                    bootstrap_peers: parsed_boot,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await;
            }
        }

        Ok(self.status().await)
    }

    /// Enables Internet-wide P2P connectivity (AutoNAT reachability, Kademlia DHT, DCUtR, Circuit Relay v2).
    /// Starts the node in LocalNetwork (`/ip4/0.0.0.0/tcp/0`) mode if not already running;
    /// if already running, enables internet connectivity live without breaking existing connections.
    pub async fn enable_internet_connectivity<S: SecretStore>(
        &self,
        identity_service: &IdentityService<S>,
    ) -> Result<NetworkNodeStatus, String> {
        let running_cmd = {
            let mut guard = self.inner.lock().await;
            guard.internet_enabled = true;
            if guard.state == NodeLifecycleState::Running
                && guard.task_handle.as_ref().is_some_and(|h| !h.is_finished())
            {
                guard.command_tx.clone()
            } else {
                None
            }
        };

        if let Some(tx) = running_cmd {
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(SwarmCommand::SetInternetConnectivity {
                enabled: true,
                reply: reply_tx,
            })
            .await
            .map_err(|_| NetworkError::NodeNotRunning.to_string())?;
            match tokio::time::timeout(STARTUP_TIMEOUT, reply_rx).await {
                Ok(Ok(Ok(()))) => return Ok(self.status().await),
                Ok(Ok(Err(e))) => return Err(e),
                _ => return Err("Timed out enabling internet connectivity.".to_string()),
            }
        }

        self.start_with_mode(
            identity_service,
            DEFAULT_LAN_LISTEN_ADDR,
            ListenMode::LocalNetwork,
            false,
        )
        .await
    }

    /// Automatically enables both Local Network discovery (mDNS) and Internet-wide Presence/P2P
    /// upon launching SHADOWSHARE so users become discoverable right away without manual steps.
    pub async fn start_auto_presence<S: SecretStore>(
        &self,
        identity_service: &IdentityService<S>,
    ) -> Result<NetworkNodeStatus, String> {
        {
            let mut guard = self.inner.lock().await;
            guard.internet_enabled = true;
            guard.auto_presence_error = None;
        }
        let lan_res = self.start_local_network_discovery(identity_service).await;
        if let Err(err) = lan_res {
            let mut guard = self.inner.lock().await;
            guard.auto_presence_error = Some(err.clone());
            return Err(err);
        }
        let inet_res = self.enable_internet_connectivity(identity_service).await;
        if let Err(err) = inet_res {
            let mut guard = self.inner.lock().await;
            guard.auto_presence_error = Some(err.clone());
            return Err(err);
        }
        inet_res
    }

    /// Disables Internet-wide connectivity (stops DHT advertising and relay circuit reservations)
    /// while leaving local mDNS discovery and active approved connections intact.
    pub async fn disable_internet_connectivity(&self) -> Result<NetworkNodeStatus, String> {
        let cmd_tx = {
            let mut guard = self.inner.lock().await;
            guard.internet_enabled = false;
            let local_label = guard
                .local_peer_id
                .clone()
                .unwrap_or_else(|| "local".to_string());
            if let Ok(mut t) = guard.telemetry.lock() {
                t.set_internet_connectivity_disabled(
                    &local_label,
                    current_epoch_ms(),
                    "User disabled internet-wide P2P connectivity",
                );
            }
            if guard.state == NodeLifecycleState::Running {
                guard.command_tx.clone()
            } else {
                None
            }
        };

        if let Some(tx) = cmd_tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(SwarmCommand::SetInternetConnectivity {
                    enabled: false,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await;
            }
        }

        Ok(self.status().await)
    }

    /// Resolves a shareable Peer ID (via Kademlia DHT signed presence) OR an explicit direct `/p2p/<PeerId>` multiaddr.
    pub async fn lookup_internet_peer(&self, target: &str) -> Result<NetworkNodeStatus, String> {
        let parsed = parse_peer_lookup_target(target)?;
        let (local_peer_id, command_tx, telemetry) = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            (
                guard.local_peer_id.clone(),
                guard
                    .command_tx
                    .clone()
                    .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?,
                Arc::clone(&guard.telemetry),
            )
        };

        let target_peer = match &parsed {
            PeerLookupTarget::PeerId(pid) => *pid,
            PeerLookupTarget::Multiaddr { peer_id, .. } => *peer_id,
        };
        if local_peer_id.as_deref() == Some(target_peer.to_string().as_str()) {
            return Err(NetworkError::SelfConnectionNotAllowed.to_string());
        }

        match parsed {
            PeerLookupTarget::Multiaddr { peer_id, addr } => {
                if let Ok(mut t) = telemetry.lock() {
                    if t.is_infrastructure_peer(&peer_id.to_string()) {
                        return Err(
                            "That address belongs to a configured bootstrap helper peer."
                                .to_string(),
                        );
                    }
                    let _ = t.record_internet_discovered_peer(
                        peer_id,
                        vec![addr],
                        Vec::new(),
                        PeerDiscoverySource::Manual,
                        local_peer_id.as_deref(),
                        Instant::now(),
                        current_epoch_ms(),
                        Duration::from_secs(INTERNET_PEER_DISCOVERY_TTL_SECS),
                    );
                }
                Ok(self.status().await)
            }
            PeerLookupTarget::PeerId(peer_id) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                command_tx
                    .send(SwarmCommand::LookupPeer {
                        peer_id,
                        reply: reply_tx,
                    })
                    .await
                    .map_err(|_| NetworkError::NodeNotRunning.to_string())?;

                match tokio::time::timeout(DHT_LOOKUP_TIMEOUT + Duration::from_secs(2), reply_rx)
                    .await
                {
                    Ok(Ok(Ok(()))) => Ok(self.status().await),
                    Ok(Ok(Err(err_msg))) => {
                        if let Ok(mut t) = telemetry.lock() {
                            let full_err = format!(
                                "{err_msg} If your peer has a public reachable IP, you can also paste their direct Shareable Peer Address."
                            );
                            t.last_lookup_error = Some(full_err.clone());
                            t.bump_status_version();
                            return Err(full_err);
                        }
                        Err(err_msg)
                    }
                    _ => Err(format!(
                        "Timed out looking up peer {peer_id} in Kademlia DHT."
                    )),
                }
            }
        }
    }

    pub async fn refresh_internet_connectivity(&self) -> Result<NetworkNodeStatus, String> {
        let cmd_tx = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            if !guard.internet_enabled {
                return Err("Enable Internet Connectivity first.".to_string());
            }
            guard.command_tx.clone()
        };

        if let Some(tx) = cmd_tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(SwarmCommand::RefreshInternetConnectivity { reply: reply_tx })
                .await
                .map_err(|_| NetworkError::NodeNotRunning.to_string())?;
            let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await;
        }
        Ok(self.status().await)
    }

    pub async fn connect_to_peer(&self, peer_id_str: &str) -> Result<NetworkNodeStatus, String> {
        let target_peer = PeerId::from_str(peer_id_str)
            .map_err(|e| NetworkError::InvalidPeerId(e.to_string()).to_string())?;

        let (command_tx, telemetry, direct_addresses, signaling_addresses, wait_timeout) = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            if guard.local_peer_id.as_deref() == Some(peer_id_str) {
                return Err(NetworkError::SelfConnectionNotAllowed.to_string());
            }
            let command_tx = guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?;

            let (direct_addrs, signaling_addrs) = {
                let mut t = guard
                    .telemetry
                    .lock()
                    .map_err(|_| "Telemetry lock poisoned.".to_string())?;

                if t.is_infrastructure_peer(peer_id_str) {
                    return Err(
                        "Cannot open peer file-sharing session directly to a bootstrap helper peer."
                            .to_string(),
                    );
                }
                if t.active_connections.contains_key(peer_id_str) {
                    return Err(NetworkError::DuplicateConnection(
                        "Peer is already connected.".to_string(),
                    )
                    .to_string());
                }
                if t.connection_states.get(peer_id_str).is_some_and(|s| {
                    matches!(
                        s.state,
                        PeerConnectionState::Connecting | PeerConnectionState::PendingApproval
                    )
                }) {
                    return Err(NetworkError::DuplicateConnection(
                        "Connection attempt already in progress for this peer.".to_string(),
                    )
                    .to_string());
                }

                let mut direct = Vec::new();
                if let Some(d) = t.discovered_peers.get(peer_id_str) {
                    for raw in &d.addresses {
                        if let Ok(addr) = raw.parse::<Multiaddr>() {
                            if !is_relayed_multiaddr(&addr) && !direct.contains(&addr) {
                                direct.push(addr);
                            }
                        }
                    }
                }

                let mut signaling = Vec::new();
                if let Some(hints) = t.peer_signaling_hints.get(peer_id_str) {
                    for raw in hints {
                        if let Ok(addr) = raw.parse::<Multiaddr>() {
                            if is_relayed_multiaddr(&addr) {
                                let clean = ensure_peer_p2p_suffix(&addr, target_peer);
                                if !signaling.contains(&clean) {
                                    signaling.push(clean);
                                }
                            }
                        }
                    }
                }

                if signaling.is_empty() && guard.internet_enabled {
                    for boot in t.bootstrap_peers.values() {
                        if boot.signaling_ready {
                            if let Ok(boot_ma) = boot.address.parse::<Multiaddr>() {
                                let synthesized = boot_ma
                                    .with(Protocol::P2pCircuit)
                                    .with(Protocol::P2p(target_peer));
                                if !signaling.contains(&synthesized) {
                                    signaling.push(synthesized);
                                }
                            }
                        }
                    }
                }

                if direct.is_empty() && signaling.is_empty() {
                    return Err(
                        NetworkError::PeerNotDiscovered(peer_id_str.to_string()).to_string()
                    );
                }

                if !direct.is_empty() {
                    let first_addr_label = Some(direct[0].to_string());
                    t.mark_connecting(peer_id_str, first_addr_label, current_epoch_ms());
                } else {
                    t.mark_coordinating_nat_traversal(peer_id_str, current_epoch_ms());
                }
                (direct, signaling)
            };

            (
                command_tx,
                Arc::clone(&guard.telemetry),
                direct_addrs,
                signaling_addrs,
                DIAL_TIMEOUT
                    + DIRECT_DIAL_FALLBACK_TIMEOUT
                    + guard.dcutr_punch_timeout
                    + guard.approval_timeout
                    + Duration::from_secs(6),
            )
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(SwarmCommand::DialPeer {
                peer_id: target_peer,
                direct_addresses,
                signaling_addresses,
                require_connection_approval: true,
                reply: reply_tx,
            })
            .await
            .map_err(|_| NetworkError::NodeNotRunning.to_string())?;

        match tokio::time::timeout(wait_timeout, reply_rx).await {
            Ok(Ok(Ok(()))) => Ok(self.status().await),
            Ok(Ok(Err(err_msg))) => {
                if let Ok(mut t) = telemetry.lock() {
                    if !t.connection_states.get(peer_id_str).is_some_and(|s| {
                        matches!(
                            s.state,
                            PeerConnectionState::Rejected | PeerConnectionState::Failed
                        )
                    }) {
                        t.record_connection_failed(
                            peer_id_str,
                            err_msg.clone(),
                            current_epoch_ms(),
                        );
                    }
                }
                Err(err_msg)
            }
            Ok(Err(_)) | Err(_) => {
                let timeout_msg = "Approval response timed out.".to_string();
                if let Ok(mut t) = telemetry.lock() {
                    t.record_connection_failed(
                        peer_id_str,
                        timeout_msg.clone(),
                        current_epoch_ms(),
                    );
                }
                Err(timeout_msg)
            }
        }
    }

    pub async fn accept_connection_request(
        &self,
        request_id: &str,
    ) -> Result<NetworkNodeStatus, String> {
        let command_tx = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(SwarmCommand::AcceptRequest {
                request_id: request_id.to_string(),
                reply: reply_tx,
            })
            .await
            .map_err(|_| NetworkError::NodeNotRunning.to_string())?;

        match tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await {
            Ok(Ok(Ok(()))) => Ok(self.status().await),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Err(_)) | Err(_) => Err("Timed out accepting connection request.".to_string()),
        }
    }

    pub async fn reject_connection_request(
        &self,
        request_id: &str,
    ) -> Result<NetworkNodeStatus, String> {
        let command_tx = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(SwarmCommand::RejectRequest {
                request_id: request_id.to_string(),
                reply: reply_tx,
            })
            .await
            .map_err(|_| NetworkError::NodeNotRunning.to_string())?;

        match tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await {
            Ok(Ok(Ok(()))) => Ok(self.status().await),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Err(_)) | Err(_) => Err("Timed out rejecting connection request.".to_string()),
        }
    }

    pub async fn disconnect_from_peer(
        &self,
        peer_id_str: &str,
    ) -> Result<NetworkNodeStatus, String> {
        let target_peer = PeerId::from_str(peer_id_str)
            .map_err(|e| NetworkError::InvalidPeerId(e.to_string()).to_string())?;

        let command_tx = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(SwarmCommand::DisconnectPeer {
                peer_id: target_peer,
                reply: reply_tx,
            })
            .await
            .map_err(|_| NetworkError::NodeNotRunning.to_string())?;

        match tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await {
            Ok(Ok(Ok(()))) => {
                tokio::time::sleep(Duration::from_millis(30)).await;
                Ok(self.status().await)
            }
            Ok(Ok(Err(err_msg))) => Err(err_msg),
            Ok(Err(_)) | Err(_) => Err("Timed out waiting for peer disconnect.".to_string()),
        }
    }

    #[cfg(test)]
    pub async fn ensure_peer_approved(&self, peer_id_str: &str) -> Result<(), String> {
        let guard = self.inner.lock().await;
        if guard.state != NodeLifecycleState::Running {
            return Err(NetworkError::NodeNotRunning.to_string());
        }
        let t = guard
            .telemetry
            .lock()
            .map_err(|_| "Telemetry lock poisoned.".to_string())?;
        if t.active_connections.contains_key(peer_id_str) {
            Ok(())
        } else {
            Err(NetworkError::UnauthorizedPeer(peer_id_str.to_string()).to_string())
        }
    }

    /// Inspects selected local file paths safely without loading file bytes.
    pub fn inspect_local_files(paths: &[String]) -> Result<Vec<LocalFileInfo>, String> {
        let mut results = Vec::new();
        for raw_path in paths {
            let path = Path::new(raw_path);
            let meta = std::fs::metadata(path)
                .map_err(|e| format!("Cannot read file metadata for '{raw_path}': {e}"))?;
            if !meta.is_file() {
                return Err(format!("Selected path is not a regular file: '{raw_path}'"));
            }
            let raw_name = path
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| format!("Invalid filename for '{raw_path}'"))?;
            let safe_name = sanitize_filename(raw_name)?;
            results.push(LocalFileInfo {
                path: raw_path.clone(),
                file_type: infer_file_type_label(&safe_name),
                file_name: safe_name,
                file_size: meta.len(),
            });
        }
        Ok(results)
    }

    /// Initiates a consent-based P2P file transfer to an approved connected peer.
    pub async fn send_file_to_peer(
        &self,
        peer_id_str: &str,
        file_path_str: &str,
    ) -> Result<TransferRecord, String> {
        let target_peer = PeerId::from_str(peer_id_str)
            .map_err(|e| NetworkError::InvalidPeerId(e.to_string()).to_string())?;

        let source_path = PathBuf::from(file_path_str);
        let meta =
            std::fs::metadata(&source_path).map_err(|e| format!("Cannot read source file: {e}"))?;
        if !meta.is_file() {
            return Err("Selected path must be a regular file.".to_string());
        }
        let raw_name = source_path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| "Source file has an invalid filename.".to_string())?;
        let file_name = sanitize_filename(raw_name)?;
        let file_size = meta.len();
        let file_type = infer_file_type_label(&file_name);

        let (command_tx, record, transfers_arc) = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            {
                let t = guard
                    .telemetry
                    .lock()
                    .map_err(|_| "Telemetry lock poisoned.".to_string())?;
                if !t.active_connections.contains_key(peer_id_str) {
                    return Err(NetworkError::UnauthorizedPeer(peer_id_str.to_string()).to_string());
                }
            }
            let command_tx = guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?;

            let now_ms = current_epoch_ms();
            let mut tr = guard
                .transfers
                .lock()
                .map_err(|_| "Transfer registry lock poisoned.".to_string())?;

            // Prevent duplicate active transfer of exact same file to same peer
            let duplicate = tr
                .outbound_sources
                .values()
                .any(|slot| slot.peer_id == peer_id_str && slot.file_path == source_path);
            if duplicate {
                return Err(
                    "An active transfer for this file to this peer is already in progress."
                        .to_string(),
                );
            }

            let seq = tr.next_transfer_seq;
            tr.next_transfer_seq += 1;
            let transfer_id = format!("tx-{now_ms}-{seq}");
            let cancel_flag = Arc::new(AtomicBool::new(false));

            let record = TransferRecord {
                transfer_id: transfer_id.clone(),
                direction: TransferDirection::Outbound,
                peer_id: peer_id_str.to_string(),
                file_name: file_name.clone(),
                file_size,
                file_type: file_type.clone(),
                bytes_transferred: 0,
                speed_bytes_per_sec: 0,
                eta_seconds: None,
                sha256: None,
                verification_status: VerificationStatus::Pending,
                status: TransferStatus::PendingApproval,
                destination_path: None,
                error_reason: None,
                created_at_ms: now_ms,
                completed_at_ms: None,
            };

            tr.outbound_sources.insert(
                transfer_id.clone(),
                OutboundSourceSlot {
                    peer_id: peer_id_str.to_string(),
                    file_path: source_path,
                    file_size,
                    cancel_flag: Arc::clone(&cancel_flag),
                },
            );
            tr.cancel_flags.insert(transfer_id.clone(), cancel_flag);
            tr.records.insert(transfer_id.clone(), record.clone());
            tr.persist(&record);

            (command_tx, record, Arc::clone(&guard.transfers))
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        if command_tx
            .send(SwarmCommand::SendPeerControl {
                peer_id: target_peer,
                message: PeerControlMessage::TransferOffer {
                    transfer_id: record.transfer_id.clone(),
                    file_name,
                    file_size,
                    file_type,
                },
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            if let Ok(mut tr) = transfers_arc.lock() {
                tr.set_terminal_status(
                    &record.transfer_id,
                    TransferStatus::Failed,
                    VerificationStatus::NotApplicable,
                    None,
                    None,
                    Some("Local node stopped before sending offer.".to_string()),
                );
            }
            return Err(NetworkError::NodeNotRunning.to_string());
        }

        match tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await {
            Ok(Ok(Ok(()))) => Ok(record),
            Ok(Ok(Err(err))) => {
                if let Ok(mut tr) = transfers_arc.lock() {
                    tr.set_terminal_status(
                        &record.transfer_id,
                        TransferStatus::Failed,
                        VerificationStatus::NotApplicable,
                        None,
                        None,
                        Some(err.clone()),
                    );
                }
                Err(err)
            }
            _ => {
                let msg = "Timed out sending file transfer offer.".to_string();
                if let Ok(mut tr) = transfers_arc.lock() {
                    tr.set_terminal_status(
                        &record.transfer_id,
                        TransferStatus::Failed,
                        VerificationStatus::NotApplicable,
                        None,
                        None,
                        Some(msg.clone()),
                    );
                }
                Err(msg)
            }
        }
    }

    pub async fn accept_file_transfer(&self, transfer_id: &str) -> Result<TransferRecord, String> {
        let (command_tx, target_peer, updated_record) = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            let command_tx = guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?;

            let mut tr = guard
                .transfers
                .lock()
                .map_err(|_| "Transfer registry lock poisoned.".to_string())?;

            let pending = tr
                .pending_incoming
                .remove(transfer_id)
                .ok_or_else(|| "Incoming transfer request not found or expired.".to_string())?;

            if Instant::now() >= pending.expires_at {
                tr.set_terminal_status(
                    transfer_id,
                    TransferStatus::Failed,
                    VerificationStatus::NotApplicable,
                    None,
                    None,
                    Some("Transfer consent request expired.".to_string()),
                );
                return Err("Incoming transfer request has expired.".to_string());
            }

            // Re-verify peer is still approved & connected.
            {
                let t = guard
                    .telemetry
                    .lock()
                    .map_err(|_| "Telemetry lock poisoned.".to_string())?;
                if !t.active_connections.contains_key(&pending.peer_id) {
                    return Err(NetworkError::UnauthorizedPeer(pending.peer_id).to_string());
                }
            }

            let target_peer = PeerId::from_str(&pending.peer_id)
                .map_err(|e| NetworkError::InvalidPeerId(e.to_string()).to_string())?;

            let (final_path, temp_path) =
                resolve_safe_destination(&tr.download_dir, &pending.file_name, transfer_id)?;

            let cancel_flag = Arc::new(AtomicBool::new(false));
            tr.approved_inbound.insert(
                transfer_id.to_string(),
                ApprovedInboundSlot {
                    peer_id: pending.peer_id.clone(),
                    expected_size: pending.file_size,
                    temp_path,
                    final_path: final_path.clone(),
                    cancel_flag: Arc::clone(&cancel_flag),
                },
            );
            tr.cancel_flags.insert(transfer_id.to_string(), cancel_flag);

            let rec = tr
                .records
                .get_mut(transfer_id)
                .ok_or_else(|| "Transfer record missing.".to_string())?;
            rec.status = TransferStatus::Transferring;
            rec.destination_path = Some(final_path.to_string_lossy().to_string());
            let cloned = rec.clone();
            tr.persist(&cloned);

            (command_tx, target_peer, cloned)
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        let send_res = command_tx
            .send(SwarmCommand::SendPeerControl {
                peer_id: target_peer,
                message: PeerControlMessage::TransferDecision {
                    transfer_id: transfer_id.to_string(),
                    accepted: true,
                    reason: None,
                },
                reply: reply_tx,
            })
            .await;

        if send_res.is_err() {
            return Err(NetworkError::NodeNotRunning.to_string());
        }
        match tokio::time::timeout(SHUTDOWN_TIMEOUT, reply_rx).await {
            Ok(Ok(Ok(()))) => Ok(updated_record),
            Ok(Ok(Err(e))) => Err(e),
            _ => Err("Timed out sending transfer acceptance.".to_string()),
        }
    }

    pub async fn reject_file_transfer(&self, transfer_id: &str) -> Result<TransferRecord, String> {
        let (command_tx, target_peer, updated_record) = {
            let guard = self.inner.lock().await;
            let command_tx = guard.command_tx.clone();

            let mut tr = guard
                .transfers
                .lock()
                .map_err(|_| "Transfer registry lock poisoned.".to_string())?;

            let pending = tr.pending_incoming.remove(transfer_id).ok_or_else(|| {
                "Incoming transfer request not found or already handled.".to_string()
            })?;

            let target_peer = PeerId::from_str(&pending.peer_id)
                .map_err(|e| NetworkError::InvalidPeerId(e.to_string()).to_string())?;

            let rec = tr
                .set_terminal_status(
                    transfer_id,
                    TransferStatus::Rejected,
                    VerificationStatus::NotApplicable,
                    None,
                    None,
                    Some("Transfer rejected by receiver.".to_string()),
                )
                .ok_or_else(|| "Transfer record missing.".to_string())?;

            (command_tx, target_peer, rec)
        };

        if let Some(tx) = command_tx {
            let (reply_tx, _reply_rx) = oneshot::channel();
            let _ = tx
                .send(SwarmCommand::SendPeerControl {
                    peer_id: target_peer,
                    message: PeerControlMessage::TransferDecision {
                        transfer_id: transfer_id.to_string(),
                        accepted: false,
                        reason: Some("Transfer rejected by receiver.".to_string()),
                    },
                    reply: reply_tx,
                })
                .await;
        }

        Ok(updated_record)
    }

    pub async fn cancel_file_transfer(&self, transfer_id: &str) -> Result<TransferRecord, String> {
        let (command_tx, target_peer, updated_record) = {
            let guard = self.inner.lock().await;
            let command_tx = guard.command_tx.clone();

            let mut tr = guard
                .transfers
                .lock()
                .map_err(|_| "Transfer registry lock poisoned.".to_string())?;

            if let Some(flag) = tr.cancel_flags.get(transfer_id) {
                flag.store(true, Ordering::Relaxed);
            }
            if let Some(slot) = tr.approved_inbound.get(transfer_id) {
                let _ = std::fs::remove_file(&slot.temp_path);
            }

            let peer_id = tr
                .records
                .get(transfer_id)
                .map(|r| r.peer_id.clone())
                .ok_or_else(|| "Transfer not found.".to_string())?;

            let target_peer = PeerId::from_str(&peer_id).ok();

            let rec = tr
                .set_terminal_status(
                    transfer_id,
                    TransferStatus::Cancelled,
                    VerificationStatus::NotApplicable,
                    None,
                    None,
                    Some("Transfer cancelled by user.".to_string()),
                )
                .ok_or_else(|| "Transfer record missing.".to_string())?;

            (command_tx, target_peer, rec)
        };

        if let (Some(tx), Some(peer)) = (command_tx, target_peer) {
            let (reply_tx, _reply_rx) = oneshot::channel();
            let _ = tx
                .send(SwarmCommand::SendPeerControl {
                    peer_id: peer,
                    message: PeerControlMessage::TransferCancel {
                        transfer_id: transfer_id.to_string(),
                        reason: "Transfer cancelled by remote user.".to_string(),
                    },
                    reply: reply_tx,
                })
                .await;
        }

        Ok(updated_record)
    }

    pub async fn get_transfers_state(&self) -> TransfersSnapshot {
        let guard = self.inner.lock().await;
        let tr = guard.transfers.lock();
        let Ok(tr) = tr else {
            return TransfersSnapshot {
                pending_incoming: Vec::new(),
                active_transfers: Vec::new(),
                completed_transfers: Vec::new(),
                download_dir: String::new(),
                history_db_status: "Lock error".to_string(),
            };
        };

        let now = Instant::now();
        let pending_incoming: Vec<PendingIncomingTransfer> = tr
            .pending_incoming
            .values()
            .map(|p| PendingIncomingTransfer {
                transfer_id: p.transfer_id.clone(),
                peer_id: p.peer_id.clone(),
                file_name: p.file_name.clone(),
                file_size: p.file_size,
                file_type: p.file_type.clone(),
                destination_dir: tr.download_dir.to_string_lossy().to_string(),
                received_at_ms: p.received_at_ms,
                expires_at_ms: p.expires_at_ms,
                remaining_seconds: p.expires_at.saturating_duration_since(now).as_secs(),
            })
            .collect();

        let mut active_transfers = Vec::new();
        let mut completed_transfers = Vec::new();

        for rec in tr.records.values() {
            if rec.status.is_terminal() {
                completed_transfers.push(rec.clone());
            } else {
                active_transfers.push(rec.clone());
            }
        }

        completed_transfers.sort_by(|a, b| b.created_at_ms.cmp(&a.created_at_ms));
        active_transfers.sort_by(|a, b| b.created_at_ms.cmp(&a.created_at_ms));

        TransfersSnapshot {
            pending_incoming,
            active_transfers,
            completed_transfers,
            download_dir: tr.download_dir.to_string_lossy().to_string(),
            history_db_status: tr.history_status.clone(),
        }
    }

    /// Clears only completed/terminal historical transfer records matching `scope`
    /// (`"today" | "last7Days" | "last30Days" | "all"`). Never removes active transfers
    /// and never deletes files from disk.
    pub async fn clear_transfer_history(
        &self,
        scope: &str,
        cutoff_ms: Option<u64>,
    ) -> Result<usize, String> {
        let now_ms = current_epoch_ms();
        let resolved_cutoff = match scope {
            "today" => Some(cutoff_ms.unwrap_or_else(|| now_ms.saturating_sub(86_400_000))),
            "last7Days" => Some(cutoff_ms.unwrap_or_else(|| now_ms.saturating_sub(7 * 86_400_000))),
            "last30Days" => {
                Some(cutoff_ms.unwrap_or_else(|| now_ms.saturating_sub(30 * 86_400_000)))
            }
            "all" => None,
            other => return Err(format!("Unsupported history cleanup scope: {other}")),
        };

        let guard = self.inner.lock().await;
        let mut tr = guard
            .transfers
            .lock()
            .map_err(|_| "Transfer registry lock poisoned.".to_string())?;

        if let Some(store) = &tr.history_store {
            store.clear_terminal_records(resolved_cutoff)?;
        }

        let before = tr.records.len();
        tr.records.retain(|_, rec| {
            if !rec.status.is_terminal() {
                return true;
            }
            match resolved_cutoff {
                Some(cutoff) => rec.completed_at_ms.unwrap_or(rec.created_at_ms) < cutoff,
                None => false,
            }
        });
        Ok(before.saturating_sub(tr.records.len()))
    }

    pub async fn stop(&self) -> NetworkNodeStatus {
        let offline_cmd = {
            let guard = self.inner.lock().await;
            if guard.state == NodeLifecycleState::Running {
                guard.command_tx.clone()
            } else {
                None
            }
        };
        if let Some(tx) = offline_cmd {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(SwarmCommand::PublishOfflineNow { reply: reply_tx })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(Duration::from_millis(450), reply_rx).await;
            }
        }

        let stop_discovery_cmd = {
            let guard = self.inner.lock().await;
            if guard.state == NodeLifecycleState::Running
                && guard.discovery_state == DiscoveryState::Active
            {
                guard
                    .command_tx
                    .clone()
                    .map(|tx| (tx, guard.discovery_generation))
            } else {
                None
            }
        };

        if let Some((tx, disc_gen)) = stop_discovery_cmd {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(SwarmCommand::SetDiscovery {
                    enabled: false,
                    generation: disc_gen,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(Duration::from_millis(250), reply_rx).await;
            }
        }

        let mut guard = self.inner.lock().await;
        if let Some(peer) = &guard.local_peer_id {
            if let Ok(mut t) = guard.telemetry.lock() {
                t.push_lifecycle_log(ConnectionLifecycleLog {
                    timestamp_ms: current_epoch_ms(),
                    local_peer_id: peer.clone(),
                    remote_peer_id: None,
                    connection_id: None,
                    remote_address: None,
                    discovery_generation: Some(guard.discovery_generation),
                    event_type: "SwarmShutdown".to_string(),
                    connection_state: "Stopped".to_string(),
                    request_id: None,
                    approval_deadline_ms: None,
                    reason: Some("User stopped local libp2p node.".to_string()),
                    initiator: Some("local".to_string()),
                });
            }
        }

        // Cancel active transfers and remove temp files cleanly
        if let Ok(mut tr) = guard.transfers.lock() {
            let active_ids: Vec<String> = tr
                .records
                .values()
                .filter(|r| !r.status.is_terminal())
                .map(|r| r.transfer_id.clone())
                .collect();
            for id in active_ids {
                if let Some(flag) = tr.cancel_flags.get(&id) {
                    flag.store(true, Ordering::Relaxed);
                }
                if let Some(slot) = tr.approved_inbound.get(&id) {
                    let _ = std::fs::remove_file(&slot.temp_path);
                }
                tr.set_terminal_status(
                    &id,
                    TransferStatus::Cancelled,
                    VerificationStatus::NotApplicable,
                    None,
                    None,
                    Some("Local node stopped.".to_string()),
                );
            }
        }

        cleanup_handles(&mut guard).await;
        guard.state = NodeLifecycleState::Stopped;
        guard.listen_mode = None;
        guard.discovery_state = DiscoveryState::Inactive;
        guard.discovery_error = None;
        guard.internet_enabled = false;
        guard.started_at = None;
        let boot_cfg = guard.configured_bootstrap_peers.clone();
        if let Ok(mut telemetry) = guard.telemetry.lock() {
            telemetry.local_discovery_active = false;
            telemetry.internet_enabled = false;
            telemetry.internet_stage = DirectConnectionStage::DiscoveringPeer;
            telemetry.reachability = super::state::InternetReachability::Unknown;
            telemetry.reachability_confidence = 0;
            telemetry.autonat_diagnostics = None;
            telemetry.public_addresses.clear();
            telemetry.shareable_peer_addresses.clear();
            telemetry.peer_signaling_hints.clear();
            telemetry.peer_signaling_deadlines.clear();
            telemetry.dht_status = "Inactive".to_string();
            telemetry.nat_traversal_summary = "Idle".to_string();
            telemetry.last_lookup_error = None;
            telemetry.listening_addresses.clear();
            telemetry.discovered_peers.clear();
            telemetry.discovered_addr_deadlines.clear();
            telemetry.discovered_addr_sources.clear();
            telemetry.discovered_addr_expiry_ms.clear();
            telemetry.remote_discovery_states.clear();
            telemetry.active_connections.clear();
            telemetry.unapproved_connections.clear();
            telemetry.pending_requests.clear();
            telemetry.connection_states.clear();
            telemetry.discovery_error = None;
            telemetry.sync_configured_bootstrap(&boot_cfg);
            telemetry.bump_status_version();
        }
        build_status_snapshot(&guard)
    }

    pub async fn status(&self) -> NetworkNodeStatus {
        let mut guard = self.inner.lock().await;
        if guard.state == NodeLifecycleState::Running {
            let finished = guard
                .task_handle
                .as_ref()
                .is_none_or(|handle| handle.is_finished());
            if finished {
                guard.state = NodeLifecycleState::Error;
                guard.listen_mode = None;
                guard.command_tx = None;
                if guard.discovery_state == DiscoveryState::Active {
                    guard.discovery_state = DiscoveryState::Error;
                }
                if guard.last_error.is_none() {
                    guard.last_error = Some("Networking task exited unexpectedly.".to_string());
                }
                guard.started_at = None;
            }
        }
        build_status_snapshot(&guard)
    }

    pub async fn discovered_peers_snapshot(&self) -> DiscoveredPeersSnapshot {
        let status = self.status().await;
        DiscoveredPeersSnapshot {
            local_peer_id: status.local_peer_id,
            discovery_state: status.discovery_state,
            discovery_generation: status.discovery_generation,
            status_version: status.status_version,
            discovered_peers: status.discovered_peers,
            discovery_error: status.discovery_error,
        }
    }

    pub async fn connected_peers_snapshot(&self) -> ConnectedPeersSnapshot {
        let status = self.status().await;
        ConnectedPeersSnapshot {
            local_peer_id: status.local_peer_id,
            connected_peers: status.connected_peer_details,
            connection_states: status.peer_connection_states,
        }
    }

    pub async fn pending_requests_snapshot(&self) -> PendingRequestsSnapshot {
        let status = self.status().await;
        PendingRequestsSnapshot {
            local_peer_id: status.local_peer_id,
            pending_requests: status.pending_connection_requests,
        }
    }

    pub async fn messaging_snapshot(&self) -> MessagingSnapshot {
        let status = self.status().await;
        let guard = self.inner.lock().await;
        let online_peers: HashSet<String> = guard
            .telemetry
            .lock()
            .map(|t| {
                t.active_connections
                    .keys()
                    .chain(t.direct_messaging_peers.iter())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let node_running = status.state == NodeLifecycleState::Running;
        if let Ok(reg) = guard.messaging.lock() {
            reg.snapshot(status.local_peer_id, node_running, &online_peers)
        } else {
            MessagingRegistry::default().snapshot(status.local_peer_id, node_running, &online_peers)
        }
    }

    pub async fn global_presence_snapshot(&self) -> GlobalPresenceSnapshot {
        let status = self.status().await;
        let guard = self.inner.lock().await;
        let node_running = status.state == NodeLifecycleState::Running;
        let local_presence_active =
            node_running && (guard.internet_enabled || status.discovery_state == DiscoveryState::Active);
        let auto_presence_error = guard.auto_presence_error.clone();
        let contacts_map = guard
            .messaging
            .lock()
            .map(|reg| reg.contacts.clone())
            .unwrap_or_default();

        let (peers, bootstrap_peers) = if let Ok(t) = guard.telemetry.lock() {
            let mut collected: BTreeMap<String, GlobalOnlinePeerInfo> = BTreeMap::new();
            let now_ms = current_epoch_ms();

            for (pid_str, discovered) in &t.discovered_peers {
                if status.local_peer_id.as_deref() == Some(pid_str.as_str())
                    || t.is_infrastructure_peer(pid_str)
                {
                    continue;
                }
                let contact = contacts_map.get(pid_str);
                let contact_status = contact.map(|c| c.status);
                let is_directly_connected = t.active_connections.contains_key(pid_str)
                    || (contact_status == Some(ContactStatus::Accepted)
                        && t.direct_messaging_peers.contains(pid_str));
                let is_connecting = t.connection_states.get(pid_str).is_some_and(|s| {
                    matches!(
                        s.state,
                        PeerConnectionState::Connecting | PeerConnectionState::PendingApproval
                    )
                });
                let unreachable_info = t.unreachable_peers.get(pid_str);

                let (peer_status, status_detail) = if is_directly_connected {
                    (
                        GlobalPeerPresenceStatus::Connected,
                        "Direct Noise-encrypted P2P connection active.".to_string(),
                    )
                } else if is_connecting {
                    (
                        GlobalPeerPresenceStatus::Connecting,
                        "Attempting direct TCP connection / NAT traversal.".to_string(),
                    )
                } else if let Some((reason, _)) = unreachable_info {
                    (GlobalPeerPresenceStatus::Unreachable, reason.clone())
                } else {
                    let route_note = if !discovered.addresses.is_empty() && discovered.nat_signaling_available {
                        "Online · Direct route + NAT hole-punch coordination available"
                    } else if !discovered.addresses.is_empty() {
                        "Online · Direct route available"
                    } else if discovered.nat_signaling_available {
                        "Online · DCUtR NAT traversal signaling available"
                    } else {
                        "Online · Peer behind NAT/CGNAT (direct dial may require matching hole punch)"
                    };
                    (GlobalPeerPresenceStatus::Online, route_note.to_string())
                };

                let short_pid = if pid_str.len() > 20 {
                    format!("Peer {}...{}", &pid_str[..8], &pid_str[pid_str.len() - 6..])
                } else {
                    format!("Peer {pid_str}")
                };
                let display_label = contact
                    .and_then(|c| c.display_name.clone())
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(short_pid);

                collected.insert(
                    pid_str.clone(),
                    GlobalOnlinePeerInfo {
                        peer_id: pid_str.clone(),
                        display_label,
                        status: peer_status,
                        contact_status,
                        discovery_source: discovered.discovery_source,
                        first_seen_at_ms: discovered.first_discovered_at_ms,
                        last_seen_at_ms: discovered.last_discovered_at_ms,
                        expires_at_ms: discovered.expires_at_ms,
                        reachable_via_direct_addr: !discovered.addresses.is_empty(),
                        nat_signaling_available: discovered.nat_signaling_available,
                        status_detail,
                    },
                );
            }

            for (pid_str, active) in &t.active_connections {
                if collected.contains_key(pid_str)
                    || status.local_peer_id.as_deref() == Some(pid_str.as_str())
                    || t.is_infrastructure_peer(pid_str)
                {
                    continue;
                }
                let contact = contacts_map.get(pid_str);
                let short_pid = if pid_str.len() > 20 {
                    format!("Peer {}...{}", &pid_str[..8], &pid_str[pid_str.len() - 6..])
                } else {
                    format!("Peer {pid_str}")
                };
                let display_label = contact
                    .and_then(|c| c.display_name.clone())
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(short_pid);
                collected.insert(
                    pid_str.clone(),
                    GlobalOnlinePeerInfo {
                        peer_id: pid_str.clone(),
                        display_label,
                        status: GlobalPeerPresenceStatus::Connected,
                        contact_status: contact.map(|c| c.status),
                        discovery_source: PeerDiscoverySource::Manual,
                        first_seen_at_ms: active.connected_at_ms,
                        last_seen_at_ms: now_ms,
                        expires_at_ms: None,
                        reachable_via_direct_addr: true,
                        nat_signaling_available: false,
                        status_detail: "Direct Noise-encrypted P2P connection active.".to_string(),
                    },
                );
            }

            let mut peer_list: Vec<GlobalOnlinePeerInfo> = collected.into_values().collect();
            peer_list.sort_by(|a, b| {
                let rank = |s: GlobalPeerPresenceStatus| match s {
                    GlobalPeerPresenceStatus::Connected => 0u8,
                    GlobalPeerPresenceStatus::Connecting => 1,
                    GlobalPeerPresenceStatus::Online => 2,
                    GlobalPeerPresenceStatus::Unreachable => 3,
                };
                rank(a.status)
                    .cmp(&rank(b.status))
                    .then_with(|| b.last_seen_at_ms.cmp(&a.last_seen_at_ms))
                    .then_with(|| a.peer_id.cmp(&b.peer_id))
            });
            (peer_list, t.bootstrap_peers.values().cloned().collect::<Vec<_>>())
        } else {
            (Vec::new(), Vec::new())
        };

        let bootstrap_connected_count = bootstrap_peers
            .iter()
            .filter(|b| b.status == InfrastructureStatus::Connected)
            .count();
        let bootstrap_configured_count = bootstrap_peers.len();

        GlobalPresenceSnapshot {
            local_peer_id: status.local_peer_id,
            node_running,
            local_presence_active,
            auto_presence_error,
            bootstrap_connected_count,
            bootstrap_configured_count,
            bootstrap_peers,
            online_user_count: peers.len(),
            peers,
            nat_limitation_note: "Direct P2P only: discovery never relays private chats or files. Peers behind symmetric NAT or carrier-grade NAT (CGNAT) without a mutually punchable port may report Unreachable even when Online."
                .to_string(),
        }
    }

    pub async fn refresh_global_presence(&self) -> Result<GlobalPresenceSnapshot, String> {
        let cmd_tx = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            if let Ok(mut t) = guard.telemetry.lock() {
                t.unreachable_peers.clear();
                t.bump_status_version();
            }
            guard.command_tx.clone()
        };

        if let Some(tx) = cmd_tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(SwarmCommand::SyncGlobalPresence { reply: reply_tx })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(Duration::from_secs(5), reply_rx).await;
            }
        }
        Ok(self.global_presence_snapshot().await)
    }

    async fn ensure_direct_messaging_connection(
        &self,
        target_peer: PeerId,
        target_peer_str: &str,
    ) -> Result<(), String> {
        let (command_tx, telemetry, direct_addrs, signaling_addrs, internet_enabled, wait_timeout) = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            let command_tx = guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?;
            let (already_open, direct, signaling) = {
                let mut t = guard
                    .telemetry
                    .lock()
                    .map_err(|_| "Telemetry lock poisoned.".to_string())?;
                if t.active_connections.contains_key(target_peer_str)
                    || t.direct_messaging_peers.contains(target_peer_str)
                {
                    (true, Vec::new(), Vec::new())
                } else {
                    t.clear_peer_unreachable(target_peer_str);
                    let mut direct = Vec::new();
                    if let Some(d) = t.discovered_peers.get(target_peer_str) {
                        for raw in &d.addresses {
                            if let Ok(addr) = raw.parse::<Multiaddr>() {
                                if !is_relayed_multiaddr(&addr) && !direct.contains(&addr) {
                                    direct.push(addr);
                                }
                            }
                        }
                    }
                    let mut signaling = Vec::new();
                    if let Some(hints) = t.peer_signaling_hints.get(target_peer_str) {
                        for raw in hints {
                            if let Ok(addr) = raw.parse::<Multiaddr>() {
                                if is_relayed_multiaddr(&addr) {
                                    let clean = ensure_peer_p2p_suffix(&addr, target_peer);
                                    if !signaling.contains(&clean) {
                                        signaling.push(clean);
                                    }
                                }
                            }
                        }
                    }
                    if signaling.is_empty() && guard.internet_enabled {
                        for boot in t.bootstrap_peers.values() {
                            if boot.signaling_ready {
                                if let Ok(boot_ma) = boot.address.parse::<Multiaddr>() {
                                    let synthesized = boot_ma
                                        .with(Protocol::P2pCircuit)
                                        .with(Protocol::P2p(target_peer));
                                    if !signaling.contains(&synthesized) {
                                        signaling.push(synthesized);
                                    }
                                }
                            }
                        }
                    }
                    (false, direct, signaling)
                }
            };
            if already_open {
                return Ok(());
            }
            (
                command_tx,
                Arc::clone(&guard.telemetry),
                direct,
                signaling,
                guard.internet_enabled,
                DIAL_TIMEOUT + DIRECT_DIAL_FALLBACK_TIMEOUT + guard.dcutr_punch_timeout + Duration::from_secs(4),
            )
        };

        let mut resolved_direct = direct_addrs;
        let mut resolved_signaling = signaling_addrs;

        if resolved_direct.is_empty() && resolved_signaling.is_empty() && internet_enabled {
            let (sync_tx, sync_rx) = oneshot::channel();
            let _ = command_tx
                .send(SwarmCommand::SyncGlobalPresence { reply: sync_tx })
                .await;
            let _ = tokio::time::timeout(Duration::from_secs(4), sync_rx).await;

            let (lk_tx, lk_rx) = oneshot::channel();
            let _ = command_tx
                .send(SwarmCommand::LookupPeer {
                    peer_id: target_peer,
                    reply: lk_tx,
                })
                .await;
            let _ = tokio::time::timeout(Duration::from_secs(4), lk_rx).await;

            if let Ok(t) = telemetry.lock() {
                if let Some(d) = t.discovered_peers.get(target_peer_str) {
                    for raw in &d.addresses {
                        if let Ok(addr) = raw.parse::<Multiaddr>() {
                            if !is_relayed_multiaddr(&addr) && !resolved_direct.contains(&addr) {
                                resolved_direct.push(addr);
                            }
                        }
                    }
                }
                if let Some(hints) = t.peer_signaling_hints.get(target_peer_str) {
                    for raw in hints {
                        if let Ok(addr) = raw.parse::<Multiaddr>() {
                            if is_relayed_multiaddr(&addr) {
                                let clean = ensure_peer_p2p_suffix(&addr, target_peer);
                                if !resolved_signaling.contains(&clean) {
                                    resolved_signaling.push(clean);
                                }
                            }
                        }
                    }
                }
            }
        }

        if resolved_direct.is_empty() && resolved_signaling.is_empty() {
            let reason = "Peer is unreachable: no public IP address, LAN mDNS route, or DCUtR NAT traversal helper is available (peer may be offline or behind symmetric NAT/CGNAT)."
                .to_string();
            if let Ok(mut t) = telemetry.lock() {
                t.mark_peer_unreachable(target_peer_str, reason.clone(), current_epoch_ms());
            }
            return Err(reason);
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(SwarmCommand::DialPeer {
                peer_id: target_peer,
                direct_addresses: resolved_direct,
                signaling_addresses: resolved_signaling,
                require_connection_approval: false,
                reply: reply_tx,
            })
            .await
            .map_err(|_| NetworkError::NodeNotRunning.to_string())?;

        match tokio::time::timeout(wait_timeout, reply_rx).await {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(err))) => {
                if let Ok(mut t) = telemetry.lock() {
                    t.mark_peer_unreachable(target_peer_str, err.clone(), current_epoch_ms());
                }
                Err(err)
            }
            _ => {
                let err = "Timed out attempting direct connection (NAT/CGNAT firewall or peer offline)."
                    .to_string();
                if let Ok(mut t) = telemetry.lock() {
                    t.mark_peer_unreachable(target_peer_str, err.clone(), current_epoch_ms());
                }
                Err(err)
            }
        }
    }

    pub async fn connect_accepted_contact(
        &self,
        peer_id_str: &str,
    ) -> Result<MessagingSnapshot, String> {
        let trimmed = peer_id_str.trim();
        let target_peer =
            PeerId::from_str(trimmed).map_err(|_| "Invalid SHADOWSHARE Peer ID.".to_string())?;
        let target_peer_str = target_peer.to_string();
        {
            let guard = self.inner.lock().await;
            let is_accepted = guard
                .messaging
                .lock()
                .map(|r| r.is_accepted_contact(&target_peer_str))
                .unwrap_or(false);
            if !is_accepted {
                return Err("Peer is not an accepted contact.".to_string());
            }
        }
        self.ensure_direct_messaging_connection(target_peer, &target_peer_str)
            .await?;

        let cmd_tx = {
            let guard = self.inner.lock().await;
            guard.command_tx.clone()
        };
        if let Some(tx) = cmd_tx {
            let (ptx, prx) = oneshot::channel();
            if tx
                .send(SwarmCommand::PromoteDirectMessagingPeer {
                    peer_id: target_peer,
                    reply: ptx,
                })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(Duration::from_secs(2), prx).await;
            }
        }
        Ok(self.messaging_snapshot().await)
    }

    pub async fn send_contact_request(
        &self,
        peer_id_str: &str,
        display_name: Option<String>,
    ) -> Result<MessagingSnapshot, String> {
        let trimmed = peer_id_str.trim();
        let target_peer =
            PeerId::from_str(trimmed).map_err(|_| "Invalid SHADOWSHARE Peer ID.".to_string())?;
        let target_peer_str = target_peer.to_string();

        {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            if guard.local_peer_id.as_deref() == Some(target_peer_str.as_str()) {
                return Err("Cannot add your own local identity as a contact.".to_string());
            }
            let reg = guard
                .messaging
                .lock()
                .map_err(|_| "Messaging state unavailable.".to_string())?;
            if let Some(existing) = reg.contacts.get(&target_peer_str) {
                if existing.status == ContactStatus::Accepted {
                    return Err("Peer is already an accepted contact.".to_string());
                }
                if existing.status == ContactStatus::PendingIncoming {
                    return Err(
                        "This peer already sent you an incoming contact request. Accept or reject it from Requests."
                            .to_string(),
                    );
                }
            }
        }

        // Automatically resolve routes, dial directly (or DCUtR hole-punch), and verify PeerId via Noise!
        self.ensure_direct_messaging_connection(target_peer, &target_peer_str)
            .await?;

        let (command_tx, request_id, had_prior_history, messaging_arc, now_ms) = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            let command_tx = guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?;

            let now_ms = current_epoch_ms();
            let mut reg = guard
                .messaging
                .lock()
                .map_err(|_| "Messaging state unavailable.".to_string())?;
            let had_prior = reg.contacts.contains_key(&target_peer_str)
                || reg.messages_by_peer.contains_key(&target_peer_str);
            let request_id =
                reg.prepare_outgoing_contact_request(&target_peer_str, display_name, now_ms)?;
            (command_tx, request_id, had_prior, Arc::clone(&guard.messaging), now_ms)
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        if command_tx
            .send(SwarmCommand::SendDirectMessage {
                peer_id: target_peer,
                message: DirectMessageWire::ContactRequest {
                    request_id,
                    alias: None,
                    sent_at_ms: now_ms,
                },
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            if !had_prior_history {
                if let Ok(mut reg) = messaging_arc.lock() {
                    reg.remove_contact(&target_peer_str, false);
                }
            }
            return Err(NetworkError::NodeNotRunning.to_string());
        }

        match tokio::time::timeout(Duration::from_secs(10), reply_rx).await {
            Ok(Ok(Ok(()))) => Ok(self.messaging_snapshot().await),
            Ok(Ok(Err(err))) => {
                if !had_prior_history {
                    if let Ok(mut reg) = messaging_arc.lock() {
                        reg.remove_contact(&target_peer_str, false);
                    }
                }
                Err(err)
            }
            _ => {
                if !had_prior_history {
                    if let Ok(mut reg) = messaging_arc.lock() {
                        reg.remove_contact(&target_peer_str, false);
                    }
                }
                Err("Timed out waiting for peer to acknowledge contact request.".to_string())
            }
        }
    }

    pub async fn accept_contact_request(
        &self,
        peer_id_str: &str,
    ) -> Result<MessagingSnapshot, String> {
        let trimmed = peer_id_str.trim();
        let target_peer =
            PeerId::from_str(trimmed).map_err(|_| "Invalid SHADOWSHARE Peer ID.".to_string())?;
        let target_peer_str = target_peer.to_string();

        let request_id = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            let reg = guard
                .messaging
                .lock()
                .map_err(|_| "Messaging state unavailable.".to_string())?;
            let (_, req_id) = reg.prepare_accept_incoming(&target_peer_str)?;
            req_id
        };

        // Ensure direct Noise-authenticated TCP connection is open (or dial automatically if closed).
        self.ensure_direct_messaging_connection(target_peer, &target_peer_str)
            .await?;

        let (command_tx, messaging_arc) = {
            let guard = self.inner.lock().await;
            let command_tx = guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?;
            (command_tx, Arc::clone(&guard.messaging))
        };

        let now_ms = current_epoch_ms();
        let (reply_tx, reply_rx) = oneshot::channel();
        if command_tx
            .send(SwarmCommand::SendDirectMessage {
                peer_id: target_peer,
                message: DirectMessageWire::ContactResponse {
                    request_id,
                    accepted: true,
                    reason: None,
                    sent_at_ms: now_ms,
                },
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return Err(NetworkError::NodeNotRunning.to_string());
        }

        match tokio::time::timeout(Duration::from_secs(10), reply_rx).await {
            Ok(Ok(Ok(()))) => {
                if let Ok(mut reg) = messaging_arc.lock() {
                    reg.complete_accept_incoming(&target_peer_str, current_epoch_ms())?;
                }
                let (ptx, prx) = oneshot::channel();
                if command_tx
                    .send(SwarmCommand::PromoteDirectMessagingPeer {
                        peer_id: target_peer,
                        reply: ptx,
                    })
                    .await
                    .is_ok()
                {
                    let _ = tokio::time::timeout(Duration::from_secs(2), prx).await;
                }
                Ok(self.messaging_snapshot().await)
            }
            Ok(Ok(Err(err))) => Err(err),
            _ => Err("Timed out waiting for peer to acknowledge contact acceptance.".to_string()),
        }
    }

    pub async fn reject_contact_request(
        &self,
        peer_id_str: &str,
    ) -> Result<MessagingSnapshot, String> {
        let trimmed = peer_id_str.trim();
        let target_peer =
            PeerId::from_str(trimmed).map_err(|_| "Invalid SHADOWSHARE Peer ID.".to_string())?;
        let target_peer_str = target_peer.to_string();

        let (command_tx_opt, is_connected, request_id_opt) = {
            let guard = self.inner.lock().await;
            let now_ms = current_epoch_ms();
            let mut reg = guard
                .messaging
                .lock()
                .map_err(|_| "Messaging state unavailable.".to_string())?;
            let req_id_opt = reg.reject_incoming_or_cancel(&target_peer_str, now_ms)?;
            let is_connected = guard.state == NodeLifecycleState::Running
                && guard
                    .telemetry
                    .lock()
                    .map(|t| {
                        t.active_connections.contains_key(&target_peer_str)
                            || t.direct_messaging_peers.contains(&target_peer_str)
                    })
                    .unwrap_or(false);
            (guard.command_tx.clone(), is_connected, req_id_opt)
        };

        if is_connected {
            if let Some(cmd_tx) = command_tx_opt {
                if let Some(request_id) = request_id_opt {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    if cmd_tx
                        .send(SwarmCommand::SendDirectMessage {
                            peer_id: target_peer,
                            message: DirectMessageWire::ContactResponse {
                                request_id,
                                accepted: false,
                                reason: Some("Contact request declined.".to_string()),
                                sent_at_ms: current_epoch_ms(),
                            },
                            reply: reply_tx,
                        })
                        .await
                        .is_ok()
                    {
                        let _ = tokio::time::timeout(Duration::from_secs(2), reply_rx).await;
                    }
                }
            }
        }

        Ok(self.messaging_snapshot().await)
    }

    pub async fn remove_contact(
        &self,
        peer_id_str: &str,
        delete_messages: bool,
    ) -> Result<MessagingSnapshot, String> {
        let trimmed = peer_id_str.trim();
        let target_peer =
            PeerId::from_str(trimmed).map_err(|_| "Invalid SHADOWSHARE Peer ID.".to_string())?;
        let target_peer_str = target_peer.to_string();

        let (command_tx_opt, is_connected) = {
            let guard = self.inner.lock().await;
            let mut reg = guard
                .messaging
                .lock()
                .map_err(|_| "Messaging state unavailable.".to_string())?;
            let _ = reg.remove_contact(&target_peer_str, delete_messages);
            let is_connected = guard.state == NodeLifecycleState::Running
                && guard
                    .telemetry
                    .lock()
                    .map(|t| {
                        t.active_connections.contains_key(&target_peer_str)
                            || t.direct_messaging_peers.contains(&target_peer_str)
                    })
                    .unwrap_or(false);
            (guard.command_tx.clone(), is_connected)
        };

        if is_connected {
            if let Some(cmd_tx) = command_tx_opt {
                let (reply_tx, reply_rx) = oneshot::channel();
                if cmd_tx
                    .send(SwarmCommand::SendDirectMessage {
                        peer_id: target_peer,
                        message: DirectMessageWire::ContactRemoved {
                            sent_at_ms: current_epoch_ms(),
                        },
                        reply: reply_tx,
                    })
                    .await
                    .is_ok()
                {
                    let _ = tokio::time::timeout(Duration::from_secs(2), reply_rx).await;
                }
            }
        }

        Ok(self.messaging_snapshot().await)
    }

    pub async fn send_direct_message(
        &self,
        peer_id_str: &str,
        body: String,
    ) -> Result<MessagingSnapshot, String> {
        let trimmed = peer_id_str.trim();
        let target_peer =
            PeerId::from_str(trimmed).map_err(|_| "Invalid SHADOWSHARE Peer ID.".to_string())?;
        let target_peer_str = target_peer.to_string();

        let (command_tx, record, messaging_arc) = {
            let guard = self.inner.lock().await;
            if guard.state != NodeLifecycleState::Running {
                return Err(NetworkError::NodeNotRunning.to_string());
            }
            let command_tx = guard
                .command_tx
                .clone()
                .ok_or_else(|| NetworkError::NodeNotRunning.to_string())?;
            let is_connected = guard
                .telemetry
                .lock()
                .map(|t| {
                    t.active_connections.contains_key(&target_peer_str)
                        || t.direct_messaging_peers.contains(&target_peer_str)
                })
                .unwrap_or(false);
            if !is_connected {
                return Err(
                    "Contact is offline. Real-time direct messages require an active direct P2P connection."
                        .to_string(),
                );
            }
            let local_prefix = guard
                .local_peer_id
                .clone()
                .unwrap_or_else(|| "local".to_string());
            let now_ms = current_epoch_ms();
            let mut reg = guard
                .messaging
                .lock()
                .map_err(|_| "Messaging state unavailable.".to_string())?;
            let record =
                reg.prepare_outbound_message(&target_peer_str, &body, now_ms, &local_prefix)?;
            (command_tx, record, Arc::clone(&guard.messaging))
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        if command_tx
            .send(SwarmCommand::SendDirectMessage {
                peer_id: target_peer,
                message: DirectMessageWire::TextMessage {
                    message_id: record.message_id.clone(),
                    body: record.body,
                    sent_at_ms: record.sent_at_ms,
                },
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            if let Ok(mut reg) = messaging_arc.lock() {
                reg.mark_outbound_failed(
                    &target_peer_str,
                    &record.message_id,
                    "Local node stopped before message dispatch.".to_string(),
                );
            }
            return Err(NetworkError::NodeNotRunning.to_string());
        }

        match tokio::time::timeout(Duration::from_secs(10), reply_rx).await {
            Ok(Ok(Ok(()))) => {
                if let Ok(mut reg) = messaging_arc.lock() {
                    reg.mark_outbound_delivered(&target_peer_str, &record.message_id);
                }
                Ok(self.messaging_snapshot().await)
            }
            Ok(Ok(Err(err))) => {
                if let Ok(mut reg) = messaging_arc.lock() {
                    reg.mark_outbound_failed(&target_peer_str, &record.message_id, err.clone());
                }
                Err(err)
            }
            _ => {
                let err = "Timed out waiting for direct peer delivery acknowledgement.".to_string();
                if let Ok(mut reg) = messaging_arc.lock() {
                    reg.mark_outbound_failed(&target_peer_str, &record.message_id, err.clone());
                }
                Err(err)
            }
        }
    }

    pub async fn mark_conversation_read(
        &self,
        peer_id_str: &str,
    ) -> Result<MessagingSnapshot, String> {
        let trimmed = peer_id_str.trim();
        let _ = PeerId::from_str(trimmed).map_err(|_| "Invalid SHADOWSHARE Peer ID.".to_string())?;
        {
            let guard = self.inner.lock().await;
            if let Ok(mut reg) = guard.messaging.lock() {
                reg.mark_conversation_read(trimmed);
            }
        }
        Ok(self.messaging_snapshot().await)
    }

    #[cfg(test)]
    pub(crate) async fn inject_discovered_peer_for_test(&self, peer_id: PeerId, addr: Multiaddr) {
        let guard = self.inner.lock().await;
        let local = guard.local_peer_id.clone();
        let ttl = guard.mdns_ttl;
        if let Ok(mut t) = guard.telemetry.lock() {
            t.record_discovered_peers(
                vec![(peer_id, addr)],
                local.as_deref(),
                current_epoch_ms(),
                ttl + Duration::from_secs(3),
            );
        }
    }

    #[cfg(test)]
    pub(crate) async fn inject_dcutr_listen_port_for_test(&self) {
        let guard = self.inner.lock().await;
        if let Some(tx) = &guard.command_tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(SwarmCommand::InjectPunchCandidateForTest { reply: reply_tx })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(Duration::from_secs(2), reply_rx).await;
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn open_signaling_links_count_for_test(&self) -> usize {
        let guard = self.inner.lock().await;
        guard
            .telemetry
            .lock()
            .map(|t| t.open_signaling_connections)
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) async fn has_active_task(&self) -> bool {
        let guard = self.inner.lock().await;
        guard
            .task_handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
    }
}

fn peer_has_open_signaling(
    peer_id: &PeerId,
    relayed_connections: &HashSet<ConnectionId>,
    raw_peer_connections: &HashMap<PeerId, Vec<(ConnectionId, String)>>,
) -> bool {
    raw_peer_connections.get(peer_id).is_some_and(|conns| {
        conns
            .iter()
            .any(|(cid, _)| relayed_connections.contains(cid))
    })
}

fn find_open_direct_connection(
    peer_id: &PeerId,
    relayed_connections: &HashSet<ConnectionId>,
    raw_peer_connections: &HashMap<PeerId, Vec<(ConnectionId, String)>>,
) -> Option<(ConnectionId, String)> {
    raw_peer_connections.get(peer_id).and_then(|conns| {
        conns
            .iter()
            .find(|(cid, _)| !relayed_connections.contains(cid))
            .cloned()
    })
}

fn close_signaling_links_for_peer(
    swarm: &mut Swarm<ShadowBehaviour>,
    peer_id: PeerId,
    relayed_connections: &HashSet<ConnectionId>,
    raw_peer_connections: &HashMap<PeerId, Vec<(ConnectionId, String)>>,
    active_signaling_links: &mut HashMap<PeerId, HashSet<ConnectionId>>,
    locally_closed_connections: &mut HashSet<ConnectionId>,
) -> usize {
    let mut to_close: Vec<ConnectionId> = active_signaling_links
        .remove(&peer_id)
        .map(|s| s.into_iter().collect())
        .unwrap_or_default();
    if let Some(conns) = raw_peer_connections.get(&peer_id) {
        for (cid, _) in conns {
            if relayed_connections.contains(cid) && !to_close.contains(cid) {
                to_close.push(*cid);
            }
        }
    }
    let count = to_close.len();
    for cid in to_close {
        locally_closed_connections.insert(cid);
        let _ = swarm.close_connection(cid);
    }
    count
}

#[allow(clippy::too_many_arguments)]
fn start_signaling_for_dcutr(
    swarm: &mut Swarm<ShadowBehaviour>,
    telemetry: &Arc<StdMutex<RuntimeTelemetry>>,
    local_peer_id: &str,
    peer_id: PeerId,
    signaling_addrs: Vec<Multiaddr>,
    dcutr_punch_timeout: Duration,
    require_connection_approval: bool,
    event_type: &str,
    reason: String,
    pending_dials: &mut HashMap<PeerId, PendingDialAttempt>,
    reply: oneshot::Sender<Result<(), String>>,
) {
    let peer_str = peer_id.to_string();
    let now_ms = current_epoch_ms();
    if let Ok(mut t) = telemetry.lock() {
        t.mark_coordinating_nat_traversal(&peer_str, now_ms);
        t.push_lifecycle_log(ConnectionLifecycleLog {
            timestamp_ms: now_ms,
            local_peer_id: local_peer_id.to_string(),
            remote_peer_id: Some(peer_str.clone()),
            connection_id: None,
            remote_address: None,
            discovery_generation: None,
            event_type: event_type.to_string(),
            connection_state: "CoordinatingNatTraversal".to_string(),
            request_id: None,
            approval_deadline_ms: None,
            reason: Some(reason),
            initiator: Some("local".to_string()),
        });
    }

    let dial = DialOpts::peer_id(peer_id)
        .addresses(signaling_addrs)
        .condition(PeerCondition::Always)
        .allocate_new_port()
        .build();
    let dial_conn_id = dial.connection_id();

    match swarm.dial(dial) {
        Ok(()) => {
            pending_dials.insert(
                peer_id,
                PendingDialAttempt {
                    current_dial_id: dial_conn_id,
                    require_connection_approval,
                    phase: DialPhase::SignalingForDcutr {
                        dcutr_deadline: Instant::now() + dcutr_punch_timeout,
                    },
                    reply,
                },
            );
        }
        Err(err) => {
            let msg = format_dial_error(&err, Some(&peer_id));
            if let Ok(mut t) = telemetry.lock() {
                t.record_connection_failed(&peer_str, msg.clone(), now_ms);
            }
            let _ = reply.send(Err(msg));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn maybe_start_post_dcutr_approval(
    peer_id: PeerId,
    swarm: &mut Swarm<ShadowBehaviour>,
    telemetry: &Arc<StdMutex<RuntimeTelemetry>>,
    local_peer_id: &str,
    relayed_connections: &HashSet<ConnectionId>,
    raw_peer_connections: &HashMap<PeerId, Vec<(ConnectionId, String)>>,
    pending_post_dcutr_approvals: &mut HashMap<PeerId, PendingPostDcutrApproval>,
    pending_outbound_approvals: &mut HashMap<OutboundRequestId, PendingOutboundApproval>,
) {
    if peer_has_open_signaling(&peer_id, relayed_connections, raw_peer_connections) {
        return;
    }
    let Some(pending) = pending_post_dcutr_approvals.remove(&peer_id) else {
        return;
    };

    let peer_str = peer_id.to_string();
    let now_ms = current_epoch_ms();
    let direct_still_open = raw_peer_connections.get(&peer_id).is_some_and(|conns| {
        conns
            .iter()
            .any(|(cid, _)| *cid == pending.direct_conn_id && !relayed_connections.contains(cid))
    });

    if !direct_still_open {
        let msg =
            "Direct TCP connection closed before peer approval could be requested.".to_string();
        if let Ok(mut t) = telemetry.lock() {
            t.record_connection_failed(&peer_str, msg.clone(), now_ms);
        }
        if let Some(reply) = pending.reply {
            let _ = reply.send(Err(msg));
        }
        return;
    }

    if !pending.require_connection_approval {
        if let Ok(mut t) = telemetry.lock() {
            let conn_str = pending.direct_conn_id.to_string();
            t.unapproved_connections.insert(
                conn_str,
                (peer_str.clone(), pending.direct_addr.clone()),
            );
            t.clear_peer_unreachable(&peer_str);
        }
        if let Some(reply) = pending.reply {
            let _ = reply.send(Ok(()));
        }
        return;
    }

    let req_id = swarm.behaviour_mut().approval.send_request(
        &peer_id,
        ApprovalRequest {
            protocol_version: 1,
        },
    );
    let conn_str = pending.direct_conn_id.to_string();

    if let Ok(mut t) = telemetry.lock() {
        t.unapproved_connections.insert(
            conn_str.clone(),
            (peer_str.clone(), pending.direct_addr.clone()),
        );
        t.mark_pending_approval(&peer_str, Some(pending.direct_addr.clone()), now_ms);
        t.push_lifecycle_log(ConnectionLifecycleLog {
            timestamp_ms: now_ms,
            local_peer_id: local_peer_id.to_string(),
            remote_peer_id: Some(peer_str),
            connection_id: Some(conn_str),
            remote_address: Some(pending.direct_addr.clone()),
            discovery_generation: None,
            event_type: "DirectApprovalRequestedAfterNatPunch".to_string(),
            connection_state: "WaitingForPeerApproval".to_string(),
            request_id: None,
            approval_deadline_ms: None,
            reason: Some(
                "Signaling circuit closed cleanly; sent Stage 2.4 approval request over verified direct TCP"
                    .to_string(),
            ),
            initiator: Some("local".to_string()),
        });
    }

    if let Some(reply) = pending.reply {
        pending_outbound_approvals.insert(
            req_id,
            PendingOutboundApproval {
                peer_id,
                connection_id: pending.direct_conn_id,
                remote_address: pending.direct_addr,
                reply,
            },
        );
    }
}

fn apply_bootstrap_configuration(
    swarm: &mut Swarm<ShadowBehaviour>,
    telemetry: &Arc<StdMutex<RuntimeTelemetry>>,
    enabled: bool,
    bootstrap_peers: &[(PeerId, Multiaddr)],
    signaling_listeners: &mut HashMap<PeerId, libp2p::core::transport::ListenerId>,
    signaling_circuits: &mut HashMap<PeerId, Multiaddr>,
    active_signaling_links: &mut HashMap<PeerId, HashSet<ConnectionId>>,
    relayed_connections: &HashSet<ConnectionId>,
    raw_peer_connections: &HashMap<PeerId, Vec<(ConnectionId, String)>>,
    locally_closed_connections: &mut HashSet<ConnectionId>,
) {
    let active_boot: HashSet<PeerId> = if enabled {
        bootstrap_peers.iter().map(|(p, _)| *p).collect()
    } else {
        HashSet::new()
    };

    let stale_listener_ids: Vec<PeerId> = signaling_listeners
        .keys()
        .filter(|pid| !active_boot.contains(pid))
        .copied()
        .collect();
    for pid in stale_listener_ids {
        if let Some(lid) = signaling_listeners.remove(&pid) {
            let _ = swarm.remove_listener(lid);
        }
        signaling_circuits.remove(&pid);
    }

    if !enabled {
        swarm.behaviour_mut().kad.set_mode(Some(kad::Mode::Client));
        for (pid, _) in bootstrap_peers {
            swarm.behaviour_mut().autonat.remove_server(pid);
            swarm
                .behaviour_mut()
                .keepalive
                .set_infrastructure(*pid, false);
        }
        let signaling_peers: Vec<PeerId> = active_signaling_links.keys().copied().collect();
        for pid in signaling_peers {
            close_signaling_links_for_peer(
                swarm,
                pid,
                relayed_connections,
                raw_peer_connections,
                active_signaling_links,
                locally_closed_connections,
            );
        }
        return;
    }

    let mut dialed_any = false;
    for (pid, addr) in bootstrap_peers {
        let base_addr = strip_trailing_p2p(addr);
        swarm
            .behaviour_mut()
            .keepalive
            .set_infrastructure(*pid, true);
        swarm
            .behaviour_mut()
            .kad
            .add_address(pid, base_addr.clone());
        swarm
            .behaviour_mut()
            .autonat
            .add_server(*pid, Some(base_addr.clone()));
        dialed_any = true;

        if swarm.is_connected(pid) {
            if let Ok(mut t) = telemetry.lock() {
                t.update_bootstrap_status(
                    &pid.to_string(),
                    InfrastructureStatus::Connected,
                    None,
                    None,
                );
            }
        } else {
            if let Ok(mut t) = telemetry.lock() {
                t.update_bootstrap_status(
                    &pid.to_string(),
                    InfrastructureStatus::Connecting,
                    None,
                    None,
                );
            }
            let dial_opts = DialOpts::peer_id(*pid)
                .addresses(vec![base_addr])
                .condition(PeerCondition::DisconnectedAndNotDialing)
                .allocate_new_port()
                .build();
            if let Err(err) = swarm.dial(dial_opts) {
                if let Ok(mut t) = telemetry.lock() {
                    t.update_bootstrap_status(
                        &pid.to_string(),
                        InfrastructureStatus::Failed,
                        Some(false),
                        Some(err.to_string()),
                    );
                }
            }
        }
    }

    if dialed_any {
        let _ = swarm.behaviour_mut().kad.bootstrap();
    }
}

fn publish_signed_presence(
    swarm: &mut Swarm<ShadowBehaviour>,
    keypair: &Keypair,
    local_peer_id: &str,
    telemetry: &Arc<StdMutex<RuntimeTelemetry>>,
    signaling_circuits: &HashMap<PeerId, Multiaddr>,
) {
    let mut candidates: Vec<Multiaddr> = Vec::new();
    if let Ok(t) = telemetry.lock() {
        for raw in &t.public_addresses {
            if let Ok(ma) = raw.parse::<Multiaddr>() {
                candidates.push(ma);
            }
        }
    }
    for circ in signaling_circuits.values() {
        candidates.push(circ.clone());
    }
    if candidates.is_empty() {
        return;
    }

    if let Ok(value) = sign_peer_presence(
        keypair,
        &candidates,
        INTERNET_PRESENCE_TTL_SECS,
        current_epoch_ms(),
    ) {
        let local_pid = keypair.public().to_peer_id();
        let record = kad::Record {
            key: kad_record_key_for_peer(&local_pid),
            value,
            publisher: Some(local_pid),
            expires: Some(Instant::now() + Duration::from_secs(INTERNET_PRESENCE_TTL_SECS)),
        };
        let _ = swarm
            .behaviour_mut()
            .kad
            .put_record(record, kad::Quorum::One);
    }
    if let Ok(mut t) = telemetry.lock() {
        t.recompute_shareable_addresses(Some(local_peer_id));
    }
}

fn collect_local_presence_candidates(
    telemetry: &Arc<StdMutex<RuntimeTelemetry>>,
    signaling_circuits: &HashMap<PeerId, Multiaddr>,
    allow_private: bool,
) -> Vec<Multiaddr> {
    let mut candidates = Vec::new();
    if let Ok(t) = telemetry.lock() {
        for raw in &t.public_addresses {
            if let Ok(ma) = raw.parse::<Multiaddr>() {
                if !candidates.contains(&ma) {
                    candidates.push(ma);
                }
            }
        }
        if allow_private {
            for raw in &t.listening_addresses {
                if let Ok(ma) = raw.parse::<Multiaddr>() {
                    if !is_relayed_multiaddr(&ma) && !candidates.contains(&ma) {
                        candidates.push(ma);
                    }
                }
            }
        }
    }
    for circ in signaling_circuits.values() {
        if !candidates.contains(circ) {
            candidates.push(circ.clone());
        }
    }
    candidates
}

fn broadcast_presence_status(
    swarm: &mut Swarm<ShadowBehaviour>,
    keypair: &Keypair,
    telemetry: &Arc<StdMutex<RuntimeTelemetry>>,
    signaling_circuits: &HashMap<PeerId, Multiaddr>,
    presence_peers: &HashSet<PeerId>,
    bootstrap_peers: &[(PeerId, Multiaddr)],
    relayed_connections: &HashSet<ConnectionId>,
    raw_peer_connections: &HashMap<PeerId, Vec<(ConnectionId, String)>>,
    status: PresenceStatus,
    allow_private: bool,
) -> Vec<OutboundRequestId> {
    let candidates = if status == PresenceStatus::Online {
        collect_local_presence_candidates(telemetry, signaling_circuits, allow_private)
    } else {
        Vec::new()
    };
    let ttl_secs = if status == PresenceStatus::Online {
        GLOBAL_PRESENCE_TTL_SECS
    } else {
        0
    };
    let Ok(envelope) = sign_presence_envelope(
        keypair,
        &candidates,
        status,
        ttl_secs,
        current_epoch_ms(),
        allow_private,
    ) else {
        return Vec::new();
    };

    let mut targets: Vec<PeerId> = presence_peers.iter().copied().collect();
    for (boot_pid, _) in bootstrap_peers {
        if !targets.contains(boot_pid) && swarm.is_connected(boot_pid) {
            targets.push(*boot_pid);
        }
    }

    let mut sent_ids = Vec::new();
    for peer_id in targets {
        if swarm.is_connected(&peer_id)
            && !peer_has_open_signaling(&peer_id, relayed_connections, raw_peer_connections)
            && find_open_direct_connection(&peer_id, relayed_connections, raw_peer_connections)
                .is_some()
        {
            let rid = swarm
                .behaviour_mut()
                .presence
                .send_request(&peer_id, PresenceWire::Announce { envelope: envelope.clone() });
            sent_ids.push(rid);
        }
    }
    sent_ids
}

fn sync_presence_directories(
    swarm: &mut Swarm<ShadowBehaviour>,
    presence_peers: &HashSet<PeerId>,
    bootstrap_peers: &[(PeerId, Multiaddr)],
    relayed_connections: &HashSet<ConnectionId>,
    raw_peer_connections: &HashMap<PeerId, Vec<(ConnectionId, String)>>,
) {
    let mut targets: Vec<PeerId> = presence_peers.iter().copied().collect();
    for (boot_pid, _) in bootstrap_peers {
        if !targets.contains(boot_pid) && swarm.is_connected(boot_pid) {
            targets.push(*boot_pid);
        }
    }
    for peer_id in targets {
        if swarm.is_connected(&peer_id)
            && !peer_has_open_signaling(&peer_id, relayed_connections, raw_peer_connections)
            && find_open_direct_connection(&peer_id, relayed_connections, raw_peer_connections)
                .is_some()
        {
            swarm
                .behaviour_mut()
                .presence
                .send_request(&peer_id, PresenceWire::FetchDirectory { limit: 200 });
        }
    }
}

fn extract_relay_peer_from_circuit(addr: &Multiaddr) -> Option<PeerId> {
    let mut last_peer: Option<PeerId> = None;
    for proto in addr.iter() {
        match proto {
            Protocol::P2p(pid) => last_peer = Some(pid),
            Protocol::P2pCircuit => return last_peer,
            _ => {}
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn run_swarm_loop(
    mut swarm: Swarm<ShadowBehaviour>,
    keypair: Keypair,
    local_peer_id: String,
    telemetry: Arc<StdMutex<RuntimeTelemetry>>,
    transfers: Arc<StdMutex<TransferRegistry>>,
    messaging: Arc<StdMutex<MessagingRegistry>>,
    approval_timeout: Duration,
    mdns_ttl: Duration,
    _mdns_query_interval: Duration,
    transfer_consent_timeout: Duration,
    mut internet_enabled: bool,
    mut bootstrap_peers: Vec<(PeerId, Multiaddr)>,
    autonat_only_global_ips: bool,
    dcutr_punch_timeout: Duration,
    ready_tx: oneshot::Sender<Result<String, String>>,
    self_cmd_tx: mpsc::Sender<SwarmCommand>,
    shutdown_rx: &mut oneshot::Receiver<()>,
    command_rx: &mut mpsc::Receiver<SwarmCommand>,
) {
    let mut ready_sender = Some(ready_tx);
    let mut pending_dials: HashMap<PeerId, PendingDialAttempt> = HashMap::new();
    let mut pending_post_dcutr_approvals: HashMap<PeerId, PendingPostDcutrApproval> =
        HashMap::new();
    let mut pending_outbound_approvals: HashMap<OutboundRequestId, PendingOutboundApproval> =
        HashMap::new();
    let mut pending_inbound_approvals: HashMap<String, PendingInboundChannel> = HashMap::new();
    let mut pending_control_replies: HashMap<
        OutboundRequestId,
        oneshot::Sender<Result<(), String>>,
    > = HashMap::new();
    let mut pending_dm_replies: HashMap<
        OutboundRequestId,
        oneshot::Sender<Result<(), String>>,
    > = HashMap::new();
    let mut pending_presence_replies: HashMap<
        OutboundRequestId,
        oneshot::Sender<Result<(), String>>,
    > = HashMap::new();
    let mut offline_flush_waiter: Option<(Vec<OutboundRequestId>, oneshot::Sender<()>)> = None;
    let mut presence_dir = PresenceDirectory::default();
    let mut presence_peers: HashSet<PeerId> = HashSet::new();
    let mut pending_kad_lookups: HashMap<
        kad::QueryId,
        (PeerId, Instant, oneshot::Sender<Result<(), String>>, bool),
    > = HashMap::new();
    let mut signaling_listeners: HashMap<PeerId, libp2p::core::transport::ListenerId> =
        HashMap::new();
    let mut signaling_circuits: HashMap<PeerId, Multiaddr> = HashMap::new();
    let mut relayed_connections: HashSet<ConnectionId> = HashSet::new();
    let mut active_signaling_links: HashMap<PeerId, HashSet<ConnectionId>> = HashMap::new();
    let mut nat_punch_established_peers: HashSet<PeerId> = HashSet::new();
    let mut raw_peer_connections: HashMap<PeerId, Vec<(ConnectionId, String)>> = HashMap::new();
    let mut last_presence_publish: Option<Instant> = None;
    let mut last_directory_sync: Option<Instant> = None;
    let mut pending_closes: Vec<(ConnectionId, Instant)> = Vec::new();
    let mut locally_closed_connections: HashSet<ConnectionId> = HashSet::new();
    let mut locally_disconnected_peers: HashSet<PeerId> = HashSet::new();
    let mut next_request_seq: u64 = 1;
    let mut sweep_interval = tokio::time::interval(Duration::from_millis(100));

    if internet_enabled {
        apply_bootstrap_configuration(
            &mut swarm,
            &telemetry,
            true,
            &bootstrap_peers,
            &mut signaling_listeners,
            &mut signaling_circuits,
            &mut active_signaling_links,
            &relayed_connections,
            &raw_peer_connections,
            &mut locally_closed_connections,
        );
    }

    loop {
        tokio::select! {
            _ = &mut *shutdown_rx => {
                let sig_peers: Vec<PeerId> = active_signaling_links.keys().copied().collect();
                for pid in sig_peers {
                    close_signaling_links_for_peer(
                        &mut swarm,
                        pid,
                        &relayed_connections,
                        &raw_peer_connections,
                        &mut active_signaling_links,
                        &mut locally_closed_connections,
                    );
                }
                for (_, attempt) in pending_dials.drain() {
                    let _ = attempt.reply.send(Err("Node stopped during connection attempt.".to_string()));
                }
                for (_, post) in pending_post_dcutr_approvals.drain() {
                    if let Some(tx) = post.reply {
                        let _ = tx.send(Err("Node stopped after NAT hole punch.".to_string()));
                    }
                }
                for (_, pending) in pending_outbound_approvals.drain() {
                    let _ = pending.reply.send(Err("Node stopped during approval.".to_string()));
                }
                for (_, tx) in pending_control_replies.drain() {
                    let _ = tx.send(Err("Node stopped.".to_string()));
                }
                for (_, tx) in pending_dm_replies.drain() {
                    let _ = tx.send(Err("Node stopped.".to_string()));
                }
                for (_, tx) in pending_presence_replies.drain() {
                    let _ = tx.send(Err("Node stopped.".to_string()));
                }
                if let Some((_, tx)) = offline_flush_waiter.take() {
                    let _ = tx.send(());
                }
                for (_, (_, _, tx, _)) in pending_kad_lookups.drain() {
                    let _ = tx.send(Err("Node stopped during DHT lookup.".to_string()));
                }
                break;
            }
            _ = sweep_interval.tick() => {
                let now = Instant::now();

                let mut still_waiting = Vec::new();
                for (conn_id, close_at) in pending_closes.drain(..) {
                    if now >= close_at {
                        locally_closed_connections.insert(conn_id);
                        let _ = swarm.close_connection(conn_id);
                    } else {
                        still_waiting.push((conn_id, close_at));
                    }
                }
                pending_closes = still_waiting;

                // Step 3 -> Step 4: If direct TCP dial stalls, open ephemeral Circuit Relay v2
                // signaling strictly to coordinate DCUtR NAT hole punching.
                let timed_out_direct_peers: Vec<PeerId> = pending_dials
                    .iter()
                    .filter(|(_, a)| {
                        matches!(
                            a.phase,
                            DialPhase::DirectFirst {
                                direct_deadline: Some(d),
                                ref signaling_addrs,
                            } if !signaling_addrs.is_empty() && now >= d
                        )
                    })
                    .map(|(pid, _)| *pid)
                    .collect();
                for pid in timed_out_direct_peers {
                    if let Some(attempt) = pending_dials.remove(&pid) {
                        if let DialPhase::DirectFirst { mut signaling_addrs, .. } = attempt.phase {
                            let addrs = std::mem::take(&mut signaling_addrs);
                            start_signaling_for_dcutr(
                                &mut swarm,
                                &telemetry,
                                &local_peer_id,
                                pid,
                                addrs,
                                dcutr_punch_timeout,
                                attempt.require_connection_approval,
                                "DirectTimedOutCoordinatingNatTraversal",
                                "Direct TCP timed out; opening ephemeral signaling channel for DCUtR hole punch".to_string(),
                                &mut pending_dials,
                                attempt.reply,
                            );
                        }
                    }
                }

                // Step 6: Abort and clean up stalled DCUtR hole punching (NEVER fall back to relay).
                let timed_out_dcutr_peers: Vec<PeerId> = pending_dials
                    .iter()
                    .filter(|(_, a)| {
                        matches!(
                            a.phase,
                            DialPhase::SignalingForDcutr { dcutr_deadline } if now >= dcutr_deadline
                        )
                    })
                    .map(|(pid, _)| *pid)
                    .collect();
                for pid in timed_out_dcutr_peers {
                    if let Some(attempt) = pending_dials.remove(&pid) {
                        let peer_str = pid.to_string();
                        let now_ms = current_epoch_ms();
                        close_signaling_links_for_peer(
                            &mut swarm,
                            pid,
                            &relayed_connections,
                            &raw_peer_connections,
                            &mut active_signaling_links,
                            &mut locally_closed_connections,
                        );
                        nat_punch_established_peers.remove(&pid);
                        if !telemetry
                            .lock()
                            .ok()
                            .is_some_and(|t| t.active_connections.contains_key(&peer_str))
                        {
                            swarm.behaviour_mut().keepalive.set_approved(pid, false);
                            swarm.behaviour_mut().file_stream.set_peer_approved(pid, false);
                        }
                        let msg = "NAT traversal timed out waiting for direct peer hole punch; temporary signaling circuit closed (relayed file transfers are not permitted).".to_string();
                        if let Ok(mut t) = telemetry.lock() {
                            t.record_dcutr_failure(&peer_str, msg.clone(), now_ms);
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_str),
                                connection_id: None,
                                remote_address: None,
                                discovery_generation: None,
                                event_type: "DcutrTimedOutSignalingClosed".to_string(),
                                connection_state: "DirectConnectionFailed".to_string(),
                                request_id: None,
                                approval_deadline_ms: None,
                                reason: Some(msg.clone()),
                                initiator: Some("system".to_string()),
                            });
                        }
                        let _ = attempt.reply.send(Err(msg));
                    }
                }

                // Defensive check: if signaling links closed cleanly (or timed out waiting for close),
                // ensure post-DCUtR direct approval either proceeds or fails cleanly without hanging.
                let stalled_post_dcutr: Vec<PeerId> = pending_post_dcutr_approvals
                    .iter()
                    .filter(|(pid, post)| {
                        !peer_has_open_signaling(pid, &relayed_connections, &raw_peer_connections)
                            || now.saturating_duration_since(post.started_at) >= Duration::from_secs(3)
                    })
                    .map(|(pid, _)| *pid)
                    .collect();
                for pid in stalled_post_dcutr {
                    if peer_has_open_signaling(&pid, &relayed_connections, &raw_peer_connections) {
                        if let Some(post) = pending_post_dcutr_approvals.remove(&pid) {
                            close_signaling_links_for_peer(
                                &mut swarm,
                                pid,
                                &relayed_connections,
                                &raw_peer_connections,
                                &mut active_signaling_links,
                                &mut locally_closed_connections,
                            );
                            locally_closed_connections.insert(post.direct_conn_id);
                            let _ = swarm.close_connection(post.direct_conn_id);
                            let msg = "Temporary signaling circuit failed to close cleanly before Stage 2.4 peer approval.".to_string();
                            if let Ok(mut t) = telemetry.lock() {
                                t.record_connection_failed(&pid.to_string(), msg.clone(), current_epoch_ms());
                            }
                            if let Some(tx) = post.reply {
                                let _ = tx.send(Err(msg));
                            }
                        }
                    } else {
                        maybe_start_post_dcutr_approval(
                            pid,
                            &mut swarm,
                            &telemetry,
                            &local_peer_id,
                            &relayed_connections,
                            &raw_peer_connections,
                            &mut pending_post_dcutr_approvals,
                            &mut pending_outbound_approvals,
                        );
                    }
                }

                // Expire timed-out Kademlia DHT peer lookups
                let expired_kad_ids: Vec<kad::QueryId> = pending_kad_lookups
                    .iter()
                    .filter(|(_, (_, deadline, _, _))| now >= *deadline)
                    .map(|(qid, _)| *qid)
                    .collect();
                for qid in expired_kad_ids {
                    if let Some((pid, _, reply, found)) = pending_kad_lookups.remove(&qid) {
                        if !found {
                            let _ = reply.send(Err(format!(
                                "No signed presence record found in Kademlia DHT for peer {pid}."
                            )));
                        }
                    }
                }

                // Periodically refresh our signed presence record in Kademlia & Presence Directory while internet is active
                if internet_enabled
                    && last_presence_publish.is_none_or(|t| now.saturating_duration_since(t) >= PRESENCE_REPUBLISH_INTERVAL)
                {
                    publish_signed_presence(
                        &mut swarm,
                        &keypair,
                        &local_peer_id,
                        &telemetry,
                        &signaling_circuits,
                    );
                    let _ = broadcast_presence_status(
                        &mut swarm,
                        &keypair,
                        &telemetry,
                        &signaling_circuits,
                        &presence_peers,
                        &bootstrap_peers,
                        &relayed_connections,
                        &raw_peer_connections,
                        PresenceStatus::Online,
                        !autonat_only_global_ips,
                    );
                    last_presence_publish = Some(now);
                }

                // Periodically sync global online presence directories from connected bootstrap & mesh peers
                if internet_enabled
                    && last_directory_sync.is_none_or(|t| now.saturating_duration_since(t) >= DIRECTORY_SYNC_INTERVAL)
                {
                    sync_presence_directories(
                        &mut swarm,
                        &presence_peers,
                        &bootstrap_peers,
                        &relayed_connections,
                        &raw_peer_connections,
                    );
                    last_directory_sync = Some(now);
                }

                let now_ms_tick = current_epoch_ms();
                let _ = presence_dir.prune_expired(now_ms_tick);

                // Expire stale mDNS & internet discovered entries (fallback if goodbye packet not supported)
                if let Ok(mut t) = telemetry.lock() {
                    t.expire_stale_discovered_peers_logged(
                        now,
                        Some(&local_peer_id),
                        now_ms_tick,
                    );
                }

                // Expire incoming peer connection approval requests
                let expired_ids: Vec<String> = pending_inbound_approvals
                    .iter()
                    .filter(|(_, item)| now >= item.expires_at)
                    .map(|(id, _)| id.clone())
                    .collect();

                for req_id in expired_ids {
                    if let Some(expired) = pending_inbound_approvals.remove(&req_id) {
                        let _ = swarm
                            .behaviour_mut()
                            .approval
                            .send_response(expired.channel, ApprovalResponse::TimedOut);

                        let peer_str = expired.peer_id.to_string();
                        let conn_str = expired.connection_id.to_string();
                        let now_ms = current_epoch_ms();

                        if let Ok(mut t) = telemetry.lock() {
                            t.pending_requests.remove(&req_id);
                            t.unapproved_connections.remove(&conn_str);
                            t.record_connection_failed(
                                &peer_str,
                                "Approval request expired.".to_string(),
                                now_ms,
                            );
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_str),
                                connection_id: Some(conn_str),
                                remote_address: None,
                                discovery_generation: None,
                                event_type: "ApprovalTimedOut".to_string(),
                                connection_state: "Failed".to_string(),
                                request_id: Some(req_id),
                                approval_deadline_ms: Some(expired.expires_at_ms),
                                reason: Some("Approval request expired.".to_string()),
                                initiator: Some("system".to_string()),
                            });
                        }
                        pending_closes.push((expired.connection_id, now + Duration::from_millis(60)));
                    }
                }

                // Expire timed-out incoming file transfer consent requests
                let expired_transfers: Vec<(String, String)> = if let Ok(mut tr) = transfers.lock() {
                    let expired: Vec<(String, String)> = tr
                        .pending_incoming
                        .iter()
                        .filter(|(_, item)| now >= item.expires_at)
                        .map(|(id, item)| (id.clone(), item.peer_id.clone()))
                        .collect();
                    for (tid, _) in &expired {
                        tr.set_terminal_status(
                            tid,
                            TransferStatus::Failed,
                            VerificationStatus::NotApplicable,
                            None,
                            None,
                            Some("Incoming transfer request timed out.".to_string()),
                        );
                    }
                    expired
                } else {
                    Vec::new()
                };

                for (tid, peer_str) in expired_transfers {
                    if let Ok(peer) = PeerId::from_str(&peer_str) {
                        if find_open_direct_connection(&peer, &relayed_connections, &raw_peer_connections).is_some()
                            && !peer_has_open_signaling(&peer, &relayed_connections, &raw_peer_connections)
                        {
                            swarm.behaviour_mut().peer_control.send_request(
                                &peer,
                                PeerControlMessage::TransferDecision {
                                    transfer_id: tid,
                                    accepted: false,
                                    reason: Some("Transfer consent request timed out.".to_string()),
                                },
                            );
                        }
                    }
                }
            }
            Some(cmd) = command_rx.recv() => {
                match cmd {
                    SwarmCommand::DialPeer {
                        peer_id,
                        direct_addresses,
                        signaling_addresses,
                        require_connection_approval,
                        reply,
                    } => {
                        let peer_str = peer_id.to_string();
                        let already_approved = telemetry
                            .lock()
                            .ok()
                            .is_some_and(|t| t.active_connections.contains_key(&peer_str));
                        if require_connection_approval && already_approved {
                            let _ = reply.send(Err(
                                NetworkError::DuplicateConnection("Peer is already connected.".to_string()).to_string()
                            ));
                            continue;
                        }
                        if pending_dials.contains_key(&peer_id)
                            || pending_post_dcutr_approvals.contains_key(&peer_id)
                            || pending_outbound_approvals.values().any(|p| p.peer_id == peer_id)
                        {
                            let _ = reply.send(Err(
                                NetworkError::DuplicateConnection("Connection attempt already in progress.".to_string()).to_string()
                            ));
                            continue;
                        }

                        // Ensure no temporary signaling circuit is kept open before dialing or approving directly.
                        if peer_has_open_signaling(&peer_id, &relayed_connections, &raw_peer_connections) {
                            close_signaling_links_for_peer(
                                &mut swarm,
                                peer_id,
                                &relayed_connections,
                                &raw_peer_connections,
                                &mut active_signaling_links,
                                &mut locally_closed_connections,
                            );
                        }

                        if !peer_has_open_signaling(&peer_id, &relayed_connections, &raw_peer_connections) {
                            if let Some((conn_id, remote_addr)) = find_open_direct_connection(
                                &peer_id,
                                &relayed_connections,
                                &raw_peer_connections,
                            ) {
                                if !require_connection_approval {
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.clear_peer_unreachable(&peer_str);
                                    }
                                    let _ = reply.send(Ok(()));
                                    continue;
                                }
                                let req_id = swarm
                                    .behaviour_mut()
                                    .approval
                                    .send_request(&peer_id, ApprovalRequest { protocol_version: 1 });
                                if let Ok(mut t) = telemetry.lock() {
                                    t.mark_pending_approval(&peer_str, Some(remote_addr.clone()), current_epoch_ms());
                                }
                                pending_outbound_approvals.insert(
                                    req_id,
                                    PendingOutboundApproval {
                                        peer_id,
                                        connection_id: conn_id,
                                        remote_address: remote_addr,
                                        reply,
                                    },
                                );
                                continue;
                            }
                        }

                        if !direct_addresses.is_empty() {
                            let first = direct_addresses[0].clone();
                            let now_ms = current_epoch_ms();
                            if let Ok(mut t) = telemetry.lock() {
                                t.mark_connecting(&peer_str, Some(first.to_string()), now_ms);
                                t.nat_traversal_summary = format!("Attempting direct P2P TCP connection to {peer_id}");
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: now_ms,
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(peer_str.clone()),
                                    connection_id: None,
                                    remote_address: Some(first.to_string()),
                                    discovery_generation: None,
                                    event_type: "DirectDialInitiated".to_string(),
                                    connection_state: "AttemptingDirectConnection".to_string(),
                                    request_id: None,
                                    approval_deadline_ms: None,
                                    reason: Some(format!("Direct dial attempt first: {first}")),
                                    initiator: Some("local".to_string()),
                                });
                            }

                            let dial_opts = DialOpts::peer_id(peer_id)
                                .addresses(direct_addresses)
                                .condition(PeerCondition::Disconnected)
                                .allocate_new_port()
                                .build();
                            let dial_conn_id = dial_opts.connection_id();

                            match swarm.dial(dial_opts) {
                                Ok(()) => {
                                    let direct_deadline = if !signaling_addresses.is_empty() {
                                        Some(Instant::now() + DIRECT_DIAL_FALLBACK_TIMEOUT)
                                    } else {
                                        None
                                    };
                                    pending_dials.insert(
                                        peer_id,
                                        PendingDialAttempt {
                                            current_dial_id: dial_conn_id,
                                            require_connection_approval,
                                            phase: DialPhase::DirectFirst {
                                                signaling_addrs: signaling_addresses,
                                                direct_deadline,
                                            },
                                            reply,
                                        },
                                    );
                                }
                                Err(err) => {
                                    let msg = format_dial_error(&err, Some(&peer_id));
                                    if !signaling_addresses.is_empty() {
                                        start_signaling_for_dcutr(
                                            &mut swarm,
                                            &telemetry,
                                            &local_peer_id,
                                            peer_id,
                                            signaling_addresses,
                                            dcutr_punch_timeout,
                                            require_connection_approval,
                                            "DirectFailedCoordinatingNatTraversal",
                                            format!("Direct dial error ({msg}); opening ephemeral signaling for DCUtR"),
                                            &mut pending_dials,
                                            reply,
                                        );
                                    } else {
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_connection_failed(&peer_str, msg.clone(), now_ms);
                                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                                timestamp_ms: now_ms,
                                                local_peer_id: local_peer_id.clone(),
                                                remote_peer_id: Some(peer_str),
                                                connection_id: None,
                                                remote_address: None,
                                                discovery_generation: None,
                                                event_type: "DialFailure".to_string(),
                                                connection_state: "DirectConnectionFailed".to_string(),
                                                request_id: None,
                                                approval_deadline_ms: None,
                                                reason: Some(msg.clone()),
                                                initiator: Some("local".to_string()),
                                            });
                                        }
                                        let _ = reply.send(Err(msg));
                                    }
                                }
                            }
                        } else if !signaling_addresses.is_empty() {
                            start_signaling_for_dcutr(
                                &mut swarm,
                                &telemetry,
                                &local_peer_id,
                                peer_id,
                                signaling_addresses,
                                dcutr_punch_timeout,
                                require_connection_approval,
                                "CoordinatingNatTraversalDial",
                                "Peer has no reachable public TCP address; opening ephemeral DCUtR signaling circuit".to_string(),
                                &mut pending_dials,
                                reply,
                            );
                        } else {
                            let msg = NetworkError::PeerNotDiscovered(peer_str).to_string();
                            let _ = reply.send(Err(msg));
                        }
                    }
                    SwarmCommand::AcceptRequest { request_id, reply } => {
                        let Some(pending) = pending_inbound_approvals.remove(&request_id) else {
                            let _ = reply.send(Err(
                                NetworkError::ApprovalRequestNotFound(request_id).to_string()
                            ));
                            continue;
                        };

                        if relayed_connections.contains(&pending.connection_id)
                            || pending.remote_address.contains("/p2p-circuit")
                        {
                            let _ = swarm.behaviour_mut().approval.send_response(
                                pending.channel,
                                ApprovalResponse::Rejected {
                                    reason: "Security violation: relayed signaling circuits cannot be approved."
                                        .to_string(),
                                },
                            );
                            locally_closed_connections.insert(pending.connection_id);
                            let _ = swarm.close_connection(pending.connection_id);
                            if let Ok(mut t) = telemetry.lock() {
                                t.pending_requests.remove(&request_id);
                            }
                            let _ = reply.send(Err(
                                "Refused to approve non-direct connection.".to_string(),
                            ));
                            continue;
                        }

                        if Instant::now() >= pending.expires_at {
                            let _ = swarm
                                .behaviour_mut()
                                .approval
                                .send_response(pending.channel, ApprovalResponse::TimedOut);
                            pending_closes.push((pending.connection_id, Instant::now() + Duration::from_millis(60)));
                            if let Ok(mut t) = telemetry.lock() {
                                t.pending_requests.remove(&request_id);
                            }
                            let _ = reply.send(Err("Approval request expired.".to_string()));
                            continue;
                        }

                        // Ensure no temporary DCUtR signaling link lingers on this peer after direct approval.
                        close_signaling_links_for_peer(
                            &mut swarm,
                            pending.peer_id,
                            &relayed_connections,
                            &raw_peer_connections,
                            &mut active_signaling_links,
                            &mut locally_closed_connections,
                        );

                        if swarm
                            .behaviour_mut()
                            .approval
                            .send_response(pending.channel, ApprovalResponse::Accepted)
                            .is_err()
                        {
                            if let Ok(mut t) = telemetry.lock() {
                                t.pending_requests.remove(&request_id);
                            }
                            let _ = reply.send(Err("Remote peer disconnected before approval.".to_string()));
                            continue;
                        }

                        swarm.behaviour_mut().keepalive.set_approved(pending.peer_id, true);
                        swarm.behaviour_mut().file_stream.set_peer_approved(pending.peer_id, true);

                        let now_ms = current_epoch_ms();
                        let peer_str = pending.peer_id.to_string();
                        let conn_str = pending.connection_id.to_string();
                        let via_nat_punch = nat_punch_established_peers.contains(&pending.peer_id);
                        let diag = if via_nat_punch {
                            Some("Direct P2P TCP verified after DCUtR hole punch; temporary signaling circuit closed.".to_string())
                        } else {
                            None
                        };
                        if let Ok(mut t) = telemetry.lock() {
                            t.pending_requests.remove(&request_id);
                            if let Err(err) = t.record_approved_direct_connection(
                                &peer_str,
                                &conn_str,
                                pending.remote_address,
                                false,
                                via_nat_punch,
                                diag,
                                now_ms,
                            ) {
                                let _ = reply.send(Err(err));
                                continue;
                            }
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_str),
                                connection_id: Some(conn_str),
                                remote_address: None,
                                discovery_generation: None,
                                event_type: "ApprovalAccepted".to_string(),
                                connection_state: "ConnectedDirectly".to_string(),
                                request_id: Some(request_id),
                                approval_deadline_ms: Some(pending.expires_at_ms),
                                reason: Some("Approval response sent over direct TCP: Accepted".to_string()),
                                initiator: Some("local".to_string()),
                            });
                        }
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::RejectRequest { request_id, reply } => {
                        let Some(pending) = pending_inbound_approvals.remove(&request_id) else {
                            let _ = reply.send(Err(
                                NetworkError::ApprovalRequestNotFound(request_id).to_string()
                            ));
                            continue;
                        };

                        let _ = swarm.behaviour_mut().approval.send_response(
                            pending.channel,
                            ApprovalResponse::Rejected {
                                reason: "Remote peer rejected the request.".to_string(),
                            },
                        );

                        swarm.behaviour_mut().keepalive.set_approved(pending.peer_id, false);
                        swarm.behaviour_mut().file_stream.set_peer_approved(pending.peer_id, false);

                        let now_ms = current_epoch_ms();
                        let peer_str = pending.peer_id.to_string();
                        let conn_str = pending.connection_id.to_string();
                        if let Ok(mut t) = telemetry.lock() {
                            t.pending_requests.remove(&request_id);
                            t.unapproved_connections.remove(&conn_str);
                            t.record_connection_rejected(
                                &peer_str,
                                "Connection rejected by local user.".to_string(),
                                now_ms,
                            );
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_str),
                                connection_id: Some(conn_str),
                                remote_address: None,
                                discovery_generation: None,
                                event_type: "ApprovalRejected".to_string(),
                                connection_state: "Rejected".to_string(),
                                request_id: Some(request_id),
                                approval_deadline_ms: Some(pending.expires_at_ms),
                                reason: Some("Approval response sent: Rejected".to_string()),
                                initiator: Some("local".to_string()),
                            });
                        }

                        nat_punch_established_peers.remove(&pending.peer_id);
                        close_signaling_links_for_peer(
                            &mut swarm,
                            pending.peer_id,
                            &relayed_connections,
                            &raw_peer_connections,
                            &mut active_signaling_links,
                            &mut locally_closed_connections,
                        );
                        locally_disconnected_peers.insert(pending.peer_id);
                        pending_closes.push((pending.connection_id, Instant::now() + Duration::from_millis(60)));
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::DisconnectPeer { peer_id, reply } => {
                        swarm.behaviour_mut().keepalive.set_approved(peer_id, false);
                        swarm.behaviour_mut().file_stream.set_peer_approved(peer_id, false);
                        nat_punch_established_peers.remove(&peer_id);
                        close_signaling_links_for_peer(
                            &mut swarm,
                            peer_id,
                            &relayed_connections,
                            &raw_peer_connections,
                            &mut active_signaling_links,
                            &mut locally_closed_connections,
                        );
                        if let Some(attempt) = pending_dials.remove(&peer_id) {
                            let _ = attempt.reply.send(Err("Connection cancelled by user.".to_string()));
                        }
                        if let Some(post) = pending_post_dcutr_approvals.remove(&peer_id) {
                            if let Some(tx) = post.reply {
                                let _ = tx.send(Err("Connection cancelled by user.".to_string()));
                            }
                        }
                        if !swarm.is_connected(&peer_id) {
                            let _ = reply.send(Err("Peer is not currently connected.".to_string()));
                            continue;
                        }
                        locally_disconnected_peers.insert(peer_id);
                        match swarm.disconnect_peer_id(peer_id) {
                            Ok(()) => {
                                let _ = reply.send(Ok(()));
                            }
                            Err(()) => {
                                locally_disconnected_peers.remove(&peer_id);
                                let _ = reply.send(Err("Failed to disconnect peer.".to_string()));
                            }
                        }
                    }
                    SwarmCommand::SetDiscovery {
                        enabled,
                        generation,
                        reply,
                    } => {
                        let now_ms = current_epoch_ms();
                        if enabled {
                            match swarm.behaviour_mut().mdns.enable(generation) {
                                Ok(()) => {
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.set_local_discovery_started(
                                            &local_peer_id,
                                            generation,
                                            now_ms,
                                            "Enabled local mDNS discovery",
                                        );
                                    }
                                    let _ = reply.send(Ok(()));
                                }
                                Err(err) => {
                                    let _ = reply.send(Err(err));
                                }
                            }
                        } else {
                            swarm.behaviour_mut().mdns.disable_and_goodbye().await;
                            let approved_direct_peers: Vec<PeerId> = {
                                let t_guard = telemetry.lock().ok();
                                swarm
                                    .connected_peers()
                                    .copied()
                                    .filter(|peer| {
                                        let peer_str = peer.to_string();
                                        t_guard.as_ref().is_some_and(|t| {
                                            t.active_connections.contains_key(&peer_str)
                                                && !t.is_infrastructure_peer(&peer_str)
                                        }) && find_open_direct_connection(
                                            peer,
                                            &relayed_connections,
                                            &raw_peer_connections,
                                        )
                                        .is_some()
                                            && !peer_has_open_signaling(
                                                peer,
                                                &relayed_connections,
                                                &raw_peer_connections,
                                            )
                                    })
                                    .collect()
                            };
                            for peer in approved_direct_peers {
                                let peer_str = peer.to_string();
                                swarm.behaviour_mut().peer_control.send_request(
                                    &peer,
                                    PeerControlMessage::DiscoveryWithdrawn {
                                        generation: Some(generation),
                                    },
                                );
                                if let Ok(mut t) = telemetry.lock() {
                                    t.push_lifecycle_log(ConnectionLifecycleLog {
                                        timestamp_ms: now_ms,
                                        local_peer_id: local_peer_id.clone(),
                                        remote_peer_id: Some(peer_str),
                                        connection_id: None,
                                        remote_address: None,
                                        discovery_generation: Some(generation),
                                        event_type: "DiscoveryWithdrawalSent".to_string(),
                                        connection_state: "Inactive".to_string(),
                                        request_id: None,
                                        approval_deadline_ms: None,
                                        reason: Some(
                                            "Sent PeerControl DiscoveryWithdrawn and mDNS goodbye"
                                                .to_string(),
                                        ),
                                        initiator: Some("local".to_string()),
                                    });
                                }
                            }
                            if let Ok(mut t) = telemetry.lock() {
                                if t.local_discovery_active || !t.discovered_peers.is_empty() {
                                    t.set_local_discovery_stopped(
                                        &local_peer_id,
                                        generation,
                                        now_ms,
                                        "Local mDNS discovery stopped cleanly",
                                    );
                                }
                            }
                            let _ = reply.send(Ok(()));
                        }
                    }
                    SwarmCommand::SetInternetConnectivity { enabled, reply } => {
                        internet_enabled = enabled;
                        let now_ms = current_epoch_ms();
                        if enabled {
                            if let Ok(mut t) = telemetry.lock() {
                                t.set_internet_connectivity_enabled(
                                    &local_peer_id,
                                    now_ms,
                                    "Enabled Internet-wide P2P connectivity",
                                );
                            }
                            apply_bootstrap_configuration(
                                &mut swarm,
                                &telemetry,
                                true,
                                &bootstrap_peers,
                                &mut signaling_listeners,
                                &mut signaling_circuits,
                                &mut active_signaling_links,
                                &relayed_connections,
                                &raw_peer_connections,
                                &mut locally_closed_connections,
                            );
                            publish_signed_presence(
                                &mut swarm,
                                &keypair,
                                &local_peer_id,
                                &telemetry,
                                &signaling_circuits,
                            );
                            last_presence_publish = Some(Instant::now());
                        } else {
                            apply_bootstrap_configuration(
                                &mut swarm,
                                &telemetry,
                                false,
                                &bootstrap_peers,
                                &mut signaling_listeners,
                                &mut signaling_circuits,
                                &mut active_signaling_links,
                                &relayed_connections,
                                &raw_peer_connections,
                                &mut locally_closed_connections,
                            );
                            if let Ok(mut t) = telemetry.lock() {
                                t.set_internet_connectivity_disabled(
                                    &local_peer_id,
                                    now_ms,
                                    "Disabled Internet-wide P2P connectivity",
                                );
                            }
                        }
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::UpdateBootstrapConfig {
                        bootstrap_peers: new_boot,
                        reply,
                    } => {
                        for (pid, _) in &bootstrap_peers {
                            swarm.behaviour_mut().keepalive.set_infrastructure(*pid, false);
                            swarm.behaviour_mut().autonat.remove_server(pid);
                        }
                        bootstrap_peers = new_boot;
                        if let Ok(mut t) = telemetry.lock() {
                            t.sync_configured_bootstrap(&bootstrap_peers);
                        }
                        if internet_enabled {
                            apply_bootstrap_configuration(
                                &mut swarm,
                                &telemetry,
                                true,
                                &bootstrap_peers,
                                &mut signaling_listeners,
                                &mut signaling_circuits,
                                &mut active_signaling_links,
                                &relayed_connections,
                                &raw_peer_connections,
                                &mut locally_closed_connections,
                            );
                            publish_signed_presence(
                                &mut swarm,
                                &keypair,
                                &local_peer_id,
                                &telemetry,
                                &signaling_circuits,
                            );
                        }
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::LookupPeer { peer_id, reply } => {
                        let key = kad_record_key_for_peer(&peer_id);
                        let qid = swarm.behaviour_mut().kad.get_record(key);
                        pending_kad_lookups.insert(
                            qid,
                            (peer_id, Instant::now() + DHT_LOOKUP_TIMEOUT, reply, false),
                        );
                    }
                    SwarmCommand::RefreshInternetConnectivity { reply } => {
                        if internet_enabled {
                            apply_bootstrap_configuration(
                                &mut swarm,
                                &telemetry,
                                true,
                                &bootstrap_peers,
                                &mut signaling_listeners,
                                &mut signaling_circuits,
                                &mut active_signaling_links,
                                &relayed_connections,
                                &raw_peer_connections,
                                &mut locally_closed_connections,
                            );
                            publish_signed_presence(
                                &mut swarm,
                                &keypair,
                                &local_peer_id,
                                &telemetry,
                                &signaling_circuits,
                            );
                            let _ = broadcast_presence_status(
                                &mut swarm,
                                &keypair,
                                &telemetry,
                                &signaling_circuits,
                                &presence_peers,
                                &bootstrap_peers,
                                &relayed_connections,
                                &raw_peer_connections,
                                PresenceStatus::Online,
                                !autonat_only_global_ips,
                            );
                            sync_presence_directories(
                                &mut swarm,
                                &presence_peers,
                                &bootstrap_peers,
                                &relayed_connections,
                                &raw_peer_connections,
                            );
                            last_presence_publish = Some(Instant::now());
                            last_directory_sync = Some(Instant::now());
                        }
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::SyncGlobalPresence { reply } => {
                        if internet_enabled {
                            apply_bootstrap_configuration(
                                &mut swarm,
                                &telemetry,
                                true,
                                &bootstrap_peers,
                                &mut signaling_listeners,
                                &mut signaling_circuits,
                                &mut active_signaling_links,
                                &relayed_connections,
                                &raw_peer_connections,
                                &mut locally_closed_connections,
                            );
                            publish_signed_presence(
                                &mut swarm,
                                &keypair,
                                &local_peer_id,
                                &telemetry,
                                &signaling_circuits,
                            );
                            let _ = broadcast_presence_status(
                                &mut swarm,
                                &keypair,
                                &telemetry,
                                &signaling_circuits,
                                &presence_peers,
                                &bootstrap_peers,
                                &relayed_connections,
                                &raw_peer_connections,
                                PresenceStatus::Online,
                                !autonat_only_global_ips,
                            );
                            sync_presence_directories(
                                &mut swarm,
                                &presence_peers,
                                &bootstrap_peers,
                                &relayed_connections,
                                &raw_peer_connections,
                            );
                            last_presence_publish = Some(Instant::now());
                            last_directory_sync = Some(Instant::now());
                        }
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::PublishOfflineNow { reply } => {
                        let ids = broadcast_presence_status(
                            &mut swarm,
                            &keypair,
                            &telemetry,
                            &signaling_circuits,
                            &presence_peers,
                            &bootstrap_peers,
                            &relayed_connections,
                            &raw_peer_connections,
                            PresenceStatus::Offline,
                            !autonat_only_global_ips,
                        );
                        if ids.is_empty() {
                            let _ = reply.send(());
                        } else {
                            if let Some((_, prev)) = offline_flush_waiter.take() {
                                let _ = prev.send(());
                            }
                            offline_flush_waiter = Some((ids, reply));
                        }
                    }
                    SwarmCommand::PromoteDirectMessagingPeer { peer_id, reply } => {
                        let promoted = if !peer_has_open_signaling(
                            &peer_id,
                            &relayed_connections,
                            &raw_peer_connections,
                        ) && find_open_direct_connection(
                            &peer_id,
                            &relayed_connections,
                            &raw_peer_connections,
                        )
                        .is_some()
                        {
                            swarm.behaviour_mut().keepalive.set_approved(peer_id, true);
                            if let Ok(mut t) = telemetry.lock() {
                                let ps = peer_id.to_string();
                                t.direct_messaging_peers.insert(ps.clone());
                                t.clear_peer_unreachable(&ps);
                                t.bump_status_version();
                            }
                            true
                        } else {
                            false
                        };
                        let _ = reply.send(promoted);
                    }
                    SwarmCommand::SendPeerControl { peer_id, message, reply } => {
                        if peer_has_open_signaling(&peer_id, &relayed_connections, &raw_peer_connections)
                            || find_open_direct_connection(&peer_id, &relayed_connections, &raw_peer_connections).is_none()
                        {
                            let _ = reply.send(Err(
                                "Peer control messages require an active direct P2P TCP connection and are blocked on signaling circuits."
                                    .to_string(),
                            ));
                            continue;
                        }
                        let req_id = swarm
                            .behaviour_mut()
                            .peer_control
                            .send_request(&peer_id, message);
                        pending_control_replies.insert(req_id, reply);
                    }
                    SwarmCommand::SendDirectMessage { peer_id, message, reply } => {
                        if peer_has_open_signaling(&peer_id, &relayed_connections, &raw_peer_connections)
                            || find_open_direct_connection(&peer_id, &relayed_connections, &raw_peer_connections).is_none()
                        {
                            let _ = reply.send(Err(
                                "Direct messages require an active direct P2P TCP connection and are blocked on signaling circuits."
                                    .to_string(),
                            ));
                            continue;
                        }
                        let req_id = swarm
                            .behaviour_mut()
                            .direct_messaging
                            .send_request(&peer_id, message);
                        pending_dm_replies.insert(req_id, reply);
                    }
                    #[cfg(test)]
                    SwarmCommand::InjectPunchCandidateForTest { reply } => {
                        use libp2p::swarm::{FromSwarm, NetworkBehaviour, NewExternalAddrCandidate};
                        let listen_addrs: Vec<String> = telemetry
                            .lock()
                            .ok()
                            .map(|t| t.listening_addresses.clone())
                            .unwrap_or_default();
                        for raw in listen_addrs {
                            let rewritten = raw
                                .replace("/ip4/0.0.0.0/", "/ip4/127.0.0.1/")
                                .replace("/ip6/::/", "/ip6/::1/");
                            if let Ok(ma) = rewritten.parse::<Multiaddr>() {
                                swarm.behaviour_mut().dcutr.on_swarm_event(
                                    FromSwarm::NewExternalAddrCandidate(NewExternalAddrCandidate {
                                        addr: &ma,
                                    }),
                                );
                            }
                        }
                        let _ = reply.send(());
                    }
                }
            }
            event = swarm.select_next_some() => {
                match event {
                    SwarmEvent::NewListenAddr { address, .. } => {
                        let addr_str = address.to_string();
                        if is_relayed_multiaddr(&address) {
                            if let Some(boot_pid) = extract_relay_peer_from_circuit(&address) {
                                let full_circ = ensure_peer_p2p_suffix(
                                    &address,
                                    keypair.public().to_peer_id(),
                                );
                                signaling_circuits.insert(boot_pid, full_circ);
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_bootstrap_status(
                                        &boot_pid.to_string(),
                                        InfrastructureStatus::Connected,
                                        Some(true),
                                        None,
                                    );
                                }
                                if internet_enabled {
                                    publish_signed_presence(
                                        &mut swarm,
                                        &keypair,
                                        &local_peer_id,
                                        &telemetry,
                                        &signaling_circuits,
                                    );
                                }
                            }
                        } else {
                            if let Ok(mut t) = telemetry.lock() {
                                if !t.listening_addresses.contains(&addr_str) {
                                    t.listening_addresses.push(addr_str.clone());
                                }
                                t.last_error = None;
                            }
                            if let Some(tx) = ready_sender.take() {
                                let _ = tx.send(Ok(addr_str));
                            }
                        }
                    }
                    SwarmEvent::ExpiredListenAddr { address, .. } => {
                        let addr_str = address.to_string();
                        if is_relayed_multiaddr(&address) {
                            if let Some(boot_pid) = extract_relay_peer_from_circuit(&address) {
                                signaling_circuits.remove(&boot_pid);
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_bootstrap_status(
                                        &boot_pid.to_string(),
                                        InfrastructureStatus::Connected,
                                        Some(false),
                                        None,
                                    );
                                }
                            }
                        } else if let Ok(mut t) = telemetry.lock() {
                            t.listening_addresses.retain(|a| a != &addr_str);
                        }
                    }
                    SwarmEvent::ExternalAddrConfirmed { address } => {
                        let accepted = telemetry
                            .lock()
                            .ok()
                            .is_some_and(|mut t| {
                                t.record_public_address_candidate(&address, Some(&local_peer_id))
                            });
                        if accepted && internet_enabled {
                            publish_signed_presence(
                                &mut swarm,
                                &keypair,
                                &local_peer_id,
                                &telemetry,
                                &signaling_circuits,
                            );
                        }
                    }
                    SwarmEvent::ExternalAddrExpired { address } => {
                        if let Ok(mut t) = telemetry.lock() {
                            t.remove_public_address_candidate(&address, Some(&local_peer_id));
                        }
                    }
                    SwarmEvent::ListenerError { listener_id, error } => {
                        let err_msg = error.to_string();
                        if let Some((boot_pid, _)) =
                            signaling_listeners.iter().find(|(_, lid)| **lid == listener_id)
                        {
                            if let Ok(mut t) = telemetry.lock() {
                                t.update_bootstrap_status(
                                    &boot_pid.to_string(),
                                    InfrastructureStatus::Connected,
                                    Some(false),
                                    Some(format!("DCUtR signaling rendezvous warning: {err_msg}")),
                                );
                            }
                        } else {
                            if let Ok(mut t) = telemetry.lock() {
                                t.last_error = Some(err_msg.clone());
                            }
                            if let Some(tx) = ready_sender.take() {
                                let _ = tx.send(Err(err_msg));
                            }
                        }
                    }
                    SwarmEvent::ListenerClosed { listener_id, reason, .. } => {
                        if let Some(boot_pid) = signaling_listeners
                            .iter()
                            .find(|(_, lid)| **lid == listener_id)
                            .map(|(pid, _)| *pid)
                        {
                            signaling_listeners.remove(&boot_pid);
                            signaling_circuits.remove(&boot_pid);
                            let err_opt = reason.err().map(|e| format!("Signaling listener closed: {e}"));
                            if let Ok(mut t) = telemetry.lock() {
                                t.update_bootstrap_status(
                                    &boot_pid.to_string(),
                                    InfrastructureStatus::Connected,
                                    Some(false),
                                    err_opt,
                                );
                            }
                        } else if let Err(err) = reason {
                            let err_msg = err.to_string();
                            if let Ok(mut t) = telemetry.lock() {
                                t.last_error = Some(err_msg.clone());
                            }
                            if let Some(tx) = ready_sender.take() {
                                let _ = tx.send(Err(err_msg));
                            }
                        }
                    }
                    SwarmEvent::ConnectionEstablished {
                        peer_id,
                        connection_id,
                        endpoint,
                        ..
                    } => {
                        let is_relayed = endpoint.is_relayed();
                        let remote_multiaddr = endpoint.get_remote_address().clone();
                        let remote_addr = remote_multiaddr.to_string();
                        let peer_str = peer_id.to_string();
                        let conn_str = connection_id.to_string();
                        let now_ms = current_epoch_ms();
                        raw_peer_connections
                            .entry(peer_id)
                            .or_default()
                            .push((connection_id, remote_addr.clone()));
                        if is_relayed {
                            relayed_connections.insert(connection_id);
                        }

                        let is_infra = telemetry
                            .lock()
                            .ok()
                            .is_some_and(|t| t.is_infrastructure_peer(&peer_str));

                        if is_infra {
                            swarm.behaviour_mut().keepalive.set_infrastructure(peer_id, true);
                            if !is_relayed {
                                let clean_remote = strip_trailing_p2p(&remote_multiaddr);
                                swarm.behaviour_mut().kad.add_address(&peer_id, clean_remote.clone());
                                swarm
                                    .behaviour_mut()
                                    .autonat
                                    .add_server(peer_id, Some(clean_remote));
                            }
                            if let Ok(mut t) = telemetry.lock() {
                                t.update_bootstrap_status(
                                    &peer_str,
                                    InfrastructureStatus::Connected,
                                    None,
                                    None,
                                );
                            }
                            let _ = swarm.behaviour_mut().kad.bootstrap();
                            continue;
                        }

                        if is_relayed {
                            // Ephemeral `/p2p-circuit` signaling link: ONLY permitted to coordinate DCUtR.
                            // NEVER approve for file_stream, keepalive, approval, or active_connections.
                            if let Some(post) = pending_post_dcutr_approvals.get(&peer_id) {
                                // Direct TCP already exists; reject redundant circuit immediately.
                                let _ = post;
                                locally_closed_connections.insert(connection_id);
                                let _ = swarm.close_connection(connection_id);
                                continue;
                            }
                            let already_approved = telemetry
                                .lock()
                                .ok()
                                .is_some_and(|t| t.active_connections.contains_key(&peer_str));
                            if already_approved {
                                locally_closed_connections.insert(connection_id);
                                let _ = swarm.close_connection(connection_id);
                                continue;
                            }

                            active_signaling_links
                                .entry(peer_id)
                                .or_default()
                                .insert(connection_id);

                            if let Some(attempt) = pending_dials.get(&peer_id) {
                                if matches!(attempt.phase, DialPhase::DirectFirst { .. }) {
                                    // DirectFirst should never stay on a relayed connection.
                                    locally_closed_connections.insert(connection_id);
                                    let _ = swarm.close_connection(connection_id);
                                    continue;
                                }
                            }

                            if let Ok(mut t) = telemetry.lock() {
                                t.open_signaling_connections += 1;
                                if !t.connection_states.get(&peer_str).is_some_and(|s| {
                                    matches!(s.state, PeerConnectionState::Connecting)
                                }) {
                                    t.mark_coordinating_nat_traversal(&peer_str, now_ms);
                                }
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: now_ms,
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(peer_str),
                                    connection_id: Some(conn_str.clone()),
                                    remote_address: None,
                                    discovery_generation: None,
                                    event_type: if matches!(endpoint, ConnectedPoint::Dialer { .. }) {
                                        "SignalingCircuitOutbound".to_string()
                                    } else {
                                        "SignalingCircuitInbound".to_string()
                                    },
                                    connection_state: "CoordinatingNatTraversal".to_string(),
                                    request_id: None,
                                    approval_deadline_ms: None,
                                    reason: Some(
                                        "Opened temporary signaling-only circuit for DCUtR NAT hole punching (application traffic forbidden)"
                                            .to_string(),
                                    ),
                                    initiator: Some(
                                        if matches!(endpoint, ConnectedPoint::Dialer { .. }) {
                                            "local"
                                        } else {
                                            "remote"
                                        }
                                        .to_string(),
                                    ),
                                });
                            }
                            continue;
                        }

                        // Genuinely direct TCP connection established (!is_relayed)
                        if let Some(attempt) = pending_dials.remove(&peer_id) {
                            match attempt.phase {
                                DialPhase::DirectFirst { .. } => {
                                    if let Err(err) = verify_expected_peer_id(&peer_id, &peer_id) {
                                        let _ = attempt.reply.send(Err(err));
                                        locally_closed_connections.insert(connection_id);
                                        let _ = swarm.close_connection(connection_id);
                                        continue;
                                    }
                                    close_signaling_links_for_peer(
                                        &mut swarm,
                                        peer_id,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                        &mut active_signaling_links,
                                        &mut locally_closed_connections,
                                    );

                                    if !attempt.require_connection_approval {
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.unapproved_connections.insert(
                                                conn_str.clone(),
                                                (peer_str.clone(), remote_addr.clone()),
                                            );
                                            t.clear_peer_unreachable(&peer_str);
                                        }
                                        let _ = attempt.reply.send(Ok(()));
                                        continue;
                                    }

                                    let req_id = swarm
                                        .behaviour_mut()
                                        .approval
                                        .send_request(&peer_id, ApprovalRequest { protocol_version: 1 });

                                    if let Ok(mut t) = telemetry.lock() {
                                        t.unapproved_connections
                                            .insert(conn_str.clone(), (peer_str.clone(), remote_addr.clone()));
                                        t.mark_pending_approval(
                                            &peer_str,
                                            Some(remote_addr.clone()),
                                            now_ms,
                                        );
                                        t.push_lifecycle_log(ConnectionLifecycleLog {
                                            timestamp_ms: now_ms,
                                            local_peer_id: local_peer_id.clone(),
                                            remote_peer_id: Some(peer_str),
                                            connection_id: Some(conn_str),
                                            remote_address: Some(remote_addr.clone()),
                                            discovery_generation: None,
                                            event_type: "NoiseAuthenticatedOutboundDirect".to_string(),
                                            connection_state: "WaitingForPeerApproval".to_string(),
                                            request_id: None,
                                            approval_deadline_ms: None,
                                            reason: Some("Noise completed over direct TCP; approval request sent".to_string()),
                                            initiator: Some("local".to_string()),
                                        });
                                    }

                                    pending_outbound_approvals.insert(
                                        req_id,
                                        PendingOutboundApproval {
                                            peer_id,
                                            connection_id,
                                            remote_address: remote_addr,
                                            reply: attempt.reply,
                                        },
                                    );
                                }
                                DialPhase::SignalingForDcutr { .. } => {
                                    // Direct TCP established while coordinating DCUtR NAT traversal!
                                    // Close all temporary signaling circuits first before requesting Stage 2.4 approval.
                                    nat_punch_established_peers.insert(peer_id);
                                    close_signaling_links_for_peer(
                                        &mut swarm,
                                        peer_id,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                        &mut active_signaling_links,
                                        &mut locally_closed_connections,
                                    );
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.unapproved_connections
                                            .insert(conn_str.clone(), (peer_str.clone(), remote_addr.clone()));
                                        t.mark_establishing_direct_after_dcutr(
                                            &peer_str,
                                            Some(remote_addr.clone()),
                                            now_ms,
                                        );
                                    }
                                    pending_post_dcutr_approvals.insert(
                                        peer_id,
                                        PendingPostDcutrApproval {
                                            direct_conn_id: connection_id,
                                            direct_addr: remote_addr,
                                            require_connection_approval: attempt.require_connection_approval,
                                            started_at: Instant::now(),
                                            reply: Some(attempt.reply),
                                        },
                                    );
                                    maybe_start_post_dcutr_approval(
                                        peer_id,
                                        &mut swarm,
                                        &telemetry,
                                        &local_peer_id,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                        &mut pending_post_dcutr_approvals,
                                        &mut pending_outbound_approvals,
                                    );
                                }
                            }
                        } else if let Ok(mut t) = telemetry.lock() {
                            if t.active_connections.contains_key(&peer_str) {
                                swarm.behaviour_mut().keepalive.set_approved(peer_id, true);
                                swarm.behaviour_mut().file_stream.set_peer_approved(peer_id, true);
                                let _ = t.record_approved_direct_connection(
                                    &peer_str,
                                    &conn_str,
                                    remote_addr,
                                    false,
                                    nat_punch_established_peers.contains(&peer_id),
                                    None,
                                    now_ms,
                                );
                            } else if messaging
                                .lock()
                                .map(|reg| reg.is_accepted_contact(&peer_str))
                                .unwrap_or(false)
                            {
                                swarm.behaviour_mut().keepalive.set_approved(peer_id, true);
                                t.direct_messaging_peers.insert(peer_str.clone());
                                t.clear_peer_unreachable(&peer_str);
                                t.unapproved_connections
                                    .insert(conn_str.clone(), (peer_str.clone(), remote_addr.clone()));
                                t.bump_status_version();
                            } else {
                                t.unapproved_connections.insert(conn_str.clone(), (peer_str.clone(), remote_addr.clone()));
                                if !active_signaling_links
                                    .get(&peer_id)
                                    .is_none_or(|s| s.is_empty())
                                {
                                    // Direct link established on receiver/punch-acceptor side while signaling was active.
                                    nat_punch_established_peers.insert(peer_id);
                                    t.mark_establishing_direct_after_dcutr(
                                        &peer_str,
                                        Some(remote_addr.clone()),
                                        now_ms,
                                    );
                                }
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: now_ms,
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(peer_str),
                                    connection_id: Some(conn_str),
                                    remote_address: Some(remote_addr),
                                    discovery_generation: None,
                                    event_type: "NoiseAuthenticatedInboundDirect".to_string(),
                                    connection_state: "Unapproved".to_string(),
                                    request_id: None,
                                    approval_deadline_ms: None,
                                    reason: Some("Direct TCP Noise authenticated; awaiting approval request".to_string()),
                                    initiator: Some(
                                        if matches!(endpoint, ConnectedPoint::Dialer { .. }) {
                                            "local"
                                        } else {
                                            "remote"
                                        }
                                        .to_string(),
                                    ),
                                });
                            }
                        }
                    }
                    SwarmEvent::ConnectionClosed {
                        peer_id,
                        connection_id,
                        num_established,
                        cause,
                        ..
                    } => {
                        let conn_str = connection_id.to_string();
                        let peer_str = peer_id.to_string();
                        let now_ms = current_epoch_ms();
                        let was_relayed = relayed_connections.remove(&connection_id);
                        if let Some(links) = active_signaling_links.get_mut(&peer_id) {
                            links.remove(&connection_id);
                            if links.is_empty() {
                                active_signaling_links.remove(&peer_id);
                            }
                        }
                        if let Some(conns) = raw_peer_connections.get_mut(&peer_id) {
                            conns.retain(|(cid, _)| cid != &connection_id);
                            if conns.is_empty() {
                                raw_peer_connections.remove(&peer_id);
                            }
                        }

                        let was_local = locally_closed_connections.remove(&connection_id)
                            || (num_established == 0 && locally_disconnected_peers.remove(&peer_id));

                        if num_established == 0 {
                            swarm.behaviour_mut().keepalive.set_approved(peer_id, false);
                            swarm.behaviour_mut().file_stream.set_peer_approved(peer_id, false);
                            nat_punch_established_peers.remove(&peer_id);
                            presence_peers.remove(&peer_id);
                            if let Ok(mut t) = telemetry.lock() {
                                if t.direct_messaging_peers.remove(&peer_str) {
                                    t.bump_status_version();
                                }
                            }

                            let is_infra = telemetry
                                .lock()
                                .ok()
                                .is_some_and(|t| t.is_infrastructure_peer(&peer_str));
                            if is_infra {
                                signaling_circuits.remove(&peer_id);
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_bootstrap_status(
                                        &peer_str,
                                        if cause.is_some() {
                                            InfrastructureStatus::Failed
                                        } else {
                                            InfrastructureStatus::Configured
                                        },
                                        Some(false),
                                        cause.as_ref().map(|c| format!("Disconnected: {c}")),
                                    );
                                }
                                continue;
                            }

                            if let Some(post) = pending_post_dcutr_approvals.remove(&peer_id) {
                                let msg = "Direct TCP connection closed after DCUtR hole punch before approval.".to_string();
                                if let Ok(mut t) = telemetry.lock() {
                                    t.record_connection_failed(&peer_str, msg.clone(), now_ms);
                                }
                                if let Some(tx) = post.reply {
                                    let _ = tx.send(Err(msg));
                                }
                            }

                            if let Some(attempt) = pending_dials.remove(&peer_id) {
                                let msg = "Temporary signaling connection closed before a direct P2P connection could be established.".to_string();
                                if let Ok(mut t) = telemetry.lock() {
                                    t.record_connection_failed(&peer_str, msg.clone(), now_ms);
                                }
                                let _ = attempt.reply.send(Err(msg));
                            }

                            // Cancel any non-terminal transfers with this peer
                            if let Ok(mut tr) = transfers.lock() {
                                let affected: Vec<String> = tr
                                    .records
                                    .values()
                                    .filter(|r| r.peer_id == peer_str && !r.status.is_terminal())
                                    .map(|r| r.transfer_id.clone())
                                    .collect();
                                for tid in affected {
                                    if let Some(flag) = tr.cancel_flags.get(&tid) {
                                        flag.store(true, Ordering::Relaxed);
                                    }
                                    if let Some(slot) = tr.approved_inbound.get(&tid) {
                                        let _ = std::fs::remove_file(&slot.temp_path);
                                    }
                                    tr.set_terminal_status(
                                        &tid,
                                        TransferStatus::Failed,
                                        VerificationStatus::NotApplicable,
                                        None,
                                        None,
                                        Some("Peer connection closed during transfer.".to_string()),
                                    );
                                }
                            }
                        } else if was_relayed && pending_post_dcutr_approvals.contains_key(&peer_id) {
                            // Ephemeral signaling link closed cleanly while direct TCP connection remained open!
                            maybe_start_post_dcutr_approval(
                                peer_id,
                                &mut swarm,
                                &telemetry,
                                &local_peer_id,
                                &relayed_connections,
                                &raw_peer_connections,
                                &mut pending_post_dcutr_approvals,
                                &mut pending_outbound_approvals,
                            );
                        }

                        let initiator = if was_local { "local" } else { "remote" };
                        let reason_str = if was_relayed {
                            "Temporary DCUtR signaling circuit closed cleanly.".to_string()
                        } else if was_local {
                            "Local connection closed.".to_string()
                        } else if let Some(ref err) = cause {
                            format!("Remote peer disconnected ({err}).")
                        } else {
                            "Remote peer disconnected.".to_string()
                        };

                        let removed_reqs: Vec<String> = pending_inbound_approvals
                            .iter()
                            .filter(|(_, item)| item.connection_id == connection_id)
                            .map(|(id, _)| id.clone())
                            .collect();
                        for req_id in &removed_reqs {
                            pending_inbound_approvals.remove(req_id);
                        }

                        let failed_outbound: Vec<OutboundRequestId> = pending_outbound_approvals
                            .iter()
                            .filter(|(_, item)| item.connection_id == connection_id)
                            .map(|(id, _)| *id)
                            .collect();
                        for id in failed_outbound {
                            if let Some(pending) = pending_outbound_approvals.remove(&id) {
                                let _ = pending.reply.send(Err(reason_str.clone()));
                            }
                        }

                        if let Ok(mut t) = telemetry.lock() {
                            if !was_relayed {
                                t.record_connection_closed(
                                    &peer_str,
                                    &conn_str,
                                    num_established as usize,
                                    Some(reason_str.clone()),
                                    now_ms,
                                );
                            } else {
                                t.open_signaling_connections =
                                    t.open_signaling_connections.saturating_sub(1);
                                t.unapproved_connections.remove(&conn_str);
                            }
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_str),
                                connection_id: Some(conn_str),
                                remote_address: None,
                                discovery_generation: None,
                                event_type: if was_relayed {
                                    "SignalingCircuitClosed".to_string()
                                } else {
                                    "ConnectionClosed".to_string()
                                },
                                connection_state: if num_established > 0 {
                                    if was_relayed {
                                        "EstablishingDirectConnection".to_string()
                                    } else {
                                        "Connected".to_string()
                                    }
                                } else {
                                    "Disconnected".to_string()
                                },
                                request_id: removed_reqs.into_iter().next(),
                                approval_deadline_ms: None,
                                reason: Some(reason_str),
                                initiator: Some(initiator.to_string()),
                            });
                        }
                    }
                    SwarmEvent::OutgoingConnectionError {
                        connection_id,
                        peer_id,
                        error,
                    } => {
                        let msg = format_dial_error(&error, peer_id.as_ref());
                        let now_ms = current_epoch_ms();
                        if let Some(pid) = peer_id {
                            let peer_str = pid.to_string();
                            let is_infra = telemetry
                                .lock()
                                .ok()
                                .is_some_and(|t| t.is_infrastructure_peer(&peer_str));
                            if is_infra {
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_bootstrap_status(
                                        &peer_str,
                                        InfrastructureStatus::Failed,
                                        Some(false),
                                        Some(msg),
                                    );
                                }
                                continue;
                            }

                            let is_identity_mismatch =
                                matches!(error, libp2p::swarm::DialError::WrongPeerId { .. });

                            if let Some(attempt) = pending_dials.remove(&pid) {
                                // Ignore unrelated/stale dial errors (including DCUtR's internal retry dials).
                                if attempt.current_dial_id != connection_id {
                                    pending_dials.insert(pid, attempt);
                                    continue;
                                }
                                match attempt.phase {
                                    DialPhase::DirectFirst { mut signaling_addrs, .. }
                                        if !is_identity_mismatch && !signaling_addrs.is_empty() =>
                                    {
                                        let addrs = std::mem::take(&mut signaling_addrs);
                                        start_signaling_for_dcutr(
                                            &mut swarm,
                                            &telemetry,
                                            &local_peer_id,
                                            pid,
                                            addrs,
                                            dcutr_punch_timeout,
                                            attempt.require_connection_approval,
                                            "DirectFailedCoordinatingNatTraversal",
                                            format!("Direct TCP failed ({msg}); opening ephemeral signaling circuit for DCUtR"),
                                            &mut pending_dials,
                                            attempt.reply,
                                        );
                                    }
                                    DialPhase::SignalingForDcutr { .. } => {
                                        close_signaling_links_for_peer(
                                            &mut swarm,
                                            pid,
                                            &relayed_connections,
                                            &raw_peer_connections,
                                            &mut active_signaling_links,
                                            &mut locally_closed_connections,
                                        );
                                        nat_punch_established_peers.remove(&pid);
                                        let err_msg = format!(
                                            "Could not reach peer directly and DCUtR signaling failed ({msg}); SHADOWSHARE does not fall back to relayed connections."
                                        );
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_dcutr_failure(&peer_str, err_msg.clone(), now_ms);
                                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                                timestamp_ms: now_ms,
                                                local_peer_id: local_peer_id.clone(),
                                                remote_peer_id: Some(peer_str),
                                                connection_id: None,
                                                remote_address: None,
                                                discovery_generation: None,
                                                event_type: "SignalingDialFailed".to_string(),
                                                connection_state: "DirectConnectionFailed".to_string(),
                                                request_id: None,
                                                approval_deadline_ms: None,
                                                reason: Some(err_msg.clone()),
                                                initiator: Some("local".to_string()),
                                            });
                                        }
                                        let _ = attempt.reply.send(Err(err_msg));
                                    }
                                    DialPhase::DirectFirst { .. } => {
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_connection_failed(&peer_str, msg.clone(), now_ms);
                                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                                timestamp_ms: now_ms,
                                                local_peer_id: local_peer_id.clone(),
                                                remote_peer_id: Some(peer_str),
                                                connection_id: None,
                                                remote_address: None,
                                                discovery_generation: None,
                                                event_type: "DialFailure".to_string(),
                                                connection_state: "DirectConnectionFailed".to_string(),
                                                request_id: None,
                                                approval_deadline_ms: None,
                                                reason: Some(msg.clone()),
                                                initiator: Some("local".to_string()),
                                            });
                                        }
                                        let _ = attempt.reply.send(Err(msg));
                                    }
                                }
                            }
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Approval(
                        request_response::Event::Message {
                            peer,
                            connection_id,
                            message,
                        },
                    )) => {
                        if relayed_connections.contains(&connection_id) {
                            let peer_str = peer.to_string();
                            let conn_str = connection_id.to_string();
                            if let request_response::Message::Request { channel, .. } = message {
                                let _ = swarm.behaviour_mut().approval.send_response(
                                    channel,
                                    ApprovalResponse::Rejected {
                                        reason: "Security violation: approval requests are forbidden over signaling circuits."
                                            .to_string(),
                                    },
                                );
                            }
                            locally_closed_connections.insert(connection_id);
                            let _ = swarm.close_connection(connection_id);
                            if let Ok(mut t) = telemetry.lock() {
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: current_epoch_ms(),
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(peer_str),
                                    connection_id: Some(conn_str),
                                    remote_address: None,
                                    discovery_generation: None,
                                    event_type: "BlockedApprovalOnSignalingCircuit".to_string(),
                                    connection_state: "Blocked".to_string(),
                                    request_id: None,
                                    approval_deadline_ms: None,
                                    reason: Some(
                                        "Rejected and closed approval protocol frame arriving on ephemeral DCUtR signaling circuit"
                                            .to_string(),
                                    ),
                                    initiator: Some("remote".to_string()),
                                });
                            }
                            continue;
                        }

                        match message {
                        request_response::Message::Request { channel, .. } => {
                            let peer_str = peer.to_string();
                            let conn_str = connection_id.to_string();
                            let now_ms = current_epoch_ms();

                            let already_approved = telemetry
                                .lock()
                                .map(|t| t.active_connections.contains_key(&peer_str))
                                .unwrap_or(false);

                            if already_approved {
                                let _ = swarm
                                    .behaviour_mut()
                                    .approval
                                    .send_response(channel, ApprovalResponse::Accepted);
                                continue;
                            }

                            let duplicate_pending = pending_inbound_approvals
                                .values()
                                .any(|item| item.peer_id == peer);
                            if duplicate_pending {
                                let _ = swarm.behaviour_mut().approval.send_response(
                                    channel,
                                    ApprovalResponse::Rejected {
                                        reason: "Duplicate connection request already pending.".to_string(),
                                    },
                                );
                                continue;
                            }

                            let remote_address = telemetry
                                .lock()
                                .ok()
                                .and_then(|t| {
                                    t.unapproved_connections
                                        .get(&conn_str)
                                        .map(|(_, addr)| addr.clone())
                                })
                                .unwrap_or_else(|| "Unknown direct address".to_string());

                            if remote_address.contains("/p2p-circuit") {
                                let _ = swarm.behaviour_mut().approval.send_response(
                                    channel,
                                    ApprovalResponse::Rejected {
                                        reason: "Relayed connections cannot be approved.".to_string(),
                                    },
                                );
                                locally_closed_connections.insert(connection_id);
                                let _ = swarm.close_connection(connection_id);
                                continue;
                            }

                            let req_id = format!("req-{next_request_seq}");
                            next_request_seq += 1;

                            let expires_at = Instant::now() + approval_timeout;
                            let expires_at_ms = now_ms + approval_timeout.as_millis() as u64;

                            if let Ok(mut t) = telemetry.lock() {
                                t.pending_requests.insert(
                                    req_id.clone(),
                                    PendingInboundRecord {
                                        request_id: req_id.clone(),
                                        peer_id: peer_str.clone(),
                                        connection_id: conn_str.clone(),
                                        remote_address: remote_address.clone(),
                                        received_at_ms: now_ms,
                                        expires_at_ms,
                                        expires_at,
                                    },
                                );
                                t.mark_pending_approval(&peer_str, Some(remote_address.clone()), now_ms);
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: now_ms,
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(peer_str),
                                    connection_id: Some(conn_str),
                                    remote_address: None,
                                    discovery_generation: None,
                                    event_type: "ApprovalRequestReceived".to_string(),
                                    connection_state: "WaitingForPeerApproval".to_string(),
                                    request_id: Some(req_id.clone()),
                                    approval_deadline_ms: Some(expires_at_ms),
                                    reason: None,
                                    initiator: Some("remote".to_string()),
                                });
                            }

                            pending_inbound_approvals.insert(
                                req_id,
                                PendingInboundChannel {
                                    peer_id: peer,
                                    connection_id,
                                    remote_address,
                                    channel,
                                    expires_at,
                                    expires_at_ms,
                                },
                            );
                        }
                        request_response::Message::Response {
                            request_id,
                            response,
                        } => {
                            if let Some(pending) = pending_outbound_approvals.remove(&request_id) {
                                let peer_str = pending.peer_id.to_string();
                                let conn_str = pending.connection_id.to_string();
                                let now_ms = current_epoch_ms();
                                match response {
                                    ApprovalResponse::Accepted => {
                                        close_signaling_links_for_peer(
                                            &mut swarm,
                                            pending.peer_id,
                                            &relayed_connections,
                                            &raw_peer_connections,
                                            &mut active_signaling_links,
                                            &mut locally_closed_connections,
                                        );
                                        if relayed_connections.contains(&pending.connection_id)
                                            || pending.remote_address.contains("/p2p-circuit")
                                        {
                                            let err = "Security rule enforced: refused non-direct connection acceptance.".to_string();
                                            locally_closed_connections.insert(pending.connection_id);
                                            let _ = swarm.close_connection(pending.connection_id);
                                            let _ = pending.reply.send(Err(err));
                                            continue;
                                        }
                                        swarm.behaviour_mut().keepalive.set_approved(pending.peer_id, true);
                                        swarm.behaviour_mut().file_stream.set_peer_approved(pending.peer_id, true);
                                        let via_nat_punch = nat_punch_established_peers.contains(&pending.peer_id);
                                        let diag = if via_nat_punch {
                                            Some("Direct P2P TCP verified after DCUtR hole punch; temporary signaling circuit closed.".to_string())
                                        } else {
                                            None
                                        };
                                        let mut record_err = None;
                                        if let Ok(mut t) = telemetry.lock() {
                                            if let Err(err) = t.record_approved_direct_connection(
                                                &peer_str,
                                                &conn_str,
                                                pending.remote_address,
                                                false,
                                                via_nat_punch,
                                                diag,
                                                now_ms,
                                            ) {
                                                record_err = Some(err);
                                            } else {
                                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                                    timestamp_ms: now_ms,
                                                    local_peer_id: local_peer_id.clone(),
                                                    remote_peer_id: Some(peer_str),
                                                    connection_id: Some(conn_str),
                                                    remote_address: None,
                                                    discovery_generation: None,
                                                    event_type: "ApprovalResponseReceived".to_string(),
                                                    connection_state: "ConnectedDirectly".to_string(),
                                                    request_id: None,
                                                    approval_deadline_ms: None,
                                                    reason: Some("Accepted by remote peer over direct TCP".to_string()),
                                                    initiator: Some("remote".to_string()),
                                                });
                                            }
                                        }
                                        if let Some(err) = record_err {
                                            let _ = pending.reply.send(Err(err));
                                        } else {
                                            let _ = pending.reply.send(Ok(()));
                                        }
                                    }
                                    ApprovalResponse::Rejected { reason } => {
                                        nat_punch_established_peers.remove(&pending.peer_id);
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_connection_rejected(
                                                &peer_str,
                                                reason.clone(),
                                                now_ms,
                                            );
                                        }
                                        locally_closed_connections.insert(pending.connection_id);
                                        let _ = swarm.close_connection(pending.connection_id);
                                        let _ = pending.reply.send(Err(reason));
                                    }
                                    ApprovalResponse::TimedOut => {
                                        nat_punch_established_peers.remove(&pending.peer_id);
                                        let msg = "Approval request expired on remote peer.".to_string();
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_connection_failed(&peer_str, msg.clone(), now_ms);
                                        }
                                        locally_closed_connections.insert(pending.connection_id);
                                        let _ = swarm.close_connection(pending.connection_id);
                                        let _ = pending.reply.send(Err(msg));
                                    }
                                }
                            }
                        }
                    }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Approval(
                        request_response::Event::OutboundFailure {
                            request_id, error, ..
                        },
                    )) => {
                        if let Some(pending) = pending_outbound_approvals.remove(&request_id) {
                            nat_punch_established_peers.remove(&pending.peer_id);
                            let msg = format!("Approval response timed out or failed: {error}");
                            if let Ok(mut t) = telemetry.lock() {
                                t.record_connection_failed(
                                    &pending.peer_id.to_string(),
                                    msg.clone(),
                                    current_epoch_ms(),
                                );
                            }
                            locally_closed_connections.insert(pending.connection_id);
                            let _ = swarm.close_connection(pending.connection_id);
                            let _ = pending.reply.send(Err(msg));
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::PeerControl(
                        request_response::Event::Message {
                            peer,
                            connection_id,
                            message,
                        },
                    )) => {
                        if relayed_connections.contains(&connection_id) {
                            let peer_str = peer.to_string();
                            let conn_str = connection_id.to_string();
                            if let request_response::Message::Request { channel, .. } = message {
                                let _ = swarm.behaviour_mut().peer_control.send_response(
                                    channel,
                                    PeerControlAck {
                                        ok: false,
                                        reason: Some(
                                            "Security violation: peer_control is forbidden over signaling circuits."
                                                .to_string(),
                                        ),
                                    },
                                );
                            }
                            locally_closed_connections.insert(connection_id);
                            let _ = swarm.close_connection(connection_id);
                            if let Ok(mut t) = telemetry.lock() {
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: current_epoch_ms(),
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(peer_str),
                                    connection_id: Some(conn_str),
                                    remote_address: None,
                                    discovery_generation: None,
                                    event_type: "BlockedPeerControlOnSignalingCircuit".to_string(),
                                    connection_state: "Blocked".to_string(),
                                    request_id: None,
                                    approval_deadline_ms: None,
                                    reason: Some(
                                        "Rejected peer_control protocol message arriving over ephemeral DCUtR signaling circuit"
                                            .to_string(),
                                    ),
                                    initiator: Some("remote".to_string()),
                                });
                            }
                            continue;
                        }
                        match message {
                        request_response::Message::Request {
                            request,
                            channel,
                            request_id: _,
                        } => {
                            let peer_str = peer.to_string();
                            let is_approved = telemetry
                                .lock()
                                .map(|t| t.active_connections.contains_key(&peer_str))
                                .unwrap_or(false);

                            match request {
                                PeerControlMessage::DiscoveryWithdrawn { generation } => {
                                    swarm
                                        .behaviour_mut()
                                        .mdns
                                        .mark_peer_withdrawn(peer, generation);
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.withdraw_discovered_peer(
                                            &peer_str,
                                            Some(&local_peer_id),
                                            generation,
                                            "Received PeerControl DiscoveryWithdrawn",
                                            Instant::now(),
                                            current_epoch_ms(),
                                        );
                                    }
                                    let _ = swarm.behaviour_mut().peer_control.send_response(
                                        channel,
                                        PeerControlAck {
                                            ok: true,
                                            reason: None,
                                        },
                                    );
                                }
                                PeerControlMessage::TransferOffer {
                                    transfer_id,
                                    file_name,
                                    file_size,
                                    file_type,
                                } => {
                                    if !is_approved {
                                        let _ = swarm.behaviour_mut().peer_control.send_response(
                                            channel,
                                            PeerControlAck {
                                                ok: false,
                                                reason: Some("Unauthorized peer: connection is not approved.".to_string()),
                                            },
                                        );
                                        continue;
                                    }

                                    let safe_name = match sanitize_filename(&file_name) {
                                        Ok(n) => n,
                                        Err(e) => {
                                            let _ = swarm.behaviour_mut().peer_control.send_response(
                                                channel,
                                                PeerControlAck {
                                                    ok: false,
                                                    reason: Some(e),
                                                },
                                            );
                                            continue;
                                        }
                                    };

                                    let mut ack_ok = true;
                                    let mut ack_reason = None;

                                    if let Ok(mut tr) = transfers.lock() {
                                        if tr.records.contains_key(&transfer_id) {
                                            ack_ok = false;
                                            ack_reason = Some("Duplicate transfer ID.".to_string());
                                        } else {
                                            let now_ms = current_epoch_ms();
                                            let expires_at = Instant::now() + transfer_consent_timeout;
                                            let expires_at_ms =
                                                now_ms + transfer_consent_timeout.as_millis() as u64;

                                            tr.pending_incoming.insert(
                                                transfer_id.clone(),
                                                PendingIncomingOfferState {
                                                    transfer_id: transfer_id.clone(),
                                                    peer_id: peer_str.clone(),
                                                    file_name: safe_name.clone(),
                                                    file_size,
                                                    file_type: file_type.clone(),
                                                    received_at_ms: now_ms,
                                                    expires_at_ms,
                                                    expires_at,
                                                },
                                            );
                                            let rec = TransferRecord {
                                                transfer_id: transfer_id.clone(),
                                                direction: TransferDirection::Inbound,
                                                peer_id: peer_str,
                                                file_name: safe_name,
                                                file_size,
                                                file_type,
                                                bytes_transferred: 0,
                                                speed_bytes_per_sec: 0,
                                                eta_seconds: None,
                                                sha256: None,
                                                verification_status: VerificationStatus::Pending,
                                                status: TransferStatus::PendingApproval,
                                                destination_path: None,
                                                error_reason: None,
                                                created_at_ms: now_ms,
                                                completed_at_ms: None,
                                            };
                                            tr.records.insert(transfer_id, rec.clone());
                                            tr.persist(&rec);
                                        }
                                    }

                                    let _ = swarm.behaviour_mut().peer_control.send_response(
                                        channel,
                                        PeerControlAck {
                                            ok: ack_ok,
                                            reason: ack_reason,
                                        },
                                    );
                                }
                                PeerControlMessage::TransferDecision {
                                    transfer_id,
                                    accepted,
                                    reason,
                                } => {
                                    if !is_approved {
                                        let _ = swarm.behaviour_mut().peer_control.send_response(
                                            channel,
                                            PeerControlAck {
                                                ok: false,
                                                reason: Some("Unauthorized peer.".to_string()),
                                            },
                                        );
                                        continue;
                                    }

                                    let mut open_stream_for: Option<String> = None;
                                    if let Ok(mut tr) = transfers.lock() {
                                        let matches_peer = tr
                                            .outbound_sources
                                            .get(&transfer_id)
                                            .is_some_and(|s| s.peer_id == peer_str);
                                        if matches_peer {
                                            if accepted {
                                                if let Some(rec) = tr.records.get_mut(&transfer_id) {
                                                    rec.status = TransferStatus::Transferring;
                                                    let cloned = rec.clone();
                                                    tr.persist(&cloned);
                                                }
                                                open_stream_for = Some(transfer_id.clone());
                                            } else {
                                                tr.set_terminal_status(
                                                    &transfer_id,
                                                    TransferStatus::Rejected,
                                                    VerificationStatus::NotApplicable,
                                                    None,
                                                    None,
                                                    reason.or_else(|| Some("Transfer rejected by receiver.".to_string())),
                                                );
                                            }
                                        }
                                    }

                                    let _ = swarm.behaviour_mut().peer_control.send_response(
                                        channel,
                                        PeerControlAck {
                                            ok: true,
                                            reason: None,
                                        },
                                    );

                                    if let Some(tid) = open_stream_for {
                                        if find_open_direct_connection(
                                            &peer,
                                            &relayed_connections,
                                            &raw_peer_connections,
                                        )
                                        .is_some()
                                            && !peer_has_open_signaling(
                                                &peer,
                                                &relayed_connections,
                                                &raw_peer_connections,
                                            )
                                        {
                                            swarm.behaviour_mut().file_stream.open_stream(peer, tid);
                                        } else if let Ok(mut tr) = transfers.lock() {
                                            tr.set_terminal_status(
                                                &tid,
                                                TransferStatus::Failed,
                                                VerificationStatus::NotApplicable,
                                                None,
                                                None,
                                                Some("File stream refused: no direct P2P TCP connection verified.".to_string()),
                                            );
                                        }
                                    }
                                }
                                PeerControlMessage::TransferCancel { transfer_id, reason } => {
                                    if is_approved {
                                        if let Ok(mut tr) = transfers.lock() {
                                            let matches_peer = tr
                                                .records
                                                .get(&transfer_id)
                                                .is_some_and(|r| r.peer_id == peer_str && !r.status.is_terminal());
                                            if matches_peer {
                                                if let Some(flag) = tr.cancel_flags.get(&transfer_id) {
                                                    flag.store(true, Ordering::Relaxed);
                                                }
                                                if let Some(slot) = tr.approved_inbound.get(&transfer_id) {
                                                    let _ = std::fs::remove_file(&slot.temp_path);
                                                }
                                                tr.set_terminal_status(
                                                    &transfer_id,
                                                    TransferStatus::Cancelled,
                                                    VerificationStatus::NotApplicable,
                                                    None,
                                                    None,
                                                    Some(reason),
                                                );
                                            }
                                        }
                                    }
                                    let _ = swarm.behaviour_mut().peer_control.send_response(
                                        channel,
                                        PeerControlAck {
                                            ok: true,
                                            reason: None,
                                        },
                                    );
                                }
                            }
                        }
                        request_response::Message::Response {
                            request_id,
                            response,
                        } => {
                            if let Some(tx) = pending_control_replies.remove(&request_id) {
                                if response.ok {
                                    let _ = tx.send(Ok(()));
                                } else {
                                    let _ = tx.send(Err(
                                        response.reason.unwrap_or_else(|| "Peer rejected request.".to_string())
                                    ));
                                }
                            }
                        }
                    }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::PeerControl(
                        request_response::Event::OutboundFailure {
                            request_id, error, ..
                        },
                    )) => {
                        if let Some(tx) = pending_control_replies.remove(&request_id) {
                            let _ = tx.send(Err(format!("Peer control message failed: {error}")));
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::DirectMessaging(
                        request_response::Event::Message {
                            peer,
                            connection_id,
                            message,
                        },
                    )) => {
                        if relayed_connections.contains(&connection_id) {
                            let peer_str = peer.to_string();
                            let conn_str = connection_id.to_string();
                            if let request_response::Message::Request { channel, .. } = message {
                                let _ = swarm.behaviour_mut().direct_messaging.send_response(
                                    channel,
                                    DirectMessageAck::Rejected {
                                        reason: "Security violation: direct messaging is forbidden over signaling circuits."
                                            .to_string(),
                                    },
                                );
                            }
                            locally_closed_connections.insert(connection_id);
                            let _ = swarm.close_connection(connection_id);
                            if let Ok(mut t) = telemetry.lock() {
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: current_epoch_ms(),
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(peer_str),
                                    connection_id: Some(conn_str),
                                    remote_address: None,
                                    discovery_generation: None,
                                    event_type: "BlockedDirectMessageOnSignalingCircuit".to_string(),
                                    connection_state: "Blocked".to_string(),
                                    request_id: None,
                                    approval_deadline_ms: None,
                                    reason: Some(
                                        "Rejected direct messaging protocol message arriving over ephemeral DCUtR signaling circuit"
                                            .to_string(),
                                    ),
                                    initiator: Some("remote".to_string()),
                                });
                            }
                            continue;
                        }
                        match message {
                            request_response::Message::Request {
                                request,
                                channel,
                                request_id: _,
                            } => {
                                let peer_str = peer.to_string();
                                let has_direct_noise_link = telemetry
                                    .lock()
                                    .map(|t| {
                                        t.active_connections.contains_key(&peer_str)
                                            || t.direct_messaging_peers.contains(&peer_str)
                                    })
                                    .unwrap_or(false)
                                    || (!peer_has_open_signaling(
                                        &peer,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                    ) && find_open_direct_connection(
                                        &peer,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                    )
                                    .is_some());
                                if !has_direct_noise_link {
                                    let _ = swarm.behaviour_mut().direct_messaging.send_response(
                                        channel,
                                        DirectMessageAck::Rejected {
                                            reason: "Unauthorized: direct Noise-authenticated peer connection is required."
                                                .to_string(),
                                        },
                                    );
                                    continue;
                                }

                                let now_ms = current_epoch_ms();
                                let mut promote_keepalive = false;
                                let ack = match request {
                                    DirectMessageWire::ContactRequest {
                                        request_id,
                                        alias,
                                        sent_at_ms: _,
                                    } => messaging
                                        .lock()
                                        .map(|mut reg| {
                                            reg.receive_contact_request(
                                                &peer_str,
                                                &request_id,
                                                alias,
                                                now_ms,
                                            )
                                        })
                                        .unwrap_or_else(|_| DirectMessageAck::Rejected {
                                            reason: "Messaging state unavailable.".to_string(),
                                        }),
                                    DirectMessageWire::ContactResponse {
                                        request_id,
                                        accepted,
                                        reason: _,
                                        sent_at_ms: _,
                                    } => {
                                        let ack = messaging
                                            .lock()
                                            .map(|mut reg| {
                                                reg.receive_contact_response(
                                                    &peer_str,
                                                    &request_id,
                                                    accepted,
                                                    now_ms,
                                                )
                                            })
                                            .unwrap_or_else(|_| DirectMessageAck::Rejected {
                                                reason: "Messaging state unavailable.".to_string(),
                                            });
                                        if accepted && matches!(ack, DirectMessageAck::Accepted { .. }) {
                                            promote_keepalive = true;
                                        }
                                        ack
                                    }
                                    DirectMessageWire::ContactRemoved { sent_at_ms: _ } => {
                                        if let Ok(mut reg) = messaging.lock() {
                                            reg.receive_contact_removed(&peer_str);
                                        }
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.direct_messaging_peers.remove(&peer_str);
                                            if !t.active_connections.contains_key(&peer_str) {
                                                swarm.behaviour_mut().keepalive.set_approved(peer, false);
                                            }
                                            t.bump_status_version();
                                        }
                                        DirectMessageAck::Accepted { message_id: None }
                                    }
                                    DirectMessageWire::TextMessage {
                                        message_id,
                                        body,
                                        sent_at_ms,
                                    } => {
                                        let ack = messaging
                                            .lock()
                                            .map(|mut reg| {
                                                reg.receive_text_message(
                                                    &peer_str,
                                                    &message_id,
                                                    &body,
                                                    sent_at_ms,
                                                    now_ms,
                                                )
                                            })
                                            .unwrap_or_else(|_| DirectMessageAck::Rejected {
                                                reason: "Messaging state unavailable.".to_string(),
                                            });
                                        if matches!(ack, DirectMessageAck::Accepted { .. }) {
                                            promote_keepalive = true;
                                        }
                                        ack
                                    }
                                };
                                if promote_keepalive {
                                    swarm.behaviour_mut().keepalive.set_approved(peer, true);
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.direct_messaging_peers.insert(peer_str.clone());
                                        t.clear_peer_unreachable(&peer_str);
                                        t.bump_status_version();
                                    }
                                }
                                let _ = swarm
                                    .behaviour_mut()
                                    .direct_messaging
                                    .send_response(channel, ack);
                            }
                            request_response::Message::Response {
                                request_id,
                                response,
                            } => {
                                if let Some(tx) = pending_dm_replies.remove(&request_id) {
                                    match response {
                                        DirectMessageAck::Accepted { .. } => {
                                            let _ = tx.send(Ok(()));
                                        }
                                        DirectMessageAck::Rejected { reason } => {
                                            let _ = tx.send(Err(reason));
                                        }
                                    }
                                }
                            }
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::DirectMessaging(
                        request_response::Event::OutboundFailure {
                            request_id, error, ..
                        },
                    )) => {
                        if let Some(tx) = pending_dm_replies.remove(&request_id) {
                            let _ = tx.send(Err(format!("Direct messaging failed: {error}")));
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Presence(
                        request_response::Event::Message {
                            peer,
                            connection_id,
                            message,
                        },
                    )) => {
                        if relayed_connections.contains(&connection_id) {
                            locally_closed_connections.insert(connection_id);
                            let _ = swarm.close_connection(connection_id);
                            continue;
                        }
                        let now_ms = current_epoch_ms();
                        let allow_private = !autonat_only_global_ips;
                        match message {
                            request_response::Message::Request {
                                request,
                                channel,
                                ..
                            } => {
                                let ack = match request {
                                    PresenceWire::Announce { envelope } => {
                                        match presence_dir.ingest(&envelope, now_ms, allow_private) {
                                            Ok(verified) if verified.peer_id == peer => {
                                                if let Ok(mut t) = telemetry.lock() {
                                                    t.apply_directory_presence(
                                                        verified,
                                                        Some(&local_peer_id),
                                                        Instant::now(),
                                                        now_ms,
                                                        allow_private,
                                                    );
                                                }
                                                PresenceAck::Stored
                                            }
                                            Ok(_) => PresenceAck::Rejected {
                                                reason: "Sender PeerId does not match signed presence PeerId."
                                                    .to_string(),
                                            },
                                            Err(err) => PresenceAck::Rejected { reason: err },
                                        }
                                    }
                                    PresenceWire::FetchDirectory { limit } => {
                                        let mut entries =
                                            presence_dir.export_active(now_ms, limit.min(200));
                                        if internet_enabled {
                                            let candidates = collect_local_presence_candidates(
                                                &telemetry,
                                                &signaling_circuits,
                                                allow_private,
                                            );
                                            if let Ok(local_env) = sign_presence_envelope(
                                                &keypair,
                                                &candidates,
                                                PresenceStatus::Online,
                                                GLOBAL_PRESENCE_TTL_SECS,
                                                now_ms,
                                                allow_private,
                                            ) {
                                                entries.push(local_env);
                                            }
                                        }
                                        PresenceAck::Directory { entries }
                                    }
                                };
                                let _ = swarm.behaviour_mut().presence.send_response(channel, ack);
                            }
                            request_response::Message::Response {
                                request_id,
                                response,
                            } => {
                                if let Some((ref ids, _)) = offline_flush_waiter {
                                    if ids.contains(&request_id) {
                                        if let Some((_, tx)) = offline_flush_waiter.take() {
                                            let _ = tx.send(());
                                        }
                                    }
                                }
                                if let Some(tx) = pending_presence_replies.remove(&request_id) {
                                    match response {
                                        PresenceAck::Rejected { reason } => {
                                            let _ = tx.send(Err(reason));
                                        }
                                        _ => {
                                            let _ = tx.send(Ok(()));
                                        }
                                    }
                                    continue;
                                }
                                if let PresenceAck::Directory { entries } = response {
                                    for raw_env in entries {
                                        if let Ok(verified) = presence_dir.ingest(
                                            &raw_env,
                                            now_ms,
                                            allow_private,
                                        ) {
                                            if let Ok(mut t) = telemetry.lock() {
                                                t.apply_directory_presence(
                                                    verified,
                                                    Some(&local_peer_id),
                                                    Instant::now(),
                                                    now_ms,
                                                    allow_private,
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Presence(
                        request_response::Event::OutboundFailure {
                            request_id, error, ..
                        },
                    )) => {
                        if let Some((ref ids, _)) = offline_flush_waiter {
                            if ids.contains(&request_id) {
                                if let Some((_, tx)) = offline_flush_waiter.take() {
                                    let _ = tx.send(());
                                }
                            }
                        }
                        if let Some(tx) = pending_presence_replies.remove(&request_id) {
                            let _ = tx.send(Err(format!("Presence sync failed: {error}")));
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::FileStream(fs_event)) => match fs_event {
                        FileStreamEvent::OutboundStream {
                            peer_id,
                            transfer_id,
                            mut stream,
                        } => {
                            let peer_str = peer_id.to_string();
                            let slot = transfers.lock().ok().and_then(|tr| {
                                tr.outbound_sources
                                    .get(&transfer_id)
                                    .filter(|s| s.peer_id == peer_str)
                                    .cloned()
                            });
                            if let Some(slot) = slot {
                                let tr_arc = Arc::clone(&transfers);
                                let tid = transfer_id.clone();
                                tokio::spawn(async move {
                                    let outcome = send_file_over_stream(
                                        &mut stream,
                                        &tid,
                                        &slot.file_path,
                                        slot.file_size,
                                        &slot.cancel_flag,
                                        |bytes, speed| {
                                            if let Ok(mut tr) = tr_arc.lock() {
                                                tr.update_progress(&tid, bytes, speed);
                                            }
                                        },
                                    )
                                    .await;

                                    if let Ok(mut tr) = tr_arc.lock() {
                                        let already_terminal = tr
                                            .records
                                            .get(&tid)
                                            .is_some_and(|r| r.status.is_terminal());
                                        if !already_terminal {
                                            match outcome {
                                                Ok(done) => {
                                                    if let Some(rec) = tr.records.get_mut(&tid) {
                                                        rec.bytes_transferred = done.bytes_transferred;
                                                    }
                                                    tr.set_terminal_status(
                                                        &tid,
                                                        TransferStatus::Completed,
                                                        VerificationStatus::Verified,
                                                        Some(done.sha256),
                                                        None,
                                                        None,
                                                    );
                                                }
                                                Err(err) => {
                                                    let status = if slot.cancel_flag.load(Ordering::Relaxed) {
                                                        TransferStatus::Cancelled
                                                    } else {
                                                        TransferStatus::Failed
                                                    };
                                                    tr.set_terminal_status(
                                                        &tid,
                                                        status,
                                                        VerificationStatus::Failed,
                                                        None,
                                                        None,
                                                        Some(err),
                                                    );
                                                }
                                            }
                                        }
                                    }
                                });
                            }
                        }
                        FileStreamEvent::OutboundStreamError {
                            transfer_id, error,
                        } => {
                            if let Ok(mut tr) = transfers.lock() {
                                tr.set_terminal_status(
                                    &transfer_id,
                                    TransferStatus::Failed,
                                    VerificationStatus::NotApplicable,
                                    None,
                                    None,
                                    Some(error),
                                );
                            }
                        }
                        FileStreamEvent::InboundStream {
                            peer_id,
                            mut stream,
                        } => {
                            let peer_str = peer_id.to_string();
                            let tel_arc = Arc::clone(&telemetry);
                            let tr_arc = Arc::clone(&transfers);
                            let _ = &self_cmd_tx;
                            tokio::spawn(async move {
                                let is_approved = tel_arc
                                    .lock()
                                    .map(|t| t.active_connections.contains_key(&peer_str))
                                    .unwrap_or(false);
                                if !is_approved {
                                    return;
                                }

                                let Ok((tid, header_size)) = read_stream_header(&mut stream).await else {
                                    return;
                                };

                                // Only proceed if this exact (peer_id, transfer_id, file_size) was explicitly approved!
                                let slot = tr_arc.lock().ok().and_then(|mut tr| {
                                    let valid = tr.approved_inbound.get(&tid).is_some_and(|s| {
                                        s.peer_id == peer_str && s.expected_size == header_size
                                    });
                                    if valid {
                                        tr.approved_inbound.remove(&tid)
                                    } else {
                                        None
                                    }
                                });

                                let Some(slot) = slot else {
                                    return;
                                };

                                let outcome = receive_file_from_stream(
                                    &mut stream,
                                    slot.expected_size,
                                    &slot.temp_path,
                                    &slot.final_path,
                                    &slot.cancel_flag,
                                    |bytes, speed| {
                                        if let Ok(mut tr) = tr_arc.lock() {
                                            tr.update_progress(&tid, bytes, speed);
                                        }
                                    },
                                )
                                .await;

                                if let Ok(mut tr) = tr_arc.lock() {
                                    let already_terminal = tr
                                        .records
                                        .get(&tid)
                                        .is_some_and(|r| r.status.is_terminal());
                                    if !already_terminal {
                                        match outcome {
                                            Ok(done) => {
                                                if let Some(rec) = tr.records.get_mut(&tid) {
                                                    rec.bytes_transferred = done.bytes_transferred;
                                                }
                                                tr.set_terminal_status(
                                                    &tid,
                                                    TransferStatus::Completed,
                                                    VerificationStatus::Verified,
                                                    Some(done.sha256),
                                                    Some(slot.final_path.to_string_lossy().to_string()),
                                                    None,
                                                );
                                            }
                                            Err(err) => {
                                                let status = if slot.cancel_flag.load(Ordering::Relaxed) {
                                                    TransferStatus::Cancelled
                                                } else {
                                                    TransferStatus::Failed
                                                };
                                                tr.set_terminal_status(
                                                    &tid,
                                                    status,
                                                    VerificationStatus::Failed,
                                                    None,
                                                    None,
                                                    Some(err),
                                                );
                                            }
                                        }
                                    }
                                }
                            });
                        }
                    },
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Mdns(mdns_ev)) => {
                        let now = Instant::now();
                        let now_ms = current_epoch_ms();
                        match mdns_ev {
                            ShadowMdnsEvent::Discovered {
                                peers,
                                remote_generation,
                            }
                            | ShadowMdnsEvent::Refreshed {
                                peers,
                                remote_generation,
                            } => {
                                if let Ok(mut t) = telemetry.lock() {
                                    t.record_discovered_peers_with_generation(
                                        peers,
                                        Some(&local_peer_id),
                                        now,
                                        now_ms,
                                        mdns_ttl + Duration::from_secs(3),
                                        remote_generation,
                                        true,
                                    );
                                    t.discovery_error = None;
                                }
                            }
                            ShadowMdnsEvent::Withdrawn {
                                peer_id,
                                remote_generation,
                                reason,
                            } => {
                                if let Ok(mut t) = telemetry.lock() {
                                    t.withdraw_discovered_peer(
                                        &peer_id.to_string(),
                                        Some(&local_peer_id),
                                        remote_generation,
                                        &reason,
                                        now,
                                        now_ms,
                                    );
                                }
                            }
                            ShadowMdnsEvent::Expired(list) => {
                                if let Ok(mut t) = telemetry.lock() {
                                    t.expire_discovered_peers_logged(
                                        list,
                                        Some(&local_peer_id),
                                        now_ms,
                                    );
                                }
                            }
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Identify(identify::Event::Received {
                        peer_id,
                        connection_id,
                        info,
                    })) => {
                        let accepted_public = telemetry
                            .lock()
                            .ok()
                            .is_some_and(|mut t| {
                                t.record_public_address_candidate(&info.observed_addr, Some(&local_peer_id))
                            });
                        if accepted_public {
                            swarm.add_external_address(strip_trailing_p2p(&info.observed_addr));
                            if internet_enabled {
                                publish_signed_presence(
                                    &mut swarm,
                                    &keypair,
                                    &local_peer_id,
                                    &telemetry,
                                    &signaling_circuits,
                                );
                            }
                        }

                        // Auto-detect optional ephemeral DCUtR signaling support on configured bootstrap peers.
                        let supports_signaling_hop = info
                            .protocols
                            .iter()
                            .any(|p| p == &StreamProtocol::new("/libp2p/circuit/relay/0.2.0/hop"));
                        if internet_enabled && supports_signaling_hop {
                            if let Some((_, boot_addr)) =
                                bootstrap_peers.iter().find(|(pid, _)| pid == &peer_id)
                            {
                                if !signaling_listeners.contains_key(&peer_id) {
                                    let circuit_addr = ensure_peer_p2p_suffix(boot_addr, peer_id)
                                        .with(Protocol::P2pCircuit);
                                    if let Ok(lid) = swarm.listen_on(circuit_addr) {
                                        signaling_listeners.insert(peer_id, lid);
                                    }
                                }
                            }
                        }

                        if !relayed_connections.contains(&connection_id)
                            && info
                                .protocols
                                .iter()
                                .any(|p| p == &StreamProtocol::new(GLOBAL_PRESENCE_PROTOCOL))
                        {
                            presence_peers.insert(peer_id);
                            if internet_enabled
                                && swarm.is_connected(&peer_id)
                                && !peer_has_open_signaling(
                                    &peer_id,
                                    &relayed_connections,
                                    &raw_peer_connections,
                                )
                            {
                                let candidates = collect_local_presence_candidates(
                                    &telemetry,
                                    &signaling_circuits,
                                    !autonat_only_global_ips,
                                );
                                if let Ok(env) = sign_presence_envelope(
                                    &keypair,
                                    &candidates,
                                    PresenceStatus::Online,
                                    GLOBAL_PRESENCE_TTL_SECS,
                                    current_epoch_ms(),
                                    !autonat_only_global_ips,
                                ) {
                                    swarm
                                        .behaviour_mut()
                                        .presence
                                        .send_request(&peer_id, PresenceWire::Announce { envelope: env });
                                }
                                swarm
                                    .behaviour_mut()
                                    .presence
                                    .send_request(&peer_id, PresenceWire::FetchDirectory { limit: 200 });
                            }
                        }

                        if info
                            .protocols
                            .iter()
                            .any(|p| p == &StreamProtocol::new(SHADOWSHARE_KAD_PROTOCOL))
                        {
                            for addr in info.listen_addrs {
                                if !is_relayed_multiaddr(&addr)
                                    && (is_public_multiaddr(&addr) || !autonat_only_global_ips)
                                {
                                    swarm
                                        .behaviour_mut()
                                        .kad
                                        .add_address(&peer_id, strip_trailing_p2p(&addr));
                                }
                            }
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::RelayClient(relay_ev)) => {
                        let now_ms = current_epoch_ms();
                        match relay_ev {
                            relay::client::Event::ReservationReqAccepted { relay_peer_id, .. } => {
                                let circ = signaling_circuits
                                    .get(&relay_peer_id)
                                    .cloned()
                                    .or_else(|| {
                                        bootstrap_peers
                                            .iter()
                                            .find(|(pid, _)| pid == &relay_peer_id)
                                            .map(|(pid, base)| {
                                                ensure_peer_p2p_suffix(base, *pid)
                                                    .with(Protocol::P2pCircuit)
                                                    .with(Protocol::P2p(keypair.public().to_peer_id()))
                                            })
                                    });
                                if let Some(circ_addr) = circ {
                                    signaling_circuits.insert(relay_peer_id, circ_addr);
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.update_bootstrap_status(
                                            &relay_peer_id.to_string(),
                                            InfrastructureStatus::Connected,
                                            Some(true),
                                            None,
                                        );
                                        t.nat_traversal_summary = format!(
                                            "DCUtR signaling rendezvous ready via bootstrap helper {relay_peer_id} (direct-only mode)"
                                        );
                                        t.push_lifecycle_log(ConnectionLifecycleLog {
                                            timestamp_ms: now_ms,
                                            local_peer_id: local_peer_id.clone(),
                                            remote_peer_id: Some(relay_peer_id.to_string()),
                                            connection_id: None,
                                            remote_address: None,
                                            discovery_generation: None,
                                            event_type: "SignalingRendezvousReady".to_string(),
                                            connection_state: "DiscoveringPeer".to_string(),
                                            request_id: None,
                                            approval_deadline_ms: None,
                                            reason: Some("Bootstrap helper registered for ephemeral DCUtR NAT traversal signaling".to_string()),
                                            initiator: Some("remote".to_string()),
                                        });
                                    }
                                    if internet_enabled {
                                        publish_signed_presence(
                                            &mut swarm,
                                            &keypair,
                                            &local_peer_id,
                                            &telemetry,
                                            &signaling_circuits,
                                        );
                                    }
                                }
                            }
                            relay::client::Event::OutboundCircuitEstablished {
                                relay_peer_id, ..
                            }
                            | relay::client::Event::InboundCircuitEstablished {
                                src_peer_id: relay_peer_id, ..
                            } => {
                                if let Ok(mut t) = telemetry.lock() {
                                    t.push_lifecycle_log(ConnectionLifecycleLog {
                                        timestamp_ms: now_ms,
                                        local_peer_id: local_peer_id.clone(),
                                        remote_peer_id: Some(relay_peer_id.to_string()),
                                        connection_id: None,
                                        remote_address: None,
                                        discovery_generation: None,
                                        event_type: "SignalingCircuitOpened".to_string(),
                                        connection_state: "CoordinatingNatTraversal".to_string(),
                                        request_id: None,
                                        approval_deadline_ms: None,
                                        reason: Some("Temporary Circuit Relay v2 signaling link opened strictly for DCUtR hole punching".to_string()),
                                        initiator: Some("system".to_string()),
                                    });
                                }
                            }
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Autonat(autonat_ev)) => {
                        match autonat_ev {
                            autonat::Event::StatusChanged { new, .. } => {
                                let confidence = swarm.behaviour().autonat.confidence();
                                let is_truly_public = match &new {
                                    autonat::NatStatus::Public(addr) => {
                                        is_public_multiaddr(addr) || !autonat_only_global_ips
                                    }
                                    _ => false,
                                };
                                if is_truly_public {
                                    swarm.behaviour_mut().kad.set_mode(Some(kad::Mode::Server));
                                    if let autonat::NatStatus::Public(ref addr) = new {
                                        swarm.add_external_address(strip_trailing_p2p(addr));
                                    }
                                } else {
                                    swarm.behaviour_mut().kad.set_mode(Some(kad::Mode::Client));
                                }

                                let diag = match &new {
                                    autonat::NatStatus::Public(a) => {
                                        Some(format!("Public reachability confirmed at {a}"))
                                    }
                                    autonat::NatStatus::Private => Some(
                                        "Behind NAT — outbound direct TCP dials supported; inbound peers coordinate DCUtR NAT hole punching.".to_string(),
                                    ),
                                    autonat::NatStatus::Unknown => {
                                        Some("AutoNAT probing direct reachability...".to_string())
                                    }
                                };
                                if let Ok(mut t) = telemetry.lock() {
                                    if is_truly_public && !autonat_only_global_ips {
                                        if let autonat::NatStatus::Public(ref addr) = new {
                                            t.reachability = super::state::InternetReachability::Public;
                                            t.reachability_confidence = confidence;
                                            t.autonat_diagnostics = diag.clone();
                                            if t.internet_enabled {
                                                t.internet_stage = DirectConnectionStage::DiscoveringPeer;
                                            }
                                            let clean = strip_trailing_p2p(addr).to_string();
                                            if !t.public_addresses.contains(&clean) {
                                                t.public_addresses.push(clean);
                                            }
                                            t.recompute_shareable_addresses(Some(&local_peer_id));
                                            t.bump_status_version();
                                        }
                                    } else {
                                        t.record_autonat_status(
                                            &new,
                                            confidence,
                                            Some(&local_peer_id),
                                            diag,
                                        );
                                    }
                                }
                                if internet_enabled {
                                    publish_signed_presence(
                                        &mut swarm,
                                        &keypair,
                                        &local_peer_id,
                                        &telemetry,
                                        &signaling_circuits,
                                    );
                                }
                            }
                            autonat::Event::OutboundProbe(autonat::OutboundProbeEvent::Error {
                                error,
                                ..
                            }) => {
                                if let Ok(mut t) = telemetry.lock() {
                                    if t.autonat_diagnostics.is_none() {
                                        t.autonat_diagnostics = Some(format!(
                                            "AutoNAT probe inconclusive ({error:?}); direct dials & DCUtR NAT hole punching available."
                                        ));
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Dcutr(dcutr::Event {
                        remote_peer_id,
                        result,
                    })) => {
                        let peer_str = remote_peer_id.to_string();
                        let now_ms = current_epoch_ms();
                        match result {
                            Ok(conn_id) => {
                                if relayed_connections.contains(&conn_id) {
                                    // Defense-in-depth: never accept a relayed connection as a DCUtR direct result.
                                    close_signaling_links_for_peer(
                                        &mut swarm,
                                        remote_peer_id,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                        &mut active_signaling_links,
                                        &mut locally_closed_connections,
                                    );
                                    if let Some(attempt) = pending_dials.remove(&remote_peer_id) {
                                        let err = "DCUtR reported a non-direct connection; direct P2P required.".to_string();
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_dcutr_failure(&peer_str, err.clone(), now_ms);
                                        }
                                        let _ = attempt.reply.send(Err(err));
                                    }
                                    continue;
                                }

                                nat_punch_established_peers.insert(remote_peer_id);
                                close_signaling_links_for_peer(
                                    &mut swarm,
                                    remote_peer_id,
                                    &relayed_connections,
                                    &raw_peer_connections,
                                    &mut active_signaling_links,
                                    &mut locally_closed_connections,
                                );

                                let conn_str = conn_id.to_string();
                                let direct_addr = find_open_direct_connection(
                                    &remote_peer_id,
                                    &relayed_connections,
                                    &raw_peer_connections,
                                )
                                .map(|(_, a)| a)
                                .unwrap_or_else(|| "Verified Direct TCP".to_string());

                                if let Some(attempt) = pending_dials.remove(&remote_peer_id) {
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.mark_establishing_direct_after_dcutr(
                                            &peer_str,
                                            Some(direct_addr.clone()),
                                            now_ms,
                                        );
                                    }
                                    pending_post_dcutr_approvals.insert(
                                        remote_peer_id,
                                        PendingPostDcutrApproval {
                                            direct_conn_id: conn_id,
                                            direct_addr,
                                            require_connection_approval: attempt.require_connection_approval,
                                            started_at: Instant::now(),
                                            reply: Some(attempt.reply),
                                        },
                                    );
                                    maybe_start_post_dcutr_approval(
                                        remote_peer_id,
                                        &mut swarm,
                                        &telemetry,
                                        &local_peer_id,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                        &mut pending_post_dcutr_approvals,
                                        &mut pending_outbound_approvals,
                                    );
                                } else if pending_post_dcutr_approvals.contains_key(&remote_peer_id) {
                                    maybe_start_post_dcutr_approval(
                                        remote_peer_id,
                                        &mut swarm,
                                        &telemetry,
                                        &local_peer_id,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                        &mut pending_post_dcutr_approvals,
                                        &mut pending_outbound_approvals,
                                    );
                                } else if let Ok(mut t) = telemetry.lock() {
                                    if t.active_connections.contains_key(&peer_str) {
                                        let _ = t.record_approved_direct_connection(
                                            &peer_str,
                                            &conn_str,
                                            direct_addr,
                                            false,
                                            true,
                                            Some("Direct P2P established via DCUtR NAT hole punch.".to_string()),
                                            now_ms,
                                        );
                                    } else {
                                        t.mark_establishing_direct_after_dcutr(
                                            &peer_str,
                                            Some(direct_addr),
                                            now_ms,
                                        );
                                    }
                                }
                            }
                            Err(err) => {
                                let has_direct = find_open_direct_connection(
                                    &remote_peer_id,
                                    &relayed_connections,
                                    &raw_peer_connections,
                                )
                                .is_some();
                                let already_has_session = has_direct
                                    || pending_post_dcutr_approvals.contains_key(&remote_peer_id)
                                    || pending_outbound_approvals.values().any(|p| p.peer_id == remote_peer_id)
                                    || telemetry
                                        .lock()
                                        .ok()
                                        .is_some_and(|t| t.active_connections.contains_key(&peer_str));

                                if already_has_session {
                                    close_signaling_links_for_peer(
                                        &mut swarm,
                                        remote_peer_id,
                                        &relayed_connections,
                                        &raw_peer_connections,
                                        &mut active_signaling_links,
                                        &mut locally_closed_connections,
                                    );
                                    continue;
                                }

                                close_signaling_links_for_peer(
                                    &mut swarm,
                                    remote_peer_id,
                                    &relayed_connections,
                                    &raw_peer_connections,
                                    &mut active_signaling_links,
                                    &mut locally_closed_connections,
                                );
                                nat_punch_established_peers.remove(&remote_peer_id);
                                swarm.behaviour_mut().keepalive.set_approved(remote_peer_id, false);
                                swarm.behaviour_mut().file_stream.set_peer_approved(remote_peer_id, false);

                                let fail_msg = format!(
                                    "Direct TCP hole punching failed ({err}); temporary signaling circuit closed and no relayed fallback will be used."
                                );
                                if let Ok(mut t) = telemetry.lock() {
                                    t.record_dcutr_failure(&peer_str, fail_msg.clone(), now_ms);
                                    t.push_lifecycle_log(ConnectionLifecycleLog {
                                        timestamp_ms: now_ms,
                                        local_peer_id: local_peer_id.clone(),
                                        remote_peer_id: Some(peer_str),
                                        connection_id: None,
                                        remote_address: None,
                                        discovery_generation: None,
                                        event_type: "DcutrFailedSignalingClosed".to_string(),
                                        connection_state: "DirectConnectionFailed".to_string(),
                                        request_id: None,
                                        approval_deadline_ms: None,
                                        reason: Some(fail_msg.clone()),
                                        initiator: Some("system".to_string()),
                                    });
                                }
                                if let Some(attempt) = pending_dials.remove(&remote_peer_id) {
                                    let _ = attempt.reply.send(Err(fail_msg));
                                }
                            }
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Kad(
                        kad::Event::OutboundQueryProgressed { id, result, .. },
                    )) => match result {
                        kad::QueryResult::Bootstrap(Ok(kad::BootstrapOk {
                            num_remaining: 0,
                            ..
                        })) => {
                            if let Ok(mut t) = telemetry.lock() {
                                t.dht_status = "Bootstrapped".to_string();
                                t.bump_status_version();
                            }
                            if internet_enabled {
                                publish_signed_presence(
                                    &mut swarm,
                                    &keypair,
                                    &local_peer_id,
                                    &telemetry,
                                    &signaling_circuits,
                                );
                            }
                        }
                        kad::QueryResult::Bootstrap(Err(err)) => {
                            if let Ok(mut t) = telemetry.lock() {
                                t.dht_status = format!("Bootstrap retrying ({err:?})");
                            }
                        }
                        kad::QueryResult::PutRecord(Ok(_)) => {
                            if let Ok(mut t) = telemetry.lock() {
                                t.dht_status = "Active (signed presence published)".to_string();
                                t.bump_status_version();
                            }
                        }
                        kad::QueryResult::GetRecord(Ok(kad::GetRecordOk::FoundRecord(
                            kad::PeerRecord { record, .. },
                        ))) => {
                            let expected_peer = pending_kad_lookups
                                .get(&id)
                                .map(|(p, ..)| *p)
                                .or_else(|| peer_id_from_kad_key(&record.key));

                            if let Some(verified_peer) = expected_peer {
                                if let Ok(verified) = verify_peer_presence(
                                    &verified_peer,
                                    &record.value,
                                    current_epoch_ms(),
                                ) {
                                    for addr in &verified.direct_addrs {
                                        if !is_relayed_multiaddr(addr)
                                            && (is_public_multiaddr(addr) || !autonat_only_global_ips)
                                        {
                                            swarm
                                                .behaviour_mut()
                                                .kad
                                                .add_address(&verified_peer, strip_trailing_p2p(addr));
                                        }
                                    }
                                    let accepted = telemetry
                                        .lock()
                                        .ok()
                                        .map(|mut t| {
                                            t.record_internet_discovered_peer(
                                                verified_peer,
                                                verified.direct_addrs,
                                                verified.signaling_addrs,
                                                PeerDiscoverySource::InternetDht,
                                                Some(&local_peer_id),
                                                Instant::now(),
                                                current_epoch_ms(),
                                                Duration::from_secs(INTERNET_PEER_DISCOVERY_TTL_SECS),
                                            )
                                        })
                                        .unwrap_or(0);

                                    if accepted > 0 {
                                        if let Some((_, _, reply, _)) = pending_kad_lookups.remove(&id) {
                                            let _ = reply.send(Ok(()));
                                        }
                                    }
                                }
                            }
                        }
                        kad::QueryResult::GetRecord(Ok(
                            kad::GetRecordOk::FinishedWithNoAdditionalRecord { .. },
                        )) => {
                            if let Some((pid, _, reply, found)) = pending_kad_lookups.remove(&id) {
                                if !found {
                                    let _ = reply.send(Err(format!(
                                        "No signed presence record found in Kademlia DHT for peer {pid}."
                                    )));
                                }
                            }
                        }
                        kad::QueryResult::GetRecord(Err(err)) => {
                            if let Some((pid, _, reply, found)) = pending_kad_lookups.remove(&id) {
                                if !found {
                                    let _ = reply.send(Err(format!(
                                        "DHT lookup failed for peer {pid}: {err:?}"
                                    )));
                                }
                            }
                        }
                        _ => {}
                    },
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Identify(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::Ping(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::Approval(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::PeerControl(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::DirectMessaging(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::Presence(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::Keepalive(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::Kad(_))
                    | _ => {}
                }
            }
        }
    }
}

async fn cleanup_handles(guard: &mut NetworkInner) {
    guard.command_tx = None;
    if let Some(tx) = guard.shutdown_tx.take() {
        let _ = tx.send(());
    }
    if let Some(handle) = guard.task_handle.take() {
        let abort_handle = handle.abort_handle();
        if tokio::time::timeout(SHUTDOWN_TIMEOUT, handle)
            .await
            .is_err()
        {
            abort_handle.abort();
        }
    }
}

fn build_status_snapshot(guard: &NetworkInner) -> NetworkNodeStatus {
    let telemetry = guard.telemetry.lock().ok();
    let listening_addresses = telemetry
        .as_ref()
        .map(|t| t.listening_addresses.clone())
        .unwrap_or_default();
    let discovered_peers = telemetry
        .as_ref()
        .map(|t| {
            t.discovered_peers
                .values()
                .map(|p| {
                    let mut cloned = p.clone();
                    cloned.is_connected = t.active_connections.contains_key(&p.peer_id);
                    cloned
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let connected_peer_details = telemetry
        .as_ref()
        .map(|t| t.connected_peer_details())
        .unwrap_or_default();
    let peer_connection_states = telemetry
        .as_ref()
        .map(|t| t.connection_states.values().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    let pending_connection_requests = telemetry
        .as_ref()
        .map(|t| t.pending_request_snapshots())
        .unwrap_or_default();
    let recent_lifecycle_events = telemetry
        .as_ref()
        .map(|t| t.recent_events.iter().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    let connected_peers = connected_peer_details.len();
    let telemetry_err = telemetry.as_ref().and_then(|t| t.last_error.clone());
    let telemetry_disc_err = telemetry.as_ref().and_then(|t| t.discovery_error.clone());
    let status_version = telemetry.as_ref().map_or(0, |t| t.status_version);
    let discovery_generation = telemetry
        .as_ref()
        .map(|t| t.local_discovery_generation)
        .filter(|g| *g > 0)
        .unwrap_or(guard.discovery_generation);

    let is_running = guard.state == NodeLifecycleState::Running;
    let is_listening = is_running && !listening_addresses.is_empty();
    let uptime_seconds = if is_running {
        guard.started_at.map(|t| t.elapsed().as_secs())
    } else {
        None
    };
    let internet_status = telemetry
        .as_ref()
        .map(|t| t.internet_snapshot(guard.local_peer_id.as_deref()))
        .unwrap_or_default();

    NetworkNodeStatus {
        state: guard.state,
        listen_mode: guard.listen_mode,
        local_peer_id: guard.local_peer_id.clone(),
        listening_addresses,
        is_listening,
        discovery_state: guard.discovery_state,
        discovery_generation,
        status_version,
        discovery_error: guard.discovery_error.clone().or(telemetry_disc_err),
        discovered_peers,
        connected_peers,
        connected_peer_details,
        peer_connection_states,
        pending_connection_requests,
        recent_lifecycle_events,
        transport: "TCP + DNS".to_string(),
        security: "Noise".to_string(),
        multiplexer: "Yamux".to_string(),
        identify_status: if is_running { "Active" } else { "Inactive" }.to_string(),
        ping_status: if is_running { "Active" } else { "Inactive" }.to_string(),
        uptime_seconds,
        last_error: guard.last_error.clone().or(telemetry_err),
        internet_status,
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::*;
    use crate::identity::storage::StorageError;

    #[derive(Clone, Default)]
    struct TestSecretStore {
        secret: Rc<RefCell<Option<Vec<u8>>>>,
    }

    impl TestSecretStore {
        fn new() -> Self {
            Self::default()
        }
    }

    impl SecretStore for TestSecretStore {
        fn backend_name(&self) -> &'static str {
            "Test Secret Store"
        }

        fn load_keypair_bytes(&self) -> Result<Option<Vec<u8>>, StorageError> {
            Ok(self.secret.borrow().clone())
        }

        fn save_keypair_bytes(&self, bytes: &[u8]) -> Result<(), StorageError> {
            *self.secret.borrow_mut() = Some(bytes.to_vec());
            Ok(())
        }
    }

    fn create_test_identity() -> (IdentityService<TestSecretStore>, String) {
        let store = TestSecretStore::new();
        let service = IdentityService::new(store);
        let created = service.create_identity().expect("identity should create");
        let peer_id = created.peer_id.expect("peer_id should exist");
        (service, peer_id)
    }

    async fn wait_for_pending_request(node: &NetworkManager) -> String {
        for _ in 0..300 {
            let snap = node.pending_requests_snapshot().await;
            if let Some(req) = snap.pending_requests.first() {
                return req.request_id.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("timed out waiting for incoming approval request");
    }

    async fn connect_and_approve_pair(
        node_a: &NetworkManager,
        node_b: &NetworkManager,
        peer_b_str: &str,
        status_b: &NetworkNodeStatus,
    ) {
        let peer_b = PeerId::from_str(peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_b, addr_b).await;

        let task = {
            let node_a = node_a.clone();
            let peer_b_str = peer_b_str.to_string();
            tokio::spawn(async move { node_a.connect_to_peer(&peer_b_str).await })
        };
        let req_id = wait_for_pending_request(node_b).await;
        node_b.accept_connection_request(&req_id).await.unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn stop_discovery_withdraws_from_connected_peer_without_disconnecting() {
        let (id_a, peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::new();
        let node_b = NetworkManager::new();

        let status_a = node_a.start_local_network_discovery(&id_a).await.unwrap();
        let status_b = node_b.start_local_network_discovery(&id_b).await.unwrap();

        // Connect A -> B and approve
        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;

        // Simulate B having discovered A over mDNS
        let peer_a = PeerId::from_str(&peer_a_str).unwrap();
        let addr_a: Multiaddr = status_a.listening_addresses[0].parse().unwrap();
        node_b.inject_discovered_peer_for_test(peer_a, addr_a).await;
        assert!(
            node_b
                .discovered_peers_snapshot()
                .await
                .discovered_peers
                .iter()
                .any(|p| p.peer_id == peer_a_str)
        );

        // Stop discovery on A -> A withdraws from B's discovered list, while approved connection STAYS ALIVE!
        let a_after_stop = node_a.stop_local_network_discovery().await.unwrap();
        assert_eq!(a_after_stop.discovery_state, DiscoveryState::Inactive);
        assert_eq!(a_after_stop.connected_peers, 1);

        for _ in 0..20 {
            if !node_b
                .discovered_peers_snapshot()
                .await
                .discovered_peers
                .iter()
                .any(|p| p.peer_id == peer_a_str)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            !node_b
                .discovered_peers_snapshot()
                .await
                .discovered_peers
                .iter()
                .any(|p| p.peer_id == peer_a_str)
        );
        assert_eq!(node_b.status().await.connected_peers, 1);

        // Restarting discovery works cleanly while preserving connection
        let a_restarted = node_a.start_local_network_discovery(&id_a).await.unwrap();
        assert_eq!(a_restarted.discovery_state, DiscoveryState::Active);
        assert_eq!(a_restarted.connected_peers, 1);

        // Stopping node itself closes connections
        let a_stopped = node_a.stop().await;
        assert_eq!(a_stopped.connected_peers, 0);
        node_b.stop().await;
    }

    #[tokio::test]
    async fn end_to_end_p2p_file_transfer_approval_streaming_and_sha256_verification() {
        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-e2e-tx-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        let src_dir = test_dir.join("sender");
        let dst_dir = test_dir.join("receiver");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let (id_a, _) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::with_stage25_timeouts(
            Duration::from_secs(10),
            Duration::from_secs(20),
            Duration::from_secs(15),
            Duration::from_secs(10),
            src_dir.clone(),
        );
        let node_b = NetworkManager::with_stage25_timeouts(
            Duration::from_secs(10),
            Duration::from_secs(20),
            Duration::from_secs(15),
            Duration::from_secs(10),
            dst_dir.clone(),
        );

        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;

        // Create a multi-chunk 300 KB test file
        let payload: Vec<u8> = (0..300_000).map(|i| (i % 199) as u8).collect();
        let src_file = src_dir.join("bundle.bin");
        std::fs::write(&src_file, &payload).unwrap();

        // Unauthorized peer must be rejected
        let random_peer = PeerId::random().to_string();
        assert!(
            node_a
                .send_file_to_peer(&random_peer, src_file.to_str().unwrap())
                .await
                .is_err()
        );

        // Duplicate send of same file while active must be rejected
        let offered = node_a
            .send_file_to_peer(&peer_b_str, src_file.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(offered.status, TransferStatus::PendingApproval);
        assert!(
            node_a
                .send_file_to_peer(&peer_b_str, src_file.to_str().unwrap())
                .await
                .is_err()
        );

        // Wait for offer to arrive on Node B
        let mut incoming_id = None;
        for _ in 0..40 {
            let state = node_b.get_transfers_state().await;
            if let Some(req) = state.pending_incoming.first() {
                incoming_id = Some(req.transfer_id.clone());
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let tid = incoming_id.expect("incoming offer should arrive on Node B");

        // Accept on Node B -> triggers real Libp2p FileStream transfer
        node_b.accept_file_transfer(&tid).await.unwrap();

        // Wait for both sides to complete and verify SHA-256
        let mut completed_b = false;
        let mut completed_a = false;
        for _ in 0..80 {
            let sb = node_b.get_transfers_state().await;
            let sa = node_a.get_transfers_state().await;
            completed_b = sb
                .completed_transfers
                .iter()
                .any(|r| r.transfer_id == tid && r.status == TransferStatus::Completed);
            completed_a = sa
                .completed_transfers
                .iter()
                .any(|r| r.transfer_id == tid && r.status == TransferStatus::Completed);
            if completed_a && completed_b {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            completed_a && completed_b,
            "transfer must complete on both peers"
        );

        let sb = node_b.get_transfers_state().await;
        let sa = node_a.get_transfers_state().await;
        let rec_b = sb
            .completed_transfers
            .iter()
            .find(|r| r.transfer_id == tid)
            .unwrap();
        let rec_a = sa
            .completed_transfers
            .iter()
            .find(|r| r.transfer_id == tid)
            .unwrap();
        assert_eq!(rec_b.verification_status, VerificationStatus::Verified);
        assert_eq!(rec_a.sha256, rec_b.sha256);
        assert_eq!(std::fs::read(dst_dir.join("bundle.bin")).unwrap(), payload);

        // Attempting to send same filename again must be rejected on accept (no overwrite!)
        let offered2 = node_a
            .send_file_to_peer(&peer_b_str, src_file.to_str().unwrap())
            .await
            .unwrap();
        for _ in 0..40 {
            if node_b
                .get_transfers_state()
                .await
                .pending_incoming
                .iter()
                .any(|p| p.transfer_id == offered2.transfer_id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let overwrite_err = node_b
            .accept_file_transfer(&offered2.transfer_id)
            .await
            .unwrap_err();
        assert!(overwrite_err.contains("already exists"));

        node_a.stop().await;
        node_b.stop().await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn rejecting_and_timing_out_file_transfers_prevent_disk_writes() {
        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-rej-tx-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        let src_dir = test_dir.join("sender");
        let dst_dir = test_dir.join("receiver");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let (id_a, _) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::with_stage25_timeouts(
            Duration::from_secs(10),
            Duration::from_secs(20),
            Duration::from_secs(15),
            Duration::from_millis(300),
            src_dir.clone(),
        );
        let node_b = NetworkManager::with_stage25_timeouts(
            Duration::from_secs(10),
            Duration::from_secs(20),
            Duration::from_secs(15),
            Duration::from_millis(300),
            dst_dir.clone(),
        );

        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;

        let src_file = src_dir.join("secret.txt");
        std::fs::write(&src_file, b"do-not-save").unwrap();

        // 1. Test explicit Rejection
        let offer1 = node_a
            .send_file_to_peer(&peer_b_str, src_file.to_str().unwrap())
            .await
            .unwrap();
        for _ in 0..40 {
            if !node_b
                .get_transfers_state()
                .await
                .pending_incoming
                .is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let rej = node_b
            .reject_file_transfer(&offer1.transfer_id)
            .await
            .unwrap();
        assert_eq!(rej.status, TransferStatus::Rejected);
        assert!(!dst_dir.join("secret.txt").exists());

        for _ in 0..20 {
            if node_a
                .get_transfers_state()
                .await
                .completed_transfers
                .iter()
                .any(|r| {
                    r.transfer_id == offer1.transfer_id && r.status == TransferStatus::Rejected
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            node_a
                .get_transfers_state()
                .await
                .completed_transfers
                .iter()
                .any(
                    |r| r.transfer_id == offer1.transfer_id && r.status == TransferStatus::Rejected
                )
        );

        // 2. Test Consent Timeout (300ms)
        let offer2 = node_a
            .send_file_to_peer(&peer_b_str, src_file.to_str().unwrap())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            node_b
                .get_transfers_state()
                .await
                .pending_incoming
                .is_empty()
        );
        assert!(!dst_dir.join("secret.txt").exists());
        assert!(
            node_a
                .get_transfers_state()
                .await
                .completed_transfers
                .iter()
                .any(|r| r.transfer_id == offer2.transfer_id)
        );

        node_a.stop().await;
        node_b.stop().await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn wildcard_lan_listener_dial_regression_avoids_windows_10048() {
        let (id_a, _) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::new();
        let node_b = NetworkManager::new();

        node_a
            .start_with_identity(&id_a, DEFAULT_LAN_LISTEN_ADDR)
            .await
            .expect("node A binds 0.0.0.0:0");
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LAN_LISTEN_ADDR)
            .await
            .expect("node B binds 0.0.0.0:0");

        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;
        assert_eq!(node_a.status().await.connected_peers, 1);

        node_a.stop().await;
        node_b.stop().await;
    }

    #[tokio::test]
    async fn accepted_connection_remains_alive_past_idle_and_approval_timeouts() {
        let (id_a, peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a =
            NetworkManager::with_timeouts(Duration::from_millis(350), Duration::from_millis(250));
        let node_b =
            NetworkManager::with_timeouts(Duration::from_millis(350), Duration::from_millis(250));

        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;

        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert_eq!(node_a.status().await.connected_peers, 1);
        assert_eq!(node_b.status().await.connected_peers, 1);
        assert!(node_a.ensure_peer_approved(&peer_b_str).await.is_ok());
        assert!(node_b.ensure_peer_approved(&peer_a_str).await.is_ok());

        node_a.disconnect_from_peer(&peer_b_str).await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;

        assert_eq!(node_a.status().await.connected_peers, 0);
        assert_eq!(node_b.status().await.connected_peers, 0);
        assert!(node_a.ensure_peer_approved(&peer_b_str).await.is_err());

        node_a.stop().await;
        node_b.stop().await;
    }

    #[tokio::test]
    async fn noise_rejects_mismatched_expected_peer_id() {
        let (id_a, _) = create_test_identity();
        let (id_b, _) = create_test_identity();

        let node_a = NetworkManager::new();
        let node_b = NetworkManager::new();

        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        let wrong_peer = PeerId::random();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a
            .inject_discovered_peer_for_test(wrong_peer, addr_b)
            .await;

        let err = node_a
            .connect_to_peer(&wrong_peer.to_string())
            .await
            .expect_err("Noise must reject mismatched Peer ID");
        assert!(err.contains("Remote Noise identity mismatch"));

        node_a.stop().await;
        node_b.stop().await;
    }

    #[tokio::test]
    async fn self_connection_and_missing_request_are_rejected() {
        let (identity_service, local_peer_id) = create_test_identity();
        let manager = NetworkManager::new();
        manager
            .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        assert!(
            manager
                .connect_to_peer(&local_peer_id)
                .await
                .unwrap_err()
                .contains("Cannot connect to the local node itself")
        );
        assert!(
            manager
                .accept_connection_request("req-999")
                .await
                .unwrap_err()
                .contains("not found")
        );

        assert!(manager.has_active_task().await);
        manager.stop().await;
        assert!(!manager.has_active_task().await);
    }

    #[tokio::test]
    async fn transfer_cancellation_and_peer_disconnect_cleanup_leave_no_partial_files() {
        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-cancel-disc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        let src_dir = test_dir.join("sender");
        let dst_dir = test_dir.join("receiver");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let (id_a, _) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::with_stage25_timeouts(
            Duration::from_secs(10),
            Duration::from_secs(20),
            Duration::from_secs(15),
            Duration::from_secs(10),
            src_dir.clone(),
        );
        let node_b = NetworkManager::with_stage25_timeouts(
            Duration::from_secs(10),
            Duration::from_secs(20),
            Duration::from_secs(15),
            Duration::from_secs(10),
            dst_dir.clone(),
        );

        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;

        // 1. Outbound cancellation must propagate cleanly to peer B
        let alpha_path = src_dir.join("alpha.bin");
        std::fs::write(&alpha_path, b"cancel-me-before-accept").unwrap();
        let offer1 = node_a
            .send_file_to_peer(&peer_b_str, alpha_path.to_str().unwrap())
            .await
            .unwrap();
        for _ in 0..40 {
            if node_b
                .get_transfers_state()
                .await
                .pending_incoming
                .iter()
                .any(|p| p.transfer_id == offer1.transfer_id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let cancelled = node_a
            .cancel_file_transfer(&offer1.transfer_id)
            .await
            .unwrap();
        assert_eq!(cancelled.status, TransferStatus::Cancelled);

        for _ in 0..30 {
            let sb = node_b.get_transfers_state().await;
            if sb.pending_incoming.is_empty()
                && sb.completed_transfers.iter().any(|r| {
                    r.transfer_id == offer1.transfer_id && r.status == TransferStatus::Cancelled
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let sb_after_cancel = node_b.get_transfers_state().await;
        assert!(sb_after_cancel.pending_incoming.is_empty());
        assert!(
            sb_after_cancel
                .completed_transfers
                .iter()
                .any(|r| r.transfer_id == offer1.transfer_id
                    && r.status == TransferStatus::Cancelled)
        );

        // 2. Peer disconnect cleans up pending/active transfers and leaves zero partial files
        let beta_path = src_dir.join("beta.bin");
        std::fs::write(&beta_path, b"disconnect-during-offer").unwrap();
        let offer2 = node_a
            .send_file_to_peer(&peer_b_str, beta_path.to_str().unwrap())
            .await
            .unwrap();
        for _ in 0..40 {
            if node_b
                .get_transfers_state()
                .await
                .pending_incoming
                .iter()
                .any(|p| p.transfer_id == offer2.transfer_id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        node_a.disconnect_from_peer(&peer_b_str).await.unwrap();
        for _ in 0..40 {
            let sb = node_b.get_transfers_state().await;
            let sa = node_a.get_transfers_state().await;
            if sb.pending_incoming.is_empty()
                && sb.active_transfers.is_empty()
                && sa.active_transfers.is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            node_a
                .get_transfers_state()
                .await
                .active_transfers
                .is_empty()
        );
        assert!(
            node_b
                .get_transfers_state()
                .await
                .pending_incoming
                .is_empty()
        );
        assert!(
            node_b
                .get_transfers_state()
                .await
                .active_transfers
                .is_empty()
        );
        assert_eq!(std::fs::read_dir(&dst_dir).unwrap().count(), 0);

        node_a.stop().await;
        node_b.stop().await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn repeated_stop_and_start_discovery_and_node_shutdown_clean_all_state() {
        let (id_a, peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::new();
        let node_b = NetworkManager::new();

        let mut prev_gen = node_a
            .start_local_network_discovery(&id_a)
            .await
            .unwrap()
            .discovery_generation;
        let status_b = node_b.start_local_network_discovery(&id_b).await.unwrap();

        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;

        let peer_a = PeerId::from_str(&peer_a_str).unwrap();
        let addr_a: Multiaddr = node_a.status().await.listening_addresses[0]
            .parse()
            .unwrap();

        // Repeat Stop -> Duplicate Stop -> Start Discovery 5 times while preserving approved connection
        for _ in 0..5 {
            // Simulate B having discovered A at the active generation `prev_gen`
            {
                let guard = node_b.inner.lock().await;
                if let Ok(mut t) = guard.telemetry.lock() {
                    t.record_discovered_peers_with_generation(
                        vec![(peer_a, addr_a.clone())],
                        Some(&peer_b_str),
                        Instant::now(),
                        current_epoch_ms(),
                        Duration::from_secs(15),
                        Some(prev_gen),
                        true,
                    );
                }
            }

            let stopped = node_a.stop_local_network_discovery().await.unwrap();
            assert_eq!(stopped.discovery_state, DiscoveryState::Inactive);
            assert!(stopped.discovered_peers.is_empty());
            assert_eq!(stopped.connected_peers, 1);

            // Duplicate Stop is harmless & idempotent
            let dup_stopped = node_a.stop_local_network_discovery().await.unwrap();
            assert_eq!(dup_stopped.discovery_state, DiscoveryState::Inactive);
            assert_eq!(dup_stopped.connected_peers, 1);

            for _ in 0..30 {
                if !node_b
                    .discovered_peers_snapshot()
                    .await
                    .discovered_peers
                    .iter()
                    .any(|p| p.peer_id == peer_a_str)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(
                !node_b
                    .discovered_peers_snapshot()
                    .await
                    .discovered_peers
                    .iter()
                    .any(|p| p.peer_id == peer_a_str)
            );
            assert_eq!(node_b.status().await.connected_peers, 1);

            // Stale announcement from withdrawn `prev_gen` cannot resurrect A on B
            {
                let guard = node_b.inner.lock().await;
                if let Ok(mut t) = guard.telemetry.lock() {
                    let inserted = t.record_discovered_peers_with_generation(
                        vec![(peer_a, addr_a.clone())],
                        Some(&peer_b_str),
                        Instant::now(),
                        current_epoch_ms(),
                        Duration::from_secs(15),
                        Some(prev_gen),
                        true,
                    );
                    assert_eq!(inserted, 0);
                }
            }

            let restarted = node_a.start_local_network_discovery(&id_a).await.unwrap();
            assert_eq!(restarted.discovery_state, DiscoveryState::Active);
            assert!(restarted.discovery_generation > prev_gen);
            assert_eq!(restarted.connected_peers, 1);
            prev_gen = restarted.discovery_generation;
        }

        // Stopping Node A sends goodbye/withdrawal, closes connections, and cleans all local peer state
        let final_a = node_a.stop().await;
        assert_eq!(final_a.state, NodeLifecycleState::Stopped);
        assert_eq!(final_a.discovery_state, DiscoveryState::Inactive);
        assert!(final_a.discovered_peers.is_empty());
        assert!(final_a.connected_peer_details.is_empty());
        assert!(final_a.peer_connection_states.is_empty());
        assert!(final_a.pending_connection_requests.is_empty());
        assert!(final_a.listening_addresses.is_empty());

        for _ in 0..30 {
            let sb = node_b.status().await;
            if sb.connected_peers == 0
                && !sb.discovered_peers.iter().any(|p| p.peer_id == peer_a_str)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let sb_final = node_b.status().await;
        assert_eq!(sb_final.connected_peers, 0);
        assert!(
            !sb_final
                .discovered_peers
                .iter()
                .any(|p| p.peer_id == peer_a_str)
        );

        node_b.stop().await;
    }

    #[derive(libp2p::swarm::NetworkBehaviour)]
    #[allow(unreachable_code)]
    struct TestInfraServerBehaviour {
        identify: identify::Behaviour,
        ping: ping::Behaviour,
        relay: relay::Behaviour,
        autonat: autonat::Behaviour,
        kad: kad::Behaviour<kad::store::MemoryStore>,
        presence: request_response::json::Behaviour<PresenceWire, PresenceAck>,
    }

    async fn spawn_test_infra_server() -> (PeerId, Multiaddr, oneshot::Sender<()>, JoinHandle<()>) {
        spawn_test_infra_server_with_options(false).await
    }

    async fn spawn_test_infra_server_with_options(
        probe_loopback_autonat: bool,
    ) -> (PeerId, Multiaddr, oneshot::Sender<()>, JoinHandle<()>) {
        let key = Keypair::generate_ed25519();
        let pid = key.public().to_peer_id();

        let mut relay_cfg = relay::Config::default();
        relay_cfg.max_circuit_bytes = 32 * 1024;
        relay_cfg.max_circuit_duration = Duration::from_secs(20);

        let mut kad_cfg = kad::Config::new(StreamProtocol::new(SHADOWSHARE_KAD_PROTOCOL));
        kad_cfg.set_record_ttl(Some(Duration::from_secs(INTERNET_PRESENCE_TTL_SECS)));
        let mut kad = kad::Behaviour::with_config(pid, kad::store::MemoryStore::new(pid), kad_cfg);
        kad.set_mode(Some(kad::Mode::Server));

        let autonat = autonat::Behaviour::new(
            pid,
            autonat::Config {
                only_global_ips: !probe_loopback_autonat,
                ..Default::default()
            },
        );

        let presence = request_response::json::Behaviour::new(
            [(
                StreamProtocol::new(GLOBAL_PRESENCE_PROTOCOL),
                libp2p::request_response::ProtocolSupport::Full,
            )],
            request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
        );

        let behaviour = TestInfraServerBehaviour {
            identify: identify::Behaviour::new(
                identify::Config::new("/shadowshare/0.1.0".to_string(), key.public())
                    .with_push_listen_addr_updates(true),
            ),
            ping: ping::Behaviour::new(ping::Config::default()),
            relay: relay::Behaviour::new(pid, relay_cfg),
            autonat,
            kad,
            presence,
        };
        let mut presence_dir = PresenceDirectory::default();

        let mut swarm = SwarmBuilder::with_existing_identity(key)
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|_| behaviour)
            .unwrap()
            .build();

        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();

        let (addr_tx, addr_rx) = oneshot::channel();
        let mut addr_sender = Some(addr_tx);
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    ev = swarm.select_next_some() => {
                        match ev {
                            SwarmEvent::NewListenAddr { address, .. } => {
                                swarm.add_external_address(address.clone());
                                if let Some(tx) = addr_sender.take() {
                                    let _ = tx.send(address);
                                }
                            }
                            SwarmEvent::Behaviour(TestInfraServerBehaviourEvent::Identify(
                                identify::Event::Received { peer_id, info, .. }
                            )) => {
                                // Only populate Kademlia routing with non-relayed addresses; leave out
                                // unroutable RFC1918/loopback addresses so behind-NAT clients rely on DHT + relay.
                                if info.protocols.iter().any(|p| p == &StreamProtocol::new(SHADOWSHARE_KAD_PROTOCOL)) {
                                    for a in info.listen_addrs {
                                        if is_public_multiaddr(&a) {
                                            swarm.behaviour_mut().kad.add_address(&peer_id, strip_trailing_p2p(&a));
                                        }
                                    }
                                }
                            }
                            SwarmEvent::Behaviour(TestInfraServerBehaviourEvent::Presence(
                                request_response::Event::Message { peer, message, .. },
                            )) => {
                                let now_ms = current_epoch_ms();
                                if let request_response::Message::Request {
                                    request, channel, ..
                                } = message
                                {
                                    let ack = match request {
                                        PresenceWire::Announce { envelope } => {
                                            match presence_dir.ingest(&envelope, now_ms, probe_loopback_autonat) {
                                                Ok(v) if v.peer_id == peer => PresenceAck::Stored,
                                                Ok(_) => PresenceAck::Rejected {
                                                    reason: "PeerId mismatch".to_string(),
                                                },
                                                Err(e) => PresenceAck::Rejected { reason: e },
                                            }
                                        }
                                        PresenceWire::FetchDirectory { limit } => {
                                            PresenceAck::Directory {
                                                entries: presence_dir.export_active(now_ms, limit.min(200)),
                                            }
                                        }
                                    };
                                    let _ = swarm.behaviour_mut().presence.send_response(channel, ack);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        });

        let bound_addr = tokio::time::timeout(Duration::from_secs(5), addr_rx)
            .await
            .unwrap()
            .unwrap();
        let full_addr = ensure_peer_p2p_suffix(&bound_addr, pid);
        (pid, full_addr, stop_tx, handle)
    }

    #[tokio::test]
    async fn stage26_dcutr_signaling_upgrades_to_direct_closes_circuit_and_transfers_file() {
        use sha2::{Digest, Sha256};

        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-s26-dcutr-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        let src_dir = test_dir.join("sender");
        let dst_dir = test_dir.join("receiver");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let (boot_pid, boot_addr, boot_stop, boot_handle) = spawn_test_infra_server().await;
        let boot_pid_str = boot_pid.to_string();
        let boot_addr_str = boot_addr.to_string();

        let (id_a, _peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            src_dir.clone(),
            true,
            Duration::from_millis(150),
        );
        let node_b = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            dst_dir.clone(),
            true,
            Duration::from_millis(150),
        );

        node_a
            .configure_bootstrap_peers(vec![boot_addr_str.clone()])
            .await
            .unwrap();
        node_b
            .configure_bootstrap_peers(vec![boot_addr_str.clone()])
            .await
            .unwrap();

        // Enable internet connectivity WITHOUT enabling LAN mDNS
        node_b.enable_internet_connectivity(&id_b).await.unwrap();
        node_a.enable_internet_connectivity(&id_a).await.unwrap();

        // Wait for both A and B to connect to Bootstrap helper & detect DCUtR signaling support
        let mut b_ready = false;
        let mut a_ready = false;
        for _ in 0..80 {
            let sb = node_b.status().await;
            let sa = node_a.status().await;
            b_ready = sb
                .internet_status
                .bootstrap_peers
                .iter()
                .any(|b| b.signaling_ready && b.status == InfrastructureStatus::Connected);
            a_ready = sa
                .internet_status
                .bootstrap_peers
                .iter()
                .any(|b| b.signaling_ready && b.status == InfrastructureStatus::Connected);
            if a_ready && b_ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let sb_diag = node_b.status().await;
        let sa_diag = node_a.status().await;
        assert!(
            b_ready,
            "Node B should register DCUtR signaling readiness via Bootstrap R. last_error={:?}, internet={:?}",
            sb_diag.last_error, sb_diag.internet_status
        );
        assert!(
            a_ready,
            "Node A should register DCUtR signaling readiness via Bootstrap R. last_error={:?}, internet={:?}",
            sa_diag.last_error, sa_diag.internet_status
        );

        // Verify infrastructure isolation and zero `/p2p-circuit` exposure in shareable addresses
        let sa_check = node_a.status().await;
        assert_eq!(sa_check.discovery_state, DiscoveryState::Inactive);
        assert!(sa_check.pending_connection_requests.is_empty());
        assert_eq!(sa_check.connected_peers, 0);
        assert!(
            sa_check
                .internet_status
                .shareable_peer_addresses
                .iter()
                .all(|a| !a.contains("/p2p-circuit"))
        );
        assert!(
            !sa_check
                .discovered_peers
                .iter()
                .any(|p| p.peer_id == boot_pid_str)
        );
        assert!(node_a.connect_to_peer(&boot_pid_str).await.is_err());

        // Node A discovers Node B ONLY via signed Kademlia DHT Peer ID lookup
        let mut dht_ok = false;
        for _ in 0..10 {
            if node_a.lookup_internet_peer(&peer_b_str).await.is_ok() {
                dht_ok = true;
                break;
            }
            node_b.refresh_internet_connectivity().await.unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(
            dht_ok,
            "Node A should resolve Node B via signed Kademlia presence record"
        );

        let sa_after_lookup = node_a.status().await;
        let discovered_b = sa_after_lookup
            .discovered_peers
            .iter()
            .find(|p| p.peer_id == peer_b_str)
            .expect("Node B should appear in discovered_peers after DHT lookup");
        assert_eq!(
            discovered_b.discovery_source,
            PeerDiscoverySource::InternetDht
        );
        assert!(
            discovered_b.addresses.is_empty(),
            "Relayed /p2p-circuit signaling hints must never be exposed in peer addresses"
        );
        assert!(discovered_b.nat_signaling_available);

        // Provide Node A's listener port strictly to its local DCUtR candidates (never in Node B's
        // discovered addresses), and inject a closed port for DirectFirst -> Step 4 DCUtR transition.
        node_a.inject_dcutr_listen_port_for_test().await;

        let closed_sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = closed_sock.local_addr().unwrap().port();
        drop(closed_sock);
        let unreachable_direct: Multiaddr =
            format!("/ip4/127.0.0.1/tcp/{closed_port}").parse().unwrap();
        node_a
            .inject_discovered_peer_for_test(
                PeerId::from_str(&peer_b_str).unwrap(),
                unreachable_direct,
            )
            .await;

        let dial_task = {
            let na = node_a.clone();
            let pb = peer_b_str.clone();
            tokio::spawn(async move { na.connect_to_peer(&pb).await })
        };

        // Stage 2.4 Approval modal must ONLY appear AFTER DCUtR creates direct TCP and signaling closes!
        let req_id = wait_for_pending_request(&node_b).await;
        let sb_pending = node_b.status().await;
        let pending_req = sb_pending
            .pending_connection_requests
            .iter()
            .find(|r| r.request_id == req_id)
            .unwrap();
        assert!(
            !pending_req.remote_address.contains("/p2p-circuit"),
            "Stage 2.4 approval request must travel ONLY over verified direct TCP, got {}",
            pending_req.remote_address
        );

        node_b.accept_connection_request(&req_id).await.unwrap();
        dial_task.await.unwrap().unwrap();

        let sa_conn = node_a.status().await;
        let sb_conn = node_b.status().await;
        assert_eq!(sa_conn.connected_peers, 1);
        assert_eq!(sb_conn.connected_peers, 1);
        assert_eq!(
            sa_conn.connected_peer_details[0].stage,
            DirectConnectionStage::ConnectedDirectly
        );
        assert!(sa_conn.connected_peer_details[0].established_via_nat_punch);
        assert!(
            !sa_conn.connected_peer_details[0]
                .address
                .contains("/p2p-circuit")
        );
        assert!(
            !sb_conn.connected_peer_details[0]
                .address
                .contains("/p2p-circuit")
        );
        assert_eq!(node_a.open_signaling_links_count_for_test().await, 0);
        assert_eq!(node_b.open_signaling_links_count_for_test().await, 0);
        assert!(
            sa_conn
                .recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "DirectFailedCoordinatingNatTraversal"),
            "Should log direct-first dial failure transitioning to ephemeral DCUtR signaling"
        );
        assert!(
            sa_conn
                .recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "SignalingCircuitOpened"),
            "Should log ephemeral Circuit Relay v2 signaling link for DCUtR coordination"
        );
        assert!(
            sa_conn
                .recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "SignalingCircuitClosed"),
            "Should close temporary signaling circuit after direct hole punch succeeds"
        );
        assert!(
            sa_conn
                .recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "DirectApprovalRequestedAfterNatPunch"),
            "Should request Stage 2.4 approval strictly over the punched direct connection"
        );

        // Transfer > 200 KB file (> 32 KiB signaling cap!) — proves 100% direct TCP transfer!
        let source_path = src_dir.join("internet_direct_punch_sample.bin");
        let payload: Vec<u8> = (0..(210 * 1024))
            .map(|i| ((i * 31 + 17) % 251) as u8)
            .collect();
        std::fs::write(&source_path, &payload).unwrap();
        let expected_hash = {
            let mut h = Sha256::new();
            h.update(&payload);
            format!("{:x}", h.finalize())
        };

        let tx_record = node_a
            .send_file_to_peer(&peer_b_str, source_path.to_string_lossy().as_ref())
            .await
            .unwrap();
        let transfer_id = tx_record.transfer_id;

        let mut receiver_saw_offer = false;
        for _ in 0..50 {
            let st_b = node_b.get_transfers_state().await;
            if st_b
                .pending_incoming
                .iter()
                .any(|p| p.transfer_id == transfer_id)
            {
                receiver_saw_offer = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            receiver_saw_offer,
            "Node B should receive transfer offer over direct connection"
        );

        node_b.accept_file_transfer(&transfer_id).await.unwrap();

        let mut recv_completed = None;
        for _ in 0..100 {
            let st_b = node_b.get_transfers_state().await;
            if let Some(rec) = st_b
                .completed_transfers
                .iter()
                .find(|r| r.transfer_id == transfer_id)
            {
                recv_completed = Some(rec.clone());
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let rec = recv_completed.expect("Direct DCUtR-punched file transfer should complete");
        assert_eq!(rec.status, TransferStatus::Completed);
        assert_eq!(rec.verification_status, VerificationStatus::Verified);
        assert_eq!(rec.sha256.as_deref(), Some(expected_hash.as_str()));
        let saved_bytes = std::fs::read(rec.destination_path.unwrap()).unwrap();
        assert_eq!(saved_bytes, payload);

        node_a.stop().await;
        node_b.stop().await;
        let _ = boot_stop.send(());
        let _ = boot_handle.await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn stage26_failed_hole_punch_closes_signaling_circuit_and_never_falls_back_to_relay() {
        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-s26-dcutr-fail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        std::fs::create_dir_all(&test_dir).unwrap();

        let (_boot_pid, boot_addr, boot_stop, boot_handle) = spawn_test_infra_server().await;
        let boot_addr_str = boot_addr.to_string();

        let (id_a, _) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            test_dir.join("a"),
            true,
            Duration::from_millis(150),
        );
        node_a
            .set_dcutr_punch_timeout_for_test(Duration::from_millis(900))
            .await;
        node_a.set_simulate_symmetric_nat_for_test(true).await;
        let node_b = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            test_dir.join("b"),
            true,
            Duration::from_millis(150),
        );
        node_b
            .set_dcutr_punch_timeout_for_test(Duration::from_millis(900))
            .await;
        node_b.set_simulate_symmetric_nat_for_test(true).await;

        node_a
            .configure_bootstrap_peers(vec![boot_addr_str.clone()])
            .await
            .unwrap();
        node_b
            .configure_bootstrap_peers(vec![boot_addr_str])
            .await
            .unwrap();

        node_b.enable_internet_connectivity(&id_b).await.unwrap();
        node_a.enable_internet_connectivity(&id_a).await.unwrap();

        let mut both_ready = false;
        for _ in 0..80 {
            let sb = node_b.status().await;
            let sa = node_a.status().await;
            if sb
                .internet_status
                .bootstrap_peers
                .iter()
                .any(|b| b.signaling_ready)
                && sa
                    .internet_status
                    .bootstrap_peers
                    .iter()
                    .any(|b| b.signaling_ready)
            {
                both_ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(both_ready);

        let mut dht_ok = false;
        for _ in 0..10 {
            if node_a.lookup_internet_peer(&peer_b_str).await.is_ok() {
                dht_ok = true;
                break;
            }
            node_b.refresh_internet_connectivity().await.unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(dht_ok);

        // Both A and B simulate symmetric NAT (blocking all direct TCP & hole punches while keeping
        // temporary /p2p-circuit signaling open) -> DCUtR MUST fail and NEVER fall back to relay!
        let dial_err = node_a.connect_to_peer(&peer_b_str).await.expect_err(
            "Failed NAT hole punch must fail honestly rather than falling back to Circuit Relay",
        );
        assert!(
            dial_err.to_lowercase().contains("direct")
                || dial_err.to_lowercase().contains("hole")
                || dial_err.to_lowercase().contains("nat"),
            "Unexpected error text: {dial_err}"
        );

        // Allow signaling close events to settle across both tasks.
        tokio::time::sleep(Duration::from_millis(150)).await;

        let sa = node_a.status().await;
        let sb = node_b.status().await;
        assert_eq!(sa.connected_peers, 0);
        assert_eq!(sb.connected_peers, 0);
        assert!(sb.pending_connection_requests.is_empty());
        assert!(sa.pending_connection_requests.is_empty());
        assert_eq!(node_a.open_signaling_links_count_for_test().await, 0);
        assert_eq!(node_b.open_signaling_links_count_for_test().await, 0);

        let attempt = sa
            .peer_connection_states
            .iter()
            .find(|s| s.peer_id == peer_b_str)
            .unwrap();
        assert_eq!(attempt.state, PeerConnectionState::Failed);
        assert_eq!(attempt.stage, DirectConnectionStage::DirectConnectionFailed);

        node_a.stop().await;
        node_b.stop().await;
        let _ = boot_stop.send(());
        let _ = boot_handle.await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn stage26_autonat_public_reachability_and_direct_connection_without_signaling() {
        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-s26-autonat-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        std::fs::create_dir_all(&test_dir).unwrap();

        let (_boot_pid, boot_addr, boot_stop, boot_handle) =
            spawn_test_infra_server_with_options(true).await;
        let boot_addr_str = boot_addr.to_string();

        let (id_a, _) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            test_dir.join("a"),
            false,
            Duration::from_millis(100),
        );
        let node_b = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            test_dir.join("b"),
            false,
            Duration::from_millis(100),
        );

        node_a
            .configure_bootstrap_peers(vec![boot_addr_str])
            .await
            .unwrap();
        node_a.enable_internet_connectivity(&id_a).await.unwrap();

        let mut public_confirmed = false;
        for _ in 0..50 {
            let st = node_a.status().await;
            if st.internet_status.reachability == super::super::state::InternetReachability::Public
            {
                public_confirmed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            public_confirmed,
            "AutoNAT with reachable external address should confirm Public reachability"
        );

        // Direct reachable peer connects cleanly without opening any signaling circuit
        let status_b = node_b.start_local_network_discovery(&id_b).await.unwrap();
        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;
        let sa = node_a.status().await;
        assert_eq!(sa.connected_peers, 1);
        assert_eq!(
            sa.connected_peer_details[0].stage,
            DirectConnectionStage::ConnectedDirectly
        );
        assert!(!sa.connected_peer_details[0].established_via_nat_punch);
        assert_eq!(node_a.open_signaling_links_count_for_test().await, 0);
        assert!(
            !sa.recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "SignalingCircuitOpened"),
            "Direct peer connection must not touch any Circuit Relay signaling link"
        );

        node_a.stop().await;
        node_b.stop().await;
        let _ = boot_stop.send(());
        let _ = boot_handle.await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn stage26_relayed_signaling_rejects_app_protocols_and_closes_circuit() {
        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-s26-sec-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        std::fs::create_dir_all(&test_dir).unwrap();

        let (_boot_pid, boot_addr, boot_stop, boot_handle) = spawn_test_infra_server().await;
        let boot_addr_str = boot_addr.to_string();

        let (id_b, peer_b_str) = create_test_identity();
        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let node_b = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            test_dir.clone(),
            true,
            Duration::from_millis(150),
        );
        node_b
            .configure_bootstrap_peers(vec![boot_addr_str])
            .await
            .unwrap();
        node_b.enable_internet_connectivity(&id_b).await.unwrap();

        let mut b_ready = false;
        for _ in 0..80 {
            let sb = node_b.status().await;
            if sb
                .internet_status
                .bootstrap_peers
                .iter()
                .any(|b| b.signaling_ready)
            {
                b_ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(b_ready, "Node B should become signaling-ready for test");

        // Build a raw libp2p client peer attempting to misuse the temporary signaling circuit
        // for `approval` and `peer_control` messages.
        let rogue_key = Keypair::generate_ed25519();
        let mut rogue = SwarmBuilder::with_existing_identity(rogue_key)
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .unwrap()
            .with_dns()
            .unwrap()
            .with_relay_client(noise::Config::new, yamux::Config::default)
            .unwrap()
            .with_behaviour(|key, relay_client| {
                ShadowBehaviour::new(
                    key.public(),
                    relay_client,
                    false,
                    0,
                    Duration::from_secs(10),
                    Duration::from_secs(18),
                    Duration::from_secs(5),
                    true,
                    Duration::from_secs(3),
                )
                .unwrap()
            })
            .unwrap()
            .build();
        rogue
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();

        let relay_circuit_to_b: Multiaddr = boot_addr
            .clone()
            .with(Protocol::P2pCircuit)
            .with(Protocol::P2p(peer_b));

        // Attempt 1: send ApprovalRequest over relayed `/p2p-circuit` signaling link
        rogue
            .dial(
                DialOpts::peer_id(peer_b)
                    .addresses(vec![relay_circuit_to_b.clone()])
                    .condition(PeerCondition::Always)
                    .allocate_new_port()
                    .build(),
            )
            .unwrap();

        let mut approval_blocked = false;
        let deadline1 = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline1 && !approval_blocked {
            match tokio::time::timeout(Duration::from_millis(200), rogue.select_next_some()).await {
                Ok(SwarmEvent::ConnectionEstablished {
                    peer_id, endpoint, ..
                }) if peer_id == peer_b && endpoint.is_relayed() => {
                    rogue.behaviour_mut().approval.send_request(
                        &peer_b,
                        ApprovalRequest {
                            protocol_version: 1,
                        },
                    );
                }
                Ok(SwarmEvent::Behaviour(ShadowBehaviourEvent::Approval(
                    request_response::Event::Message {
                        message:
                            request_response::Message::Response {
                                response: ApprovalResponse::Rejected { .. },
                                ..
                            },
                        ..
                    },
                )))
                | Ok(SwarmEvent::Behaviour(ShadowBehaviourEvent::Approval(
                    request_response::Event::OutboundFailure { .. },
                ))) => {
                    approval_blocked = true;
                }
                _ => {}
            }
        }
        assert!(
            approval_blocked,
            "Node B must reject ApprovalRequest sent over relayed circuit"
        );

        // Attempt 2: send PeerControl TransferOffer over relayed `/p2p-circuit` signaling link
        tokio::time::sleep(Duration::from_millis(100)).await;
        rogue
            .dial(
                DialOpts::peer_id(peer_b)
                    .addresses(vec![relay_circuit_to_b])
                    .condition(PeerCondition::Always)
                    .allocate_new_port()
                    .build(),
            )
            .unwrap();

        let mut control_blocked = false;
        let deadline2 = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline2 && !control_blocked {
            match tokio::time::timeout(Duration::from_millis(200), rogue.select_next_some()).await {
                Ok(SwarmEvent::ConnectionEstablished {
                    peer_id, endpoint, ..
                }) if peer_id == peer_b && endpoint.is_relayed() => {
                    rogue.behaviour_mut().peer_control.send_request(
                        &peer_b,
                        PeerControlMessage::TransferOffer {
                            transfer_id: "rogue-offer-over-relay".to_string(),
                            file_name: "evil.txt".to_string(),
                            file_size: 128,
                            file_type: "text/plain".to_string(),
                        },
                    );
                }
                Ok(SwarmEvent::Behaviour(ShadowBehaviourEvent::PeerControl(
                    request_response::Event::Message {
                        message: request_response::Message::Response { response, .. },
                        ..
                    },
                ))) if !response.ok => {
                    control_blocked = true;
                }
                Ok(SwarmEvent::Behaviour(ShadowBehaviourEvent::PeerControl(
                    request_response::Event::OutboundFailure { .. },
                ))) => {
                    control_blocked = true;
                }
                _ => {}
            }
        }
        assert!(
            control_blocked,
            "Node B must reject PeerControl TransferOffer sent over relayed circuit"
        );

        tokio::time::sleep(Duration::from_millis(150)).await;
        let sb = node_b.status().await;
        let tx_b = node_b.get_transfers_state().await;
        assert!(sb.pending_connection_requests.is_empty());
        assert_eq!(sb.connected_peers, 0);
        assert!(tx_b.pending_incoming.is_empty());
        assert_eq!(node_b.open_signaling_links_count_for_test().await, 0);
        assert!(
            sb.recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "BlockedApprovalOnSignalingCircuit"),
            "Should audit-log blocked Approval protocol attempt on signaling circuit"
        );
        assert!(
            sb.recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "BlockedPeerControlOnSignalingCircuit"),
            "Should audit-log blocked PeerControl protocol attempt on signaling circuit"
        );

        node_b.stop().await;
        let _ = boot_stop.send(());
        let _ = boot_handle.await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn clear_transfer_history_never_deletes_files_or_active_transfers() {
        let test_dir = std::env::temp_dir().join(format!(
            "shadowshare-clear-hist-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&test_dir).unwrap();
        let saved_path = test_dir.join("verified_download.txt");
        std::fs::write(&saved_path, b"do not delete downloaded files").unwrap();

        let manager = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            test_dir.clone(),
            true,
            Duration::from_millis(150),
        );
        let now_ms = current_epoch_ms();
        {
            let guard = manager.inner.lock().await;
            let mut tr = guard.transfers.lock().unwrap();
            let completed = TransferRecord {
                transfer_id: "tx-done-recent".to_string(),
                direction: TransferDirection::Inbound,
                peer_id: "12D3KooWPeerA".to_string(),
                file_name: "verified_download.txt".to_string(),
                file_size: 28,
                file_type: "TXT File".to_string(),
                bytes_transferred: 28,
                speed_bytes_per_sec: 0,
                eta_seconds: None,
                sha256: Some("b".repeat(64)),
                verification_status: VerificationStatus::Verified,
                status: TransferStatus::Completed,
                destination_path: Some(saved_path.to_string_lossy().to_string()),
                error_reason: None,
                created_at_ms: now_ms - 5_000,
                completed_at_ms: Some(now_ms - 1_000),
            };
            let active = TransferRecord {
                transfer_id: "tx-active-now".to_string(),
                direction: TransferDirection::Inbound,
                peer_id: "12D3KooWPeerB".to_string(),
                file_name: "in_progress.bin".to_string(),
                file_size: 10_000,
                file_type: "BIN File".to_string(),
                bytes_transferred: 2_500,
                speed_bytes_per_sec: 1_024,
                eta_seconds: Some(7),
                sha256: None,
                verification_status: VerificationStatus::Pending,
                status: TransferStatus::Transferring,
                destination_path: None,
                error_reason: None,
                created_at_ms: now_ms,
                completed_at_ms: None,
            };
            tr.persist(&completed);
            tr.records.insert(completed.transfer_id.clone(), completed);
            tr.persist(&active);
            tr.records.insert(active.transfer_id.clone(), active);
        }

        let removed = manager.clear_transfer_history("all", None).await.unwrap();
        assert_eq!(removed, 1);

        let snap = manager.get_transfers_state().await;
        assert!(snap.completed_transfers.is_empty());
        assert_eq!(snap.active_transfers.len(), 1);
        assert_eq!(snap.active_transfers[0].transfer_id, "tx-active-now");
        assert!(
            saved_path.exists(),
            "Clearing history must NEVER delete downloaded files from disk"
        );

        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn stage07a_contact_request_direct_messaging_rejection_restart_and_reconnect() {
        use crate::messaging::state::{
            ContactStatus, MessageDeliveryStatus, MessageDirection,
        };

        let test_dir = std::env::temp_dir().join(format!(
            "shadowshare_stage07a_{}",
            current_epoch_ms()
        ));
        std::fs::create_dir_all(&test_dir).unwrap();
        let db_a = test_dir.join("messages_a.db");
        let db_b = test_dir.join("messages_b.db");

        // 1. Two independent SHADOWSHARE Ed25519 identities
        let (id_a, peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();
        assert_ne!(peer_a_str, peer_b_str);

        let node_a = NetworkManager::new();
        let node_b = NetworkManager::new();
        node_a.configure_messaging_storage(db_a.clone()).await;
        node_b.configure_messaging_storage(db_b.clone()).await;

        let _status_a = node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        // Establish Noise-encrypted + connection-approved direct P2P channel
        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;

        // 4a. Unauthorized sender rejection BEFORE contact acceptance (even when Swarm connected!)
        {
            let target_peer = PeerId::from_str(&peer_b_str).unwrap();
            let guard = node_a.inner.lock().await;
            let cmd_tx = guard.command_tx.clone().unwrap();
            drop(guard);

            let (tx, rx) = oneshot::channel();
            cmd_tx
                .send(SwarmCommand::SendDirectMessage {
                    peer_id: target_peer,
                    message: DirectMessageWire::TextMessage {
                        message_id: "unauth-dm-before-contact".to_string(),
                        body: "unauthorized text".to_string(),
                        sent_at_ms: current_epoch_ms(),
                    },
                    reply: tx,
                })
                .await
                .unwrap();
            let res = rx.await.unwrap();
            assert!(
                res.is_err(),
                "Direct text message from non-accepted peer must be rejected"
            );
            assert!(
                res.unwrap_err().contains("Unauthorized"),
                "Rejection must explicitly state unauthorized sender"
            );
        }
        assert!(
            node_b
                .messaging_snapshot()
                .await
                .messages_by_peer
                .get(&peer_a_str)
                .is_none_or(|m| m.is_empty()),
            "Rejected unauthorized message must never be stored"
        );

        // 2. Contact request and explicit acceptance flow (never auto-trust)
        let snap_a_req = node_a
            .send_contact_request(&peer_b_str, Some("Peer B".to_string()))
            .await
            .expect("contact request should deliver");
        assert!(
            snap_a_req
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_b_str && c.status == ContactStatus::PendingOutgoing)
        );

        let snap_b_req = node_b.messaging_snapshot().await;
        let pending_b = snap_b_req
            .contacts
            .iter()
            .find(|c| c.peer_id == peer_a_str)
            .expect("B must have incoming contact request from A");
        assert_eq!(
            pending_b.status,
            ContactStatus::PendingIncoming,
            "Node B must never auto-trust incoming contact request"
        );

        // Reject-attempt sanity test using C not needed since we also verify acceptance and post-removal below:
        let snap_b_acc = node_b
            .accept_contact_request(&peer_a_str)
            .await
            .expect("B accepts A");
        assert!(
            snap_b_acc
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_a_str && c.status == ContactStatus::Accepted && c.is_online)
        );
        let snap_a_acc = node_a.messaging_snapshot().await;
        assert!(
            snap_a_acc
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_b_str && c.status == ContactStatus::Accepted && c.is_online)
        );

        // 3. Direct bidirectional Noise-encrypted message delivery & unread tracking
        let snap_a_sent = node_a
            .send_direct_message(&peer_b_str, "Hello from A over Noise".to_string())
            .await
            .expect("A->B DM delivered");
        let msgs_a_ab = &snap_a_sent.messages_by_peer[&peer_b_str];
        assert_eq!(msgs_a_ab.len(), 1);
        assert_eq!(msgs_a_ab[0].direction, MessageDirection::Outbound);
        assert_eq!(msgs_a_ab[0].delivery_status, MessageDeliveryStatus::Delivered);

        let snap_b_recv = node_b.messaging_snapshot().await;
        assert_eq!(snap_b_recv.total_unread_count, 1);
        let msgs_b_ab = &snap_b_recv.messages_by_peer[&peer_a_str];
        assert_eq!(msgs_b_ab.len(), 1);
        assert_eq!(msgs_b_ab[0].direction, MessageDirection::Inbound);
        assert_eq!(msgs_b_ab[0].body, "Hello from A over Noise");

        let snap_b_read = node_b.mark_conversation_read(&peer_a_str).await.unwrap();
        assert_eq!(snap_b_read.total_unread_count, 0);

        // Reply B -> A
        node_b
            .send_direct_message(&peer_a_str, "Reply from B".to_string())
            .await
            .expect("B->A DM delivered");
        let snap_a_reply = node_a.messaging_snapshot().await;
        assert_eq!(snap_a_reply.messages_by_peer[&peer_b_str].len(), 2);
        assert_eq!(snap_a_reply.total_unread_count, 1);

        // 6. Disconnection and reconnection behavior
        node_a.disconnect_from_peer(&peer_b_str).await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;

        let snap_a_offline = node_a.messaging_snapshot().await;
        assert!(
            snap_a_offline
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_b_str && !c.is_online),
            "Honest offline state after disconnect"
        );
        let offline_send = node_a
            .send_direct_message(&peer_b_str, "Must fail while offline".to_string())
            .await;
        assert!(
            offline_send.is_err(),
            "Sending while offline must fail cleanly rather than faking delivery"
        );

        // Reconnect A <-> B and deliver a fresh message
        let status_b_now = node_b.status().await;
        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b_now).await;
        node_a
            .send_direct_message(&peer_b_str, "Delivered after reconnect".to_string())
            .await
            .expect("A->B after reconnect should deliver");

        // 5. Persistence across full manager & node restart
        node_a.stop().await;
        node_b.stop().await;

        let restarted_a = NetworkManager::new();
        let restarted_b = NetworkManager::new();
        restarted_a.configure_messaging_storage(db_a.clone()).await;
        restarted_b.configure_messaging_storage(db_b.clone()).await;

        let snap_a_restarted = restarted_a.messaging_snapshot().await;
        assert!(
            snap_a_restarted
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_b_str && c.status == ContactStatus::Accepted && !c.is_online)
        );
        let persisted_bodies_a: Vec<&str> = snap_a_restarted.messages_by_peer[&peer_b_str]
            .iter()
            .map(|m| m.body.as_str())
            .collect();
        assert_eq!(
            persisted_bodies_a,
            vec![
                "Hello from A over Noise",
                "Reply from B",
                "Delivered after reconnect"
            ]
        );

        // Restart nodes cleanly and verify removing contact revokes trust & rejects new messages
        restarted_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let sb2 = restarted_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        connect_and_approve_pair(&restarted_a, &restarted_b, &peer_b_str, &sb2).await;

        // 4b. Contact removal + unauthorized rejection after removal
        restarted_b
            .remove_contact(&peer_a_str, true)
            .await
            .expect("remove contact");
        assert!(
            !restarted_b
                .messaging_snapshot()
                .await
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_a_str)
        );

        let snap_a_after_removal = restarted_a.messaging_snapshot().await;
        assert!(
            !snap_a_after_removal
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_b_str),
            "ContactRemoved notice from B should revoke trust cleanly on A"
        );

        // Even if A crafts a raw TextMessage over live Swarm link, B rejects as Unauthorized
        {
            let target_peer = PeerId::from_str(&peer_b_str).unwrap();
            let guard = restarted_a.inner.lock().await;
            let cmd_tx = guard.command_tx.clone().unwrap();
            drop(guard);

            let (tx, rx) = oneshot::channel();
            cmd_tx
                .send(SwarmCommand::SendDirectMessage {
                    peer_id: target_peer,
                    message: DirectMessageWire::TextMessage {
                        message_id: "post-remove-raw-attempt".to_string(),
                        body: "should be rejected".to_string(),
                        sent_at_ms: current_epoch_ms(),
                    },
                    reply: tx,
                })
                .await
                .unwrap();
            let post_rem = rx.await.unwrap();
            assert!(post_rem.is_err());
            assert!(post_rem.unwrap_err().contains("Unauthorized"));
        }

        restarted_a.stop().await;
        restarted_b.stop().await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn stage07a_rejected_contact_request_never_accepts_messages() {
        use crate::messaging::state::ContactStatus;

        let (id_a, peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::new();
        let node_b = NetworkManager::new();
        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;

        node_a.send_contact_request(&peer_b_str, None).await.unwrap();
        let snap_b_rejected = node_b.reject_contact_request(&peer_a_str).await.unwrap();
        assert!(
            snap_b_rejected
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_a_str && c.status == ContactStatus::Rejected)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Node A must also transition to Rejected and cannot send DM to Node B
        let snap_a_after = node_a.messaging_snapshot().await;
        assert!(
            snap_a_after
                .contacts
                .iter()
                .any(|c| c.peer_id == peer_b_str && c.status == ContactStatus::Rejected)
        );
        assert!(
            node_a
                .send_direct_message(&peer_b_str, "hello anyway".to_string())
                .await
                .is_err()
        );

        node_a.stop().await;
        node_b.stop().await;
    }

    #[tokio::test]
    async fn stage07a1_auto_discovery_one_click_request_messaging_offline_and_unreachable() {
        use crate::messaging::state::{
            ContactStatus, GlobalPeerPresenceStatus, MessageDeliveryStatus,
        };

        let test_dir = std::env::temp_dir().join(format!(
            "shadowshare_s07a1_global_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&test_dir);
        let dir_a = test_dir.join("node_a");
        let dir_b = test_dir.join("node_b");
        let dir_c = test_dir.join("node_c");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();
        std::fs::create_dir_all(&dir_c).unwrap();

        let (boot_pid, boot_addr, boot_stop, boot_handle) = spawn_test_infra_server().await;
        let boot_addr_str = boot_addr.to_string();

        let (id_a, peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();
        let (_id_c, peer_c_str) = create_test_identity();

        let node_a = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            dir_a.clone(),
            true,
            Duration::from_millis(150),
        );
        let node_b = NetworkManager::with_stage26_config(
            Duration::from_secs(10),
            Duration::from_secs(30),
            dir_b.clone(),
            true,
            Duration::from_millis(150),
        );
        node_a
            .configure_bootstrap_storage(dir_a.join("bootstrap_peers.json"))
            .await;
        node_a
            .configure_bootstrap_peers(vec![boot_addr_str.clone()])
            .await
            .unwrap();
        node_b
            .configure_bootstrap_peers(vec![boot_addr_str.clone()])
            .await
            .unwrap();

        // Start internet presence WITHOUT calling LAN mDNS or manual connect_to_peer
        node_b.enable_internet_connectivity(&id_b).await.unwrap();
        node_a.enable_internet_connectivity(&id_a).await.unwrap();

        // Wait until signaling circuit reservations are established on both nodes
        let wait_deadline = Instant::now() + Duration::from_secs(8);
        loop {
            let gp_a = node_a.refresh_global_presence().await.unwrap();
            let gp_b = node_b.refresh_global_presence().await.unwrap();
            let a_ready = gp_a.bootstrap_peers.iter().any(|b| b.signaling_ready);
            let b_ready = gp_b.bootstrap_peers.iter().any(|b| b.signaling_ready);
            if a_ready && b_ready && gp_a.peers.iter().any(|p| p.peer_id == peer_b_str) {
                break;
            }
            if Instant::now() >= wait_deadline {
                panic!(
                    "Nodes did not discover each other via global presence directory: gp_a={gp_a:?}, gp_b={gp_b:?}"
                );
            }
            tokio::time::sleep(Duration::from_millis(120)).await;
        }

        // Verify bootstrap persistence across restart
        let persisted_boot = std::fs::read_to_string(dir_a.join("bootstrap_peers.json")).unwrap();
        assert!(persisted_boot.contains(&boot_pid.to_string()));

        // Global presence must show B as Online (NOT Connected yet!) without leaking raw IP in display_label
        let gp_a = node_a.global_presence_snapshot().await;
        let peer_b_entry = gp_a
            .peers
            .iter()
            .find(|p| p.peer_id == peer_b_str)
            .expect("Node B must be discovered in Global Online Users");
        assert_eq!(peer_b_entry.status, GlobalPeerPresenceStatus::Online);
        assert!(!peer_b_entry.display_label.contains("127.0.0.1"));

        // Inject punch candidates for behind-NAT loopback DCUtR simulation, then do ONE-CLICK Contact Request
        node_b.inject_dcutr_listen_port_for_test().await;
        node_a.inject_dcutr_listen_port_for_test().await;

        let req_snap = node_a
            .send_contact_request(&peer_b_str, None)
            .await
            .expect("One-click contact request must resolve route, authenticate Noise, and deliver");
        assert!(req_snap
            .contacts
            .iter()
            .any(|c| c.peer_id == peer_b_str && c.status == ContactStatus::PendingOutgoing));

        // Node B must NEVER auto-trust Node A
        let msg_b_pending = node_b.messaging_snapshot().await;
        assert!(msg_b_pending
            .contacts
            .iter()
            .any(|c| c.peer_id == peer_a_str && c.status == ContactStatus::PendingIncoming));

        // Explicit accept promotes both to Connected + Accepted
        let acc_b = node_b
            .accept_contact_request(&peer_a_str)
            .await
            .expect("Explicit acceptance must succeed");
        assert!(acc_b
            .contacts
            .iter()
            .any(|c| c.peer_id == peer_a_str && c.status == ContactStatus::Accepted && c.is_online));

        // Check Global Online Users now accurately shows Peer B as Connected on Node A
        let gp_a_conn = node_a.global_presence_snapshot().await;
        assert_eq!(
            gp_a_conn
                .peers
                .iter()
                .find(|p| p.peer_id == peer_b_str)
                .unwrap()
                .status,
            GlobalPeerPresenceStatus::Connected
        );

        // Bidirectional private messaging over Noise works immediately
        let sent_ab = node_a
            .send_direct_message(&peer_b_str, "Global discovery message A->B".to_string())
            .await
            .expect("A->B message must deliver");
        assert_eq!(
            sent_ab.messages_by_peer[&peer_b_str][0].delivery_status,
            MessageDeliveryStatus::Delivered
        );
        let sent_ba = node_b
            .send_direct_message(&peer_a_str, "Reply B->A".to_string())
            .await
            .expect("B->A message must deliver");
        assert_eq!(sent_ba.messages_by_peer[&peer_a_str].len(), 2);

        // Graceful shutdown publishes signed Offline so Node A's next sync sees B removed
        node_b.stop().await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        let gp_after_stop = node_a.refresh_global_presence().await.unwrap();
        assert!(
            !gp_after_stop.peers.iter().any(|p| p.peer_id == peer_b_str),
            "Graceful shutdown Offline goodbye must remove Node B from active directory"
        );

        // Unreachable peer handling:
        // (1) Completely offline Peer C not in relay returns a clear unreachable/reachability error
        let err_c = node_a
            .send_contact_request(&peer_c_str, None)
            .await
            .expect_err("Unreachable Peer C must fail honestly");
        assert!(
            err_c.to_lowercase().contains("could not reach")
                || err_c.to_lowercase().contains("unreachable"),
            "Unexpected error message for unreachable peer: {err_c}"
        );

        // (2) Discovered Online peer whose direct TCP port is closed transitions cleanly to Unreachable
        let key_d = Keypair::generate_ed25519();
        let peer_d = key_d.public().to_peer_id();
        let peer_d_str = peer_d.to_string();
        let closed_sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = closed_sock.local_addr().unwrap().port();
        drop(closed_sock);
        let closed_addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{closed_port}").parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_d, closed_addr).await;

        let err_d = node_a
            .send_contact_request(&peer_d_str, None)
            .await
            .expect_err("Peer with closed direct port must fail honestly");
        assert!(!err_d.is_empty());
        let gp_unreach = node_a.global_presence_snapshot().await;
        let peer_d_entry = gp_unreach
            .peers
            .iter()
            .find(|p| p.peer_id == peer_d_str)
            .expect("Peer D should stay visible cleanly as Unreachable");
        assert_eq!(peer_d_entry.status, GlobalPeerPresenceStatus::Unreachable);

        node_a.stop().await;
        let _ = boot_stop.send(());
        let _ = boot_handle.await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn stage07a1_runtime_telemetry_expires_stale_directory_entry_after_crash() {
        use crate::network::internet::{PresenceStatus, sign_presence_envelope, verify_directory_presence};

        let key_remote = Keypair::generate_ed25519();
        let peer_remote = key_remote.public().to_peer_id();
        let peer_remote_str = peer_remote.to_string();
        let now_ms = current_epoch_ms();
        let env_bytes = sign_presence_envelope(
            &key_remote,
            &[],
            PresenceStatus::Online,
            2,
            now_ms,
            false,
        )
        .unwrap();
        let verified = verify_directory_presence(&env_bytes, now_ms, false).unwrap();

        let mut telemetry = RuntimeTelemetry::default();
        let now = Instant::now();
        assert!(telemetry.apply_directory_presence(verified, None, now, now_ms, false));
        assert!(telemetry.discovered_peers.contains_key(&peer_remote_str));

        // Before TTL elapses: peer remains online
        let early = telemetry.expire_stale_discovered_peers_logged(
            now + Duration::from_secs(1),
            None,
            now_ms + 1_000,
        );
        assert!(early.is_empty());
        assert!(telemetry.discovered_peers.contains_key(&peer_remote_str));

        // After TTL elapses without refresh (simulating crash): peer automatically disappears
        let expired = telemetry.expire_stale_discovered_peers_logged(
            now + Duration::from_secs(3),
            None,
            now_ms + 3_000,
        );
        assert_eq!(expired, vec![peer_remote_str.clone()]);
        assert!(!telemetry.discovered_peers.contains_key(&peer_remote_str));
    }
}
