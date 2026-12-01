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
    ApprovalRequest, ApprovalResponse, MDNS_QUERY_INTERVAL, MDNS_RECORD_TTL, PeerControlAck,
    PeerControlMessage, ShadowBehaviour, ShadowBehaviourEvent,
};
use super::error::NetworkError;
use super::events::{
    PendingInboundRecord, RuntimeTelemetry, current_epoch_ms, format_dial_error,
    verify_expected_peer_id,
};
use super::internet::{
    INTERNET_PEER_DISCOVERY_TTL_SECS, INTERNET_PRESENCE_TTL_SECS, PeerLookupTarget,
    SHADOWSHARE_KAD_PROTOCOL, ensure_peer_p2p_suffix, is_public_multiaddr, is_relayed_multiaddr,
    kad_record_key_for_peer, parse_infrastructure_multiaddr, parse_peer_lookup_target,
    peer_id_from_kad_key, sign_peer_presence, strip_trailing_p2p, verify_peer_presence,
};
use super::logging::ConnectionLifecycleLog;
use super::mdns_discovery::ShadowMdnsEvent;
use super::state::{
    ConnectedPeersSnapshot, DiscoveredPeersSnapshot, DiscoveryState, InfrastructureStatus,
    ListenMode, NetworkNodeStatus, NodeLifecycleState, PeerConnectionState, PeerDiscoverySource,
    PendingRequestsSnapshot,
};

pub const DEFAULT_LOOPBACK_LISTEN_ADDR: &str = "/ip4/127.0.0.1/tcp/0";
pub const DEFAULT_LAN_LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";
pub const DEFAULT_APPROVAL_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_TRANSFER_CONSENT_TIMEOUT: Duration = Duration::from_secs(60);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const DIRECT_DIAL_FALLBACK_TIMEOUT: Duration = Duration::from_secs(5);
const DHT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(12);
const PRESENCE_REPUBLISH_INTERVAL: Duration = Duration::from_secs(120);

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
        relayed_addresses: Vec<Multiaddr>,
        reply: oneshot::Sender<Result<(), String>>,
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
    UpdateInternetConfig {
        bootstrap_peers: Vec<(PeerId, Multiaddr)>,
        relay_peers: Vec<(PeerId, Multiaddr)>,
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
}

struct PendingDialAttempt {
    current_dial_id: ConnectionId,
    fallback_relayed: Vec<Multiaddr>,
    using_relay: bool,
    direct_deadline: Option<Instant>,
    reply: oneshot::Sender<Result<(), String>>,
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
    // Stage 2.6 Internet P2P config
    internet_enabled: bool,
    configured_bootstrap_peers: Vec<(PeerId, Multiaddr)>,
    configured_relay_peers: Vec<(PeerId, Multiaddr)>,
    autonat_only_global_ips: bool,
    autonat_boot_delay: Duration,
}

impl Default for NetworkInner {
    fn default() -> Self {
        let configured_bootstrap_peers = parse_env_infra_peers("SHADOWSHARE_BOOTSTRAP_PEERS");
        let configured_relay_peers = parse_env_infra_peers("SHADOWSHARE_RELAY_PEERS");
        let telemetry = Arc::new(StdMutex::new(RuntimeTelemetry::default()));
        if let Ok(mut t) = telemetry.lock() {
            t.sync_configured_infrastructure(&configured_bootstrap_peers, &configured_relay_peers);
        }
        Self {
            state: NodeLifecycleState::Stopped,
            listen_mode: None,
            discovery_state: DiscoveryState::Inactive,
            discovery_generation: 0,
            local_peer_id: None,
            telemetry,
            transfers: Arc::new(StdMutex::new(TransferRegistry::default())),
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
            configured_relay_peers,
            autonat_only_global_ips: true,
            autonat_boot_delay: Duration::from_secs(3),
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
        inner.configured_relay_peers.clear();
        if let Ok(mut t) = inner.telemetry.lock() {
            t.sync_configured_infrastructure(&[], &[]);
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
        let initial_relay_peers = guard.configured_relay_peers.clone();
        let autonat_only_global_ips = guard.autonat_only_global_ips;
        let autonat_boot_delay = guard.autonat_boot_delay;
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
            t.sync_configured_infrastructure(&initial_bootstrap_peers, &initial_relay_peers);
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
                approval_timeout,
                mdns_ttl,
                mdns_query_interval,
                transfer_consent_timeout,
                internet_enabled_initial,
                initial_bootstrap_peers,
                initial_relay_peers,
                autonat_only_global_ips,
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

    /// Configures user/community bootstrap and Circuit Relay v2 multiaddresses
    /// (both must end with `/p2p/<PeerId>`). Updates a running Swarm live without restarting.
    pub async fn configure_internet_infrastructure(
        &self,
        bootstrap_addrs: Vec<String>,
        relay_addrs: Vec<String>,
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

        let mut parsed_relay = Vec::new();
        for raw in relay_addrs {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let entry = parse_infrastructure_multiaddr(trimmed)?;
            if !parsed_relay.contains(&entry) {
                parsed_relay.push(entry);
            }
        }

        let cmd_tx = {
            let mut guard = self.inner.lock().await;
            guard.configured_bootstrap_peers = parsed_boot.clone();
            guard.configured_relay_peers = parsed_relay.clone();
            if let Ok(mut t) = guard.telemetry.lock() {
                t.sync_configured_infrastructure(&parsed_boot, &parsed_relay);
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
                .send(SwarmCommand::UpdateInternetConfig {
                    bootstrap_peers: parsed_boot,
                    relay_peers: parsed_relay,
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

    /// Resolves a shareable Peer ID (via Kademlia DHT signed presence) OR an explicit `/p2p/<PeerId>` multiaddr.
    pub async fn lookup_internet_peer(&self, target: &str) -> Result<NetworkNodeStatus, String> {
        let parsed = parse_peer_lookup_target(target)?;
        let (local_peer_id, command_tx, telemetry, configured_relays) = {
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
                guard.configured_relay_peers.clone(),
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
                        return Err("That address belongs to a configured infrastructure bootstrap/relay node.".to_string());
                    }
                    let _ = t.record_internet_discovered_peer(
                        peer_id,
                        vec![addr],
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
                            // If a shared relay exists, mention manual/relay hint clearly
                            let suffix = if configured_relays.is_empty() {
                                String::new()
                            } else {
                                " Tip: paste the peer's full Shareable Peer Address if DHT record propagation hasn't completed.".to_string()
                            };
                            let full_err = format!("{err_msg}{suffix}");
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

        let (command_tx, telemetry, direct_addresses, relayed_addresses, wait_timeout) = {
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

            let (direct_addrs, relayed_addrs) = {
                let mut t = guard
                    .telemetry
                    .lock()
                    .map_err(|_| "Telemetry lock poisoned.".to_string())?;

                if t.is_infrastructure_peer(peer_id_str) {
                    return Err("Cannot open peer file-sharing session directly to a relay/bootstrap infrastructure peer.".to_string());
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

                let parsed_addrs: Vec<Multiaddr> = t
                    .discovered_peers
                    .get(peer_id_str)
                    .map(|d| {
                        d.addresses
                            .iter()
                            .filter_map(|raw| raw.parse::<Multiaddr>().ok())
                            .collect()
                    })
                    .unwrap_or_default();

                let mut direct = Vec::new();
                let mut relayed = Vec::new();
                for addr in parsed_addrs {
                    if is_relayed_multiaddr(&addr) {
                        let clean = ensure_peer_p2p_suffix(&addr, target_peer);
                        if !relayed.contains(&clean) {
                            relayed.push(clean);
                        }
                    } else if !direct.contains(&addr) {
                        direct.push(addr);
                    }
                }

                // If Internet connectivity is active with relays configured, synthesize shared
                // `/p2p-circuit` fallback candidates when no explicit circuit address was advertised yet.
                if relayed.is_empty() && guard.internet_enabled {
                    for (_, relay_addr) in &guard.configured_relay_peers {
                        let synthesized = relay_addr
                            .clone()
                            .with(Protocol::P2pCircuit)
                            .with(Protocol::P2p(target_peer));
                        if !relayed.contains(&synthesized) {
                            relayed.push(synthesized);
                        }
                    }
                }

                if direct.is_empty() && relayed.is_empty() {
                    return Err(
                        NetworkError::PeerNotDiscovered(peer_id_str.to_string()).to_string()
                    );
                }

                let first_addr_label = direct
                    .first()
                    .or_else(|| relayed.first())
                    .map(|a| a.to_string());
                t.mark_connecting(peer_id_str, first_addr_label, current_epoch_ms());
                (direct, relayed)
            };

            (
                command_tx,
                Arc::clone(&guard.telemetry),
                direct_addrs,
                relayed_addrs,
                DIAL_TIMEOUT + DIAL_TIMEOUT + guard.approval_timeout + Duration::from_secs(5),
            )
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(SwarmCommand::DialPeer {
                peer_id: target_peer,
                direct_addresses,
                relayed_addresses,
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

    pub async fn stop(&self) -> NetworkNodeStatus {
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
        let relay_cfg = guard.configured_relay_peers.clone();
        if let Ok(mut telemetry) = guard.telemetry.lock() {
            telemetry.local_discovery_active = false;
            telemetry.internet_enabled = false;
            telemetry.reachability = super::state::InternetReachability::Unknown;
            telemetry.reachability_confidence = 0;
            telemetry.autonat_diagnostics = None;
            telemetry.public_addresses.clear();
            telemetry.shareable_peer_addresses.clear();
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
            telemetry.sync_configured_infrastructure(&boot_cfg, &relay_cfg);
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
    pub(crate) async fn has_active_task(&self) -> bool {
        let guard = self.inner.lock().await;
        guard
            .task_handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_internet_infrastructure(
    swarm: &mut Swarm<ShadowBehaviour>,
    telemetry: &Arc<StdMutex<RuntimeTelemetry>>,
    enabled: bool,
    bootstrap_peers: &[(PeerId, Multiaddr)],
    relay_peers: &[(PeerId, Multiaddr)],
    relay_listeners: &mut HashMap<PeerId, libp2p::core::transport::ListenerId>,
    reserved_circuits: &mut HashMap<PeerId, Multiaddr>,
) {
    let active_relays: HashSet<PeerId> = if enabled {
        relay_peers.iter().map(|(p, _)| *p).collect()
    } else {
        HashSet::new()
    };

    let stale_listener_ids: Vec<PeerId> = relay_listeners
        .keys()
        .filter(|pid| !active_relays.contains(pid))
        .copied()
        .collect();
    for pid in stale_listener_ids {
        if let Some(lid) = relay_listeners.remove(&pid) {
            let _ = swarm.remove_listener(lid);
        }
        reserved_circuits.remove(&pid);
        swarm.behaviour_mut().autonat.remove_server(&pid);
        swarm
            .behaviour_mut()
            .keepalive
            .set_infrastructure(pid, false);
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
        return;
    }

    for (pid, addr) in relay_peers {
        swarm
            .behaviour_mut()
            .keepalive
            .set_infrastructure(*pid, true);

        // Defer `kad.add_address`, `kad.bootstrap()`, and `autonat.add_server()` for relay peers
        // until `ReservationReqAccepted` completes so no concurrent Kademlia/AutoNAT dial to `pid`
        // can race `relay::client`'s initial `Reserve` dial with `DialPeerConditionFalse`.
        if !relay_listeners.contains_key(pid) {
            let circuit_addr = ensure_peer_p2p_suffix(addr, *pid).with(Protocol::P2pCircuit);
            match swarm.listen_on(circuit_addr) {
                Ok(lid) => {
                    relay_listeners.insert(*pid, lid);
                    if let Ok(mut t) = telemetry.lock() {
                        t.update_infrastructure_status(
                            &pid.to_string(),
                            true,
                            InfrastructureStatus::Connecting,
                            None,
                            None,
                        );
                    }
                }
                Err(err) => {
                    if let Ok(mut t) = telemetry.lock() {
                        t.update_infrastructure_status(
                            &pid.to_string(),
                            true,
                            InfrastructureStatus::Failed,
                            None,
                            Some(format!("Relay circuit listen failed: {err}")),
                        );
                    }
                }
            }
        }
    }

    let mut dialed_non_relay_bootstrap = false;
    for (pid, addr) in bootstrap_peers {
        if active_relays.contains(pid) && !reserved_circuits.contains_key(pid) {
            continue;
        }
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
        dialed_non_relay_bootstrap = true;

        if swarm.is_connected(pid) {
            if let Ok(mut t) = telemetry.lock() {
                t.update_infrastructure_status(
                    &pid.to_string(),
                    false,
                    InfrastructureStatus::Connected,
                    None,
                    None,
                );
            }
        } else {
            if let Ok(mut t) = telemetry.lock() {
                t.update_infrastructure_status(
                    &pid.to_string(),
                    false,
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
                    t.update_infrastructure_status(
                        &pid.to_string(),
                        false,
                        InfrastructureStatus::Failed,
                        None,
                        Some(err.to_string()),
                    );
                }
            }
        }
    }

    if dialed_non_relay_bootstrap {
        let _ = swarm.behaviour_mut().kad.bootstrap();
    }
}

fn publish_signed_presence(
    swarm: &mut Swarm<ShadowBehaviour>,
    keypair: &Keypair,
    local_peer_id: &str,
    telemetry: &Arc<StdMutex<RuntimeTelemetry>>,
    reserved_circuits: &HashMap<PeerId, Multiaddr>,
) {
    let mut candidates: Vec<Multiaddr> = Vec::new();
    if let Ok(t) = telemetry.lock() {
        for raw in &t.public_addresses {
            if let Ok(ma) = raw.parse::<Multiaddr>() {
                candidates.push(ma);
            }
        }
    }
    for circ in reserved_circuits.values() {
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
    approval_timeout: Duration,
    mdns_ttl: Duration,
    _mdns_query_interval: Duration,
    transfer_consent_timeout: Duration,
    mut internet_enabled: bool,
    mut bootstrap_peers: Vec<(PeerId, Multiaddr)>,
    mut relay_peers: Vec<(PeerId, Multiaddr)>,
    autonat_only_global_ips: bool,
    ready_tx: oneshot::Sender<Result<String, String>>,
    self_cmd_tx: mpsc::Sender<SwarmCommand>,
    shutdown_rx: &mut oneshot::Receiver<()>,
    command_rx: &mut mpsc::Receiver<SwarmCommand>,
) {
    let mut ready_sender = Some(ready_tx);
    let mut pending_dials: HashMap<PeerId, PendingDialAttempt> = HashMap::new();
    let mut pending_outbound_approvals: HashMap<OutboundRequestId, PendingOutboundApproval> =
        HashMap::new();
    let mut pending_inbound_approvals: HashMap<String, PendingInboundChannel> = HashMap::new();
    let mut pending_control_replies: HashMap<
        OutboundRequestId,
        oneshot::Sender<Result<(), String>>,
    > = HashMap::new();
    let mut pending_kad_lookups: HashMap<
        kad::QueryId,
        (PeerId, Instant, oneshot::Sender<Result<(), String>>, bool),
    > = HashMap::new();
    let mut relay_listeners: HashMap<PeerId, libp2p::core::transport::ListenerId> = HashMap::new();
    let mut reserved_relay_circuits: HashMap<PeerId, Multiaddr> = HashMap::new();
    let mut pending_dcutr_upgrades: HashMap<PeerId, (ConnectionId, Option<String>)> =
        HashMap::new();
    let mut raw_peer_connections: HashMap<PeerId, Vec<(ConnectionId, String)>> = HashMap::new();
    let mut last_presence_publish: Option<Instant> = None;
    let mut pending_closes: Vec<(ConnectionId, Instant)> = Vec::new();
    let mut locally_closed_connections: HashSet<ConnectionId> = HashSet::new();
    let mut locally_disconnected_peers: HashSet<PeerId> = HashSet::new();
    let mut next_request_seq: u64 = 1;
    let mut sweep_interval = tokio::time::interval(Duration::from_millis(100));

    if internet_enabled {
        apply_internet_infrastructure(
            &mut swarm,
            &telemetry,
            true,
            &bootstrap_peers,
            &relay_peers,
            &mut relay_listeners,
            &mut reserved_relay_circuits,
        );
    }

    loop {
        tokio::select! {
            _ = &mut *shutdown_rx => {
                for (_, attempt) in pending_dials.drain() {
                    let _ = attempt.reply.send(Err("Node stopped during connection attempt.".to_string()));
                }
                for (_, pending) in pending_outbound_approvals.drain() {
                    let _ = pending.reply.send(Err("Node stopped during approval.".to_string()));
                }
                for (_, tx) in pending_control_replies.drain() {
                    let _ = tx.send(Err("Node stopped.".to_string()));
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

                // Trigger Circuit Relay v2 fallback if a direct-first dial stalls on a silent NAT/firewall drop
                let timed_out_direct_peers: Vec<PeerId> = pending_dials
                    .iter()
                    .filter(|(_, a)| {
                        !a.using_relay
                            && !a.fallback_relayed.is_empty()
                            && a.direct_deadline.is_some_and(|d| now >= d)
                    })
                    .map(|(pid, _)| *pid)
                    .collect();
                for pid in timed_out_direct_peers {
                    if let Some(mut attempt) = pending_dials.remove(&pid) {
                        let relay_addrs = std::mem::take(&mut attempt.fallback_relayed);
                        let first_relay_str =
                            relay_addrs.first().map(|a| a.to_string()).unwrap_or_default();
                        let now_ms = current_epoch_ms();
                        if let Ok(mut t) = telemetry.lock() {
                            t.mark_connecting(&pid.to_string(), Some(first_relay_str.clone()), now_ms);
                            t.nat_traversal_summary = format!(
                                "Direct dial timed out for {pid}; falling back to Circuit Relay v2"
                            );
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(pid.to_string()),
                                connection_id: None,
                                remote_address: Some(first_relay_str),
                                discovery_generation: None,
                                event_type: "DirectDialFailedFallbackRelay".to_string(),
                                connection_state: "Connecting".to_string(),
                                request_id: None,
                                approval_deadline_ms: None,
                                reason: Some("Direct P2P attempt timed out; falling back to Circuit Relay v2".to_string()),
                                initiator: Some("local".to_string()),
                            });
                        }
                        let relay_dial = DialOpts::peer_id(pid)
                            .addresses(relay_addrs)
                            .condition(PeerCondition::Always)
                            .allocate_new_port()
                            .build();
                        let relay_conn_id = relay_dial.connection_id();
                        match swarm.dial(relay_dial) {
                            Ok(()) => {
                                attempt.using_relay = true;
                                attempt.current_dial_id = relay_conn_id;
                                attempt.direct_deadline = None;
                                pending_dials.insert(pid, attempt);
                            }
                            Err(err) => {
                                let msg = format_dial_error(&err, Some(&pid));
                                if let Ok(mut t) = telemetry.lock() {
                                    t.record_connection_failed(&pid.to_string(), msg.clone(), now_ms);
                                }
                                let _ = attempt.reply.send(Err(msg));
                            }
                        }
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

                // Periodically refresh our signed presence record in Kademlia while internet is active
                if internet_enabled
                    && last_presence_publish.is_none_or(|t| now.saturating_duration_since(t) >= PRESENCE_REPUBLISH_INTERVAL)
                {
                    publish_signed_presence(
                        &mut swarm,
                        &keypair,
                        &local_peer_id,
                        &telemetry,
                        &reserved_relay_circuits,
                    );
                    last_presence_publish = Some(now);
                }

                // Expire stale mDNS & internet discovered entries (fallback if goodbye packet not supported)
                if let Ok(mut t) = telemetry.lock() {
                    t.expire_stale_discovered_peers_logged(
                        now,
                        Some(&local_peer_id),
                        current_epoch_ms(),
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
            Some(cmd) = command_rx.recv() => {
                match cmd {
                    SwarmCommand::DialPeer {
                        peer_id,
                        direct_addresses,
                        relayed_addresses,
                        reply,
                    } => {
                        let peer_str = peer_id.to_string();
                        let already_approved = telemetry
                            .lock()
                            .ok()
                            .is_some_and(|t| t.active_connections.contains_key(&peer_str));
                        if already_approved {
                            let _ = reply.send(Err(
                                NetworkError::DuplicateConnection("Peer is already connected.".to_string()).to_string()
                            ));
                            continue;
                        }
                        if pending_dials.contains_key(&peer_id)
                            || pending_outbound_approvals.values().any(|p| p.peer_id == peer_id)
                        {
                            let _ = reply.send(Err(
                                NetworkError::DuplicateConnection("Connection attempt already in progress.".to_string()).to_string()
                            ));
                            continue;
                        }

                        if swarm.is_connected(&peer_id) {
                            if let Some((conn_id, remote_addr)) = raw_peer_connections
                                .get(&peer_id)
                                .and_then(|conns| conns.first().cloned())
                            {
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

                        let (dial_addrs, fallback_relayed, using_relay, log_reason) =
                            if !direct_addresses.is_empty() {
                                let first = direct_addresses[0].clone();
                                (
                                    direct_addresses,
                                    relayed_addresses,
                                    false,
                                    format!("Direct dial attempt first: {first}"),
                                )
                            } else {
                                let first = relayed_addresses.first().map(|a| a.to_string()).unwrap_or_default();
                                (
                                    relayed_addresses,
                                    Vec::new(),
                                    true,
                                    format!("Dialing via Circuit Relay v2: {first}"),
                                )
                            };

                        if let Ok(mut t) = telemetry.lock() {
                            if using_relay {
                                t.nat_traversal_summary = format!("Dialing {peer_id} via Circuit Relay v2 fallback");
                            } else {
                                t.nat_traversal_summary = format!("Attempting direct P2P dial to {peer_id}");
                            }
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: current_epoch_ms(),
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_id.to_string()),
                                connection_id: None,
                                remote_address: None,
                                discovery_generation: None,
                                event_type: "DialInitiated".to_string(),
                                connection_state: "Connecting".to_string(),
                                request_id: None,
                                approval_deadline_ms: None,
                                reason: Some(log_reason),
                                initiator: Some("local".to_string()),
                            });
                        }

                        let dial_opts = DialOpts::peer_id(peer_id)
                            .addresses(dial_addrs)
                            .condition(PeerCondition::Disconnected)
                            .allocate_new_port()
                            .build();
                        let dial_conn_id = dial_opts.connection_id();

                        match swarm.dial(dial_opts) {
                            Ok(()) => {
                                pending_dials.insert(
                                    peer_id,
                                    PendingDialAttempt {
                                        current_dial_id: dial_conn_id,
                                        direct_deadline: if !using_relay && !fallback_relayed.is_empty() {
                                            Some(Instant::now() + DIRECT_DIAL_FALLBACK_TIMEOUT)
                                        } else {
                                            None
                                        },
                                        fallback_relayed,
                                        using_relay,
                                        reply,
                                    },
                                );
                            }
                            Err(err) => {
                                let msg = format_dial_error(&err, Some(&peer_id));
                                let now_ms = current_epoch_ms();
                                if let Ok(mut t) = telemetry.lock() {
                                    t.record_connection_failed(&peer_id.to_string(), msg.clone(), now_ms);
                                    t.push_lifecycle_log(ConnectionLifecycleLog {
                                        timestamp_ms: now_ms,
                                        local_peer_id: local_peer_id.clone(),
                                        remote_peer_id: Some(peer_id.to_string()),
                                        connection_id: None,
                                        remote_address: None,
                                        discovery_generation: None,
                                        event_type: "DialFailure".to_string(),
                                        connection_state: "Failed".to_string(),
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
                    SwarmCommand::AcceptRequest { request_id, reply } => {
                        let Some(pending) = pending_inbound_approvals.remove(&request_id) else {
                            let _ = reply.send(Err(
                                NetworkError::ApprovalRequestNotFound(request_id).to_string()
                            ));
                            continue;
                        };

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
                        let pending_upgrade = pending_dcutr_upgrades.remove(&pending.peer_id);
                        if let Ok(mut t) = telemetry.lock() {
                            t.pending_requests.remove(&request_id);
                            t.record_approved_connection(
                                &peer_str,
                                &conn_str,
                                pending.remote_address,
                                now_ms,
                            );
                            if let Some((up_conn_id, up_addr)) = pending_upgrade {
                                t.record_dcutr_upgrade(
                                    &peer_str,
                                    &up_conn_id.to_string(),
                                    up_addr,
                                    now_ms,
                                );
                            }
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_str),
                                connection_id: Some(conn_str),
                                remote_address: None,
                                discovery_generation: None,
                                event_type: "ApprovalAccepted".to_string(),
                                connection_state: "Connected".to_string(),
                                request_id: Some(request_id),
                                approval_deadline_ms: Some(pending.expires_at_ms),
                                reason: Some("Approval response sent: Accepted".to_string()),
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

                        pending_dcutr_upgrades.remove(&pending.peer_id);
                        locally_disconnected_peers.insert(pending.peer_id);
                        pending_closes.push((pending.connection_id, Instant::now() + Duration::from_millis(60)));
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::DisconnectPeer { peer_id, reply } => {
                        swarm.behaviour_mut().keepalive.set_approved(peer_id, false);
                        swarm.behaviour_mut().file_stream.set_peer_approved(peer_id, false);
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
                            // Stop mDNS responder sockets immediately and broadcast RFC 6762 TTL=0 goodbye,
                            // while preserving approved peer connections.
                            swarm.behaviour_mut().mdns.disable_and_goodbye().await;
                            let connected_peer_ids: Vec<PeerId> =
                                swarm.connected_peers().copied().collect();
                            for peer in connected_peer_ids {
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
                            apply_internet_infrastructure(
                                &mut swarm,
                                &telemetry,
                                true,
                                &bootstrap_peers,
                                &relay_peers,
                                &mut relay_listeners,
                                &mut reserved_relay_circuits,
                            );
                            publish_signed_presence(
                                &mut swarm,
                                &keypair,
                                &local_peer_id,
                                &telemetry,
                                &reserved_relay_circuits,
                            );
                            last_presence_publish = Some(Instant::now());
                        } else {
                            apply_internet_infrastructure(
                                &mut swarm,
                                &telemetry,
                                false,
                                &bootstrap_peers,
                                &relay_peers,
                                &mut relay_listeners,
                                &mut reserved_relay_circuits,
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
                    SwarmCommand::UpdateInternetConfig {
                        bootstrap_peers: new_boot,
                        relay_peers: new_relays,
                        reply,
                    } => {
                        // Clean up old infra peer flags before replacing config
                        for (pid, _) in bootstrap_peers.iter().chain(relay_peers.iter()) {
                            swarm.behaviour_mut().keepalive.set_infrastructure(*pid, false);
                            swarm.behaviour_mut().autonat.remove_server(pid);
                        }
                        bootstrap_peers = new_boot;
                        relay_peers = new_relays;
                        if let Ok(mut t) = telemetry.lock() {
                            t.sync_configured_infrastructure(&bootstrap_peers, &relay_peers);
                        }
                        if internet_enabled {
                            apply_internet_infrastructure(
                                &mut swarm,
                                &telemetry,
                                true,
                                &bootstrap_peers,
                                &relay_peers,
                                &mut relay_listeners,
                                &mut reserved_relay_circuits,
                            );
                            publish_signed_presence(
                                &mut swarm,
                                &keypair,
                                &local_peer_id,
                                &telemetry,
                                &reserved_relay_circuits,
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
                            apply_internet_infrastructure(
                                &mut swarm,
                                &telemetry,
                                true,
                                &bootstrap_peers,
                                &relay_peers,
                                &mut relay_listeners,
                                &mut reserved_relay_circuits,
                            );
                            publish_signed_presence(
                                &mut swarm,
                                &keypair,
                                &local_peer_id,
                                &telemetry,
                                &reserved_relay_circuits,
                            );
                            last_presence_publish = Some(Instant::now());
                        }
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::SendPeerControl { peer_id, message, reply } => {
                        let req_id = swarm
                            .behaviour_mut()
                            .peer_control
                            .send_request(&peer_id, message);
                        pending_control_replies.insert(req_id, reply);
                    }
                }
            }
            event = swarm.select_next_some() => {
                match event {
                    SwarmEvent::NewListenAddr { address, .. } => {
                        let addr_str = address.to_string();
                        if is_relayed_multiaddr(&address) {
                            if let Some(relay_pid) = extract_relay_peer_from_circuit(&address) {
                                let full_circ = ensure_peer_p2p_suffix(
                                    &address,
                                    keypair.public().to_peer_id(),
                                );
                                reserved_relay_circuits.insert(relay_pid, full_circ.clone());
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_infrastructure_status(
                                        &relay_pid.to_string(),
                                        true,
                                        InfrastructureStatus::Reserved,
                                        Some(full_circ.to_string()),
                                        None,
                                    );
                                }
                                if internet_enabled {
                                    publish_signed_presence(
                                        &mut swarm,
                                        &keypair,
                                        &local_peer_id,
                                        &telemetry,
                                        &reserved_relay_circuits,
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
                            if let Some(relay_pid) = extract_relay_peer_from_circuit(&address) {
                                reserved_relay_circuits.remove(&relay_pid);
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_infrastructure_status(
                                        &relay_pid.to_string(),
                                        true,
                                        InfrastructureStatus::Connecting,
                                        None,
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
                                &reserved_relay_circuits,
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
                        if let Some((relay_pid, _)) = relay_listeners.iter().find(|(_, lid)| **lid == listener_id) {
                            if let Ok(mut t) = telemetry.lock() {
                                t.update_infrastructure_status(
                                    &relay_pid.to_string(),
                                    true,
                                    InfrastructureStatus::Failed,
                                    None,
                                    Some(format!("Relay listener error: {err_msg}")),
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
                        if let Err(err) = reason {
                            let err_msg = err.to_string();
                            if let Some(relay_pid) = relay_listeners
                                .iter()
                                .find(|(_, lid)| **lid == listener_id)
                                .map(|(pid, _)| *pid)
                            {
                                relay_listeners.remove(&relay_pid);
                                reserved_relay_circuits.remove(&relay_pid);
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_infrastructure_status(
                                        &relay_pid.to_string(),
                                        true,
                                        InfrastructureStatus::Failed,
                                        None,
                                        Some(format!("Relay reservation closed: {err_msg}")),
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
                    }
                    SwarmEvent::ConnectionEstablished {
                        peer_id,
                        connection_id,
                        endpoint,
                        ..
                    } => {
                        let remote_multiaddr = endpoint.get_remote_address().clone();
                        let remote_addr = remote_multiaddr.to_string();
                        let peer_str = peer_id.to_string();
                        let conn_str = connection_id.to_string();
                        let now_ms = current_epoch_ms();
                        raw_peer_connections
                            .entry(peer_id)
                            .or_default()
                            .push((connection_id, remote_addr.clone()));

                        let is_infra = telemetry
                            .lock()
                            .ok()
                            .is_some_and(|t| t.is_infrastructure_peer(&peer_str));

                        if is_infra {
                            // Infrastructure bootstrap / relay peer: NEVER auto-approve file_stream
                            // and NEVER raise an incoming user connection approval modal.
                            swarm.behaviour_mut().keepalive.set_infrastructure(peer_id, true);
                            if !is_relayed_multiaddr(&remote_multiaddr) {
                                let clean_remote = strip_trailing_p2p(&remote_multiaddr);
                                swarm.behaviour_mut().kad.add_address(&peer_id, clean_remote.clone());
                                swarm
                                    .behaviour_mut()
                                    .autonat
                                    .add_server(peer_id, Some(clean_remote));
                            }
                            if let Ok(mut t) = telemetry.lock() {
                                t.update_infrastructure_status(
                                    &peer_str,
                                    false,
                                    InfrastructureStatus::Connected,
                                    None,
                                    None,
                                );
                            }
                            let _ = swarm.behaviour_mut().kad.bootstrap();
                            continue;
                        }

                        match endpoint {
                            ConnectedPoint::Dialer { .. } => {
                                if let Some(attempt) = pending_dials.remove(&peer_id) {
                                    if let Err(err) = verify_expected_peer_id(&peer_id, &peer_id) {
                                        let _ = attempt.reply.send(Err(err));
                                        locally_closed_connections.insert(connection_id);
                                        let _ = swarm.close_connection(connection_id);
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
                                            event_type: if attempt.using_relay {
                                                "NoiseAuthenticatedOutboundRelay".to_string()
                                            } else {
                                                "NoiseAuthenticatedOutbound".to_string()
                                            },
                                            connection_state: "PendingApproval".to_string(),
                                            request_id: None,
                                            approval_deadline_ms: None,
                                            reason: Some(if attempt.using_relay {
                                                "Noise completed over Circuit Relay v2; approval request sent".to_string()
                                            } else {
                                                "Noise completed; approval request sent".to_string()
                                            }),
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
                                } else if let Ok(mut t) = telemetry.lock() {
                                    // Secondary outbound connection (e.g., DCUtR direct hole-punch upgrade)
                                    if t.active_connections.contains_key(&peer_str) {
                                        swarm.behaviour_mut().keepalive.set_approved(peer_id, true);
                                        swarm.behaviour_mut().file_stream.set_peer_approved(peer_id, true);
                                        t.record_approved_connection(
                                            &peer_str,
                                            &conn_str,
                                            remote_addr,
                                            now_ms,
                                        );
                                    } else {
                                        t.unapproved_connections.insert(conn_str, (peer_str, remote_addr));
                                    }
                                }
                            }
                            ConnectedPoint::Listener { .. } => {
                                if let Ok(mut t) = telemetry.lock() {
                                    if t.active_connections.contains_key(&peer_str) {
                                        swarm.behaviour_mut().keepalive.set_approved(peer_id, true);
                                        swarm.behaviour_mut().file_stream.set_peer_approved(peer_id, true);
                                        t.record_approved_connection(
                                            &peer_str,
                                            &conn_str,
                                            remote_addr,
                                            now_ms,
                                        );
                                    } else {
                                        t.unapproved_connections.insert(conn_str.clone(), (peer_str.clone(), remote_addr));
                                        t.push_lifecycle_log(ConnectionLifecycleLog {
                                            timestamp_ms: now_ms,
                                            local_peer_id: local_peer_id.clone(),
                                            remote_peer_id: Some(peer_str),
                                            connection_id: Some(conn_str),
                                            remote_address: None,
                                            discovery_generation: None,
                                            event_type: "NoiseAuthenticatedInbound".to_string(),
                                            connection_state: "Unapproved".to_string(),
                                            request_id: None,
                                            approval_deadline_ms: None,
                                            reason: Some("Awaiting approval request".to_string()),
                                            initiator: Some("remote".to_string()),
                                        });
                                    }
                                }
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
                            pending_dcutr_upgrades.remove(&peer_id);

                            let is_infra = telemetry
                                .lock()
                                .ok()
                                .is_some_and(|t| t.is_infrastructure_peer(&peer_str));
                            if is_infra {
                                reserved_relay_circuits.remove(&peer_id);
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_infrastructure_status(
                                        &peer_str,
                                        false,
                                        if cause.is_some() {
                                            InfrastructureStatus::Failed
                                        } else {
                                            InfrastructureStatus::Configured
                                        },
                                        None,
                                        cause.as_ref().map(|c| format!("Disconnected: {c}")),
                                    );
                                }
                                continue;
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
                        }

                        let initiator = if was_local { "local" } else { "remote" };
                        let reason_str = if was_local {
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
                            t.record_connection_closed(
                                &peer_str,
                                &conn_str,
                                num_established as usize,
                                Some(reason_str.clone()),
                                now_ms,
                            );
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_str),
                                connection_id: Some(conn_str),
                                remote_address: None,
                                discovery_generation: None,
                                event_type: "ConnectionClosed".to_string(),
                                connection_state: if num_established > 0 {
                                    "Connected".to_string()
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
                            let is_infra = telemetry
                                .lock()
                                .ok()
                                .is_some_and(|t| t.is_infrastructure_peer(&pid.to_string()));
                            if is_infra {
                                if let Ok(mut t) = telemetry.lock() {
                                    t.update_infrastructure_status(
                                        &pid.to_string(),
                                        false,
                                        InfrastructureStatus::Failed,
                                        None,
                                        Some(msg),
                                    );
                                }
                                continue;
                            }

                            let is_identity_mismatch =
                                matches!(error, libp2p::swarm::DialError::WrongPeerId { .. });

                            if let Some(mut attempt) = pending_dials.remove(&pid) {
                                // Ignore stale dial error if we already moved on to Phase 2 relay dial.
                                if attempt.current_dial_id != connection_id {
                                    pending_dials.insert(pid, attempt);
                                    continue;
                                }
                                if !is_identity_mismatch
                                    && !attempt.using_relay
                                    && !attempt.fallback_relayed.is_empty()
                                {
                                    let relay_addrs = std::mem::take(&mut attempt.fallback_relayed);
                                    let first_relay_str = relay_addrs
                                        .first()
                                        .map(|a| a.to_string())
                                        .unwrap_or_default();
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.mark_connecting(
                                            &pid.to_string(),
                                            Some(first_relay_str.clone()),
                                            now_ms,
                                        );
                                        t.nat_traversal_summary = format!(
                                            "Direct dial failed for {pid}; falling back to Circuit Relay v2"
                                        );
                                        t.push_lifecycle_log(ConnectionLifecycleLog {
                                            timestamp_ms: now_ms,
                                            local_peer_id: local_peer_id.clone(),
                                            remote_peer_id: Some(pid.to_string()),
                                            connection_id: None,
                                            remote_address: Some(first_relay_str),
                                            discovery_generation: None,
                                            event_type: "DirectDialFailedFallbackRelay".to_string(),
                                            connection_state: "Connecting".to_string(),
                                            request_id: None,
                                            approval_deadline_ms: None,
                                            reason: Some(format!("Direct failed ({msg}); trying Circuit Relay v2")),
                                            initiator: Some("local".to_string()),
                                        });
                                    }

                                    let relay_dial = DialOpts::peer_id(pid)
                                        .addresses(relay_addrs)
                                        .condition(PeerCondition::Always)
                                        .allocate_new_port()
                                        .build();
                                    let relay_conn_id = relay_dial.connection_id();
                                    match swarm.dial(relay_dial) {
                                        Ok(()) => {
                                            attempt.using_relay = true;
                                            attempt.current_dial_id = relay_conn_id;
                                            attempt.direct_deadline = None;
                                            pending_dials.insert(pid, attempt);
                                            continue;
                                        }
                                        Err(relay_err) => {
                                            let relay_msg = format_dial_error(&relay_err, Some(&pid));
                                            if let Ok(mut t) = telemetry.lock() {
                                                t.record_connection_failed(
                                                    &pid.to_string(),
                                                    relay_msg.clone(),
                                                    now_ms,
                                                );
                                            }
                                            let _ = attempt.reply.send(Err(relay_msg));
                                            continue;
                                        }
                                    }
                                }

                                if let Ok(mut t) = telemetry.lock() {
                                    t.record_connection_failed(&pid.to_string(), msg.clone(), now_ms);
                                    t.push_lifecycle_log(ConnectionLifecycleLog {
                                        timestamp_ms: now_ms,
                                        local_peer_id: local_peer_id.clone(),
                                        remote_peer_id: Some(pid.to_string()),
                                        connection_id: None,
                                        remote_address: None,
                                        discovery_generation: None,
                                        event_type: "DialFailure".to_string(),
                                        connection_state: "Failed".to_string(),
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
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Approval(
                        request_response::Event::Message {
                            peer,
                            connection_id,
                            message,
                        },
                    )) => match message {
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
                                .unwrap_or_else(|| "Unknown LAN address".to_string());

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
                                    connection_state: "PendingApproval".to_string(),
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
                                        swarm.behaviour_mut().keepalive.set_approved(pending.peer_id, true);
                                        swarm.behaviour_mut().file_stream.set_peer_approved(pending.peer_id, true);
                                        let pending_upgrade = pending_dcutr_upgrades.remove(&pending.peer_id);
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_approved_connection(
                                                &peer_str,
                                                &conn_str,
                                                pending.remote_address,
                                                now_ms,
                                            );
                                            if let Some((up_conn_id, up_addr)) = pending_upgrade {
                                                t.record_dcutr_upgrade(
                                                    &peer_str,
                                                    &up_conn_id.to_string(),
                                                    up_addr,
                                                    now_ms,
                                                );
                                            }
                                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                                timestamp_ms: now_ms,
                                                local_peer_id: local_peer_id.clone(),
                                                remote_peer_id: Some(peer_str),
                                                connection_id: Some(conn_str),
                                                remote_address: None,
                                                discovery_generation: None,
                                                event_type: "ApprovalResponseReceived".to_string(),
                                                connection_state: "Connected".to_string(),
                                                request_id: None,
                                                approval_deadline_ms: None,
                                                reason: Some("Accepted by remote peer".to_string()),
                                                initiator: Some("remote".to_string()),
                                            });
                                        }
                                        let _ = pending.reply.send(Ok(()));
                                    }
                                    ApprovalResponse::Rejected { reason } => {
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
                    },
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Approval(
                        request_response::Event::OutboundFailure {
                            request_id, error, ..
                        },
                    )) => {
                        if let Some(pending) = pending_outbound_approvals.remove(&request_id) {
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
                        request_response::Event::Message { peer, message, .. },
                    )) => match message {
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
                                        swarm.behaviour_mut().file_stream.open_stream(peer, tid);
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
                    },
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::PeerControl(
                        request_response::Event::OutboundFailure {
                            request_id, error, ..
                        },
                    )) => {
                        if let Some(tx) = pending_control_replies.remove(&request_id) {
                            let _ = tx.send(Err(format!("Peer control message failed: {error}")));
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
                        info,
                        ..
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
                                    &reserved_relay_circuits,
                                );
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
                                let circ = reserved_relay_circuits
                                    .get(&relay_peer_id)
                                    .cloned()
                                    .or_else(|| {
                                        relay_peers
                                            .iter()
                                            .find(|(pid, _)| pid == &relay_peer_id)
                                            .map(|(pid, base)| {
                                                ensure_peer_p2p_suffix(base, *pid)
                                                    .with(Protocol::P2pCircuit)
                                                    .with(Protocol::P2p(keypair.public().to_peer_id()))
                                            })
                                    });
                                if let Some(circ_addr) = circ {
                                    reserved_relay_circuits.insert(relay_peer_id, circ_addr.clone());
                                    if let Some((_, relay_base)) = relay_peers
                                        .iter()
                                        .chain(bootstrap_peers.iter())
                                        .find(|(pid, _)| pid == &relay_peer_id)
                                    {
                                        let base = strip_trailing_p2p(relay_base);
                                        swarm
                                            .behaviour_mut()
                                            .kad
                                            .add_address(&relay_peer_id, base.clone());
                                        swarm
                                            .behaviour_mut()
                                            .autonat
                                            .add_server(relay_peer_id, Some(base));
                                        let _ = swarm.behaviour_mut().kad.bootstrap();
                                    }
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.update_infrastructure_status(
                                            &relay_peer_id.to_string(),
                                            true,
                                            InfrastructureStatus::Reserved,
                                            Some(circ_addr.to_string()),
                                            None,
                                        );
                                        t.nat_traversal_summary = format!(
                                            "Relay reservation active via {relay_peer_id}"
                                        );
                                        t.push_lifecycle_log(ConnectionLifecycleLog {
                                            timestamp_ms: now_ms,
                                            local_peer_id: local_peer_id.clone(),
                                            remote_peer_id: Some(relay_peer_id.to_string()),
                                            connection_id: None,
                                            remote_address: Some(circ_addr.to_string()),
                                            discovery_generation: None,
                                            event_type: "RelayReservationAccepted".to_string(),
                                            connection_state: "Reserved".to_string(),
                                            request_id: None,
                                            approval_deadline_ms: None,
                                            reason: Some("Circuit Relay v2 reservation active".to_string()),
                                            initiator: Some("remote".to_string()),
                                        });
                                    }
                                    if internet_enabled {
                                        publish_signed_presence(
                                            &mut swarm,
                                            &keypair,
                                            &local_peer_id,
                                            &telemetry,
                                            &reserved_relay_circuits,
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
                                        event_type: "RelayCircuitEstablished".to_string(),
                                        connection_state: "Relayed".to_string(),
                                        request_id: None,
                                        approval_deadline_ms: None,
                                        reason: Some("Noise end-to-end session routed over Circuit Relay v2".to_string()),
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
                                        "Private / behind NAT — outbound direct dials supported; inbound peers use DCUtR or Circuit Relay v2.".to_string(),
                                    ),
                                    autonat::NatStatus::Unknown => {
                                        Some("AutoNAT probing reachability...".to_string())
                                    }
                                };
                                if let Ok(mut t) = telemetry.lock() {
                                    if is_truly_public && !autonat_only_global_ips {
                                        if let autonat::NatStatus::Public(ref addr) = new {
                                            t.reachability = super::state::InternetReachability::Public;
                                            t.reachability_confidence = confidence;
                                            t.autonat_diagnostics = diag.clone();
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
                                        &reserved_relay_circuits,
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
                                            "AutoNAT probe inconclusive ({error:?}); relay fallback ready."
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
                                let conn_str = conn_id.to_string();
                                let upgraded_addr = telemetry.lock().ok().and_then(|t| {
                                    t.active_connections
                                        .get(&peer_str)
                                        .and_then(|c| c.connection_addresses.get(&conn_str).cloned())
                                        .or_else(|| {
                                            t.unapproved_connections
                                                .get(&conn_str)
                                                .map(|(_, a)| a.clone())
                                        })
                                });
                                let already_approved = telemetry
                                    .lock()
                                    .ok()
                                    .is_some_and(|t| t.active_connections.contains_key(&peer_str));
                                if already_approved {
                                    swarm.behaviour_mut().keepalive.set_approved(remote_peer_id, true);
                                    swarm.behaviour_mut().file_stream.set_peer_approved(remote_peer_id, true);
                                    if let Ok(mut t) = telemetry.lock() {
                                        t.record_dcutr_upgrade(
                                            &peer_str,
                                            &conn_str,
                                            upgraded_addr,
                                            now_ms,
                                        );
                                    }
                                } else {
                                    pending_dcutr_upgrades
                                        .insert(remote_peer_id, (conn_id, upgraded_addr));
                                }
                            }
                            Err(err) => {
                                if let Ok(mut t) = telemetry.lock() {
                                    t.record_dcutr_failure(&peer_str, err.to_string());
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
                                    &reserved_relay_circuits,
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
                                if let Ok((verified_addrs, _expires_at_ms)) = verify_peer_presence(
                                    &verified_peer,
                                    &record.value,
                                    current_epoch_ms(),
                                ) {
                                    for addr in &verified_addrs {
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
                                                verified_addrs,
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
    }

    async fn spawn_test_infra_server() -> (PeerId, Multiaddr, oneshot::Sender<()>, JoinHandle<()>) {
        let key = Keypair::generate_ed25519();
        let pid = key.public().to_peer_id();

        let mut relay_cfg = relay::Config::default();
        relay_cfg.max_circuit_bytes = 16 * 1024 * 1024;
        relay_cfg.max_circuit_duration = Duration::from_secs(600);

        let mut kad_cfg = kad::Config::new(StreamProtocol::new(SHADOWSHARE_KAD_PROTOCOL));
        kad_cfg.set_record_ttl(Some(Duration::from_secs(INTERNET_PRESENCE_TTL_SECS)));
        let mut kad = kad::Behaviour::with_config(pid, kad::store::MemoryStore::new(pid), kad_cfg);
        kad.set_mode(Some(kad::Mode::Server));

        let autonat = autonat::Behaviour::new(
            pid,
            autonat::Config {
                only_global_ips: false,
                ..Default::default()
            },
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
        };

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
    async fn stage26_infra_isolation_dht_lookup_relay_fallback_approval_and_file_transfer() {
        use sha2::{Digest, Sha256};

        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-s26-relay-tx-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        let src_dir = test_dir.join("sender");
        let dst_dir = test_dir.join("receiver");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let (relay_pid, relay_addr, relay_stop, relay_handle) = spawn_test_infra_server().await;
        let relay_pid_str = relay_pid.to_string();
        let relay_addr_str = relay_addr.to_string();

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
            .configure_internet_infrastructure(
                vec![relay_addr_str.clone()],
                vec![relay_addr_str.clone()],
            )
            .await
            .unwrap();
        node_b
            .configure_internet_infrastructure(
                vec![relay_addr_str.clone()],
                vec![relay_addr_str.clone()],
            )
            .await
            .unwrap();

        // Enable internet connectivity WITHOUT enabling LAN mDNS
        node_b.enable_internet_connectivity(&id_b).await.unwrap();
        node_a.enable_internet_connectivity(&id_a).await.unwrap();

        // Wait for both A and B to reserve a circuit on Relay R
        let mut b_reserved = false;
        let mut a_reserved = false;
        for _ in 0..80 {
            let sb = node_b.status().await;
            let sa = node_a.status().await;
            b_reserved = sb
                .internet_status
                .relay_peers
                .iter()
                .any(|r| r.status == InfrastructureStatus::Reserved);
            a_reserved = sa
                .internet_status
                .relay_peers
                .iter()
                .any(|r| r.status == InfrastructureStatus::Reserved);
            if a_reserved && b_reserved {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let sb_diag = node_b.status().await;
        let sa_diag = node_a.status().await;
        assert!(
            b_reserved,
            "Node B should reserve a circuit on Relay R. last_error={:?}, internet={:?}",
            sb_diag.last_error, sb_diag.internet_status
        );
        assert!(
            a_reserved,
            "Node A should reserve a circuit on Relay R. last_error={:?}, internet={:?}",
            sa_diag.last_error, sa_diag.internet_status
        );

        // Verify infrastructure isolation: Relay R must NEVER appear as a discovered peer, pending approval, or connected user peer
        let sa_check = node_a.status().await;
        assert_eq!(sa_check.discovery_state, DiscoveryState::Inactive);
        assert!(sa_check.pending_connection_requests.is_empty());
        assert_eq!(sa_check.connected_peers, 0);
        assert!(
            !sa_check
                .discovered_peers
                .iter()
                .any(|p| p.peer_id == relay_pid_str)
        );
        assert!(node_a.connect_to_peer(&relay_pid_str).await.is_err());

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
        assert!(discovered_b.has_relayed_address);

        // Inject an unreachable closed localhost port alongside the relayed circuit so direct attempt
        // runs first, fails cleanly, and falls back to Circuit Relay v2.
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

        // Stage 2.4 Approval modal must STILL trigger over relayed links!
        let req_id = wait_for_pending_request(&node_b).await;
        node_b.accept_connection_request(&req_id).await.unwrap();
        dial_task.await.unwrap().unwrap();

        let sa_conn = node_a.status().await;
        assert_eq!(sa_conn.connected_peers, 1);
        assert!(
            matches!(
                sa_conn.connected_peer_details[0].route_type,
                super::super::state::ConnectionRouteType::Relayed
                    | super::super::state::ConnectionRouteType::UpgradedDirect
            ),
            "Expected Relayed or DCUtR-UpgradedDirect route, got {:?}",
            sa_conn.connected_peer_details[0].route_type
        );
        assert!(
            sa_conn
                .recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "RelayCircuitEstablished"),
            "Should log RelayCircuitEstablished when Circuit Relay v2 carries the fallback connection"
        );
        assert!(
            sa_conn
                .recent_lifecycle_events
                .iter()
                .any(|e| e.event_type == "DirectDialFailedFallbackRelay"),
            "Should log direct-first dial failure before falling back to Circuit Relay v2"
        );

        // Transfer > 200 KB file over Circuit Relay v2 and verify Stage 2.5 SHA-256 verification
        let source_path = src_dir.join("internet_relay_sample.bin");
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
            "Node B should receive transfer offer over relay"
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
        let rec = recv_completed.expect("Relayed file transfer should complete");
        assert_eq!(rec.status, TransferStatus::Completed);
        assert_eq!(rec.verification_status, VerificationStatus::Verified);
        assert_eq!(rec.sha256.as_deref(), Some(expected_hash.as_str()));
        let saved_bytes = std::fs::read(rec.destination_path.unwrap()).unwrap();
        assert_eq!(saved_bytes, payload);

        node_a.stop().await;
        node_b.stop().await;
        let _ = relay_stop.send(());
        let _ = relay_handle.await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }

    #[tokio::test]
    async fn stage26_autonat_public_reachability_and_direct_route_classification() {
        let test_dir =
            std::env::temp_dir().join(format!("shadowshare-s26-autonat-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&test_dir);
        std::fs::create_dir_all(&test_dir).unwrap();

        let (relay_pid, relay_addr, relay_stop, relay_handle) = spawn_test_infra_server().await;
        let _ = relay_pid;
        let relay_addr_str = relay_addr.to_string();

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
            .configure_internet_infrastructure(vec![relay_addr_str.clone()], vec![relay_addr_str])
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

        // Also verify direct-route classification on approved local peer connection
        let status_b = node_b.start_local_network_discovery(&id_b).await.unwrap();
        connect_and_approve_pair(&node_a, &node_b, &peer_b_str, &status_b).await;
        let sa = node_a.status().await;
        assert_eq!(sa.connected_peers, 1);
        assert_eq!(
            sa.connected_peer_details[0].route_type,
            super::super::state::ConnectionRouteType::Direct
        );

        node_a.stop().await;
        node_b.stop().await;
        let _ = relay_stop.send(());
        let _ = relay_handle.await;
        let _ = std::fs::remove_dir_all(&test_dir);
    }
}
