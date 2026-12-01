use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use libp2p::{
    Multiaddr, PeerId, Swarm, SwarmBuilder,
    core::ConnectedPoint,
    mdns, noise,
    request_response::{self, OutboundRequestId, ResponseChannel},
    swarm::{
        ConnectionId, SwarmEvent,
        dial_opts::{DialOpts, PeerCondition},
    },
    tcp, yamux,
};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::identity::manager::IdentityService;
use crate::identity::storage::SecretStore;

use super::behaviour::{ApprovalRequest, ApprovalResponse, ShadowBehaviour, ShadowBehaviourEvent};
use super::error::NetworkError;
use super::events::{
    PendingInboundRecord, RuntimeTelemetry, current_epoch_ms, format_dial_error,
    verify_expected_peer_id,
};
use super::logging::ConnectionLifecycleLog;
use super::state::{
    ConnectedPeersSnapshot, DiscoveredPeersSnapshot, DiscoveryState, ListenMode, NetworkNodeStatus,
    NodeLifecycleState, PeerConnectionState, PendingRequestsSnapshot,
};

pub const DEFAULT_LOOPBACK_LISTEN_ADDR: &str = "/ip4/127.0.0.1/tcp/0";
pub const DEFAULT_LAN_LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";
pub const DEFAULT_APPROVAL_TIMEOUT: Duration = Duration::from_secs(30);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

enum SwarmCommand {
    DialPeer {
        peer_id: PeerId,
        addresses: Vec<Multiaddr>,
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

struct NetworkInner {
    state: NodeLifecycleState,
    listen_mode: Option<ListenMode>,
    discovery_state: DiscoveryState,
    local_peer_id: Option<String>,
    telemetry: Arc<StdMutex<RuntimeTelemetry>>,
    started_at: Option<Instant>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    command_tx: Option<mpsc::Sender<SwarmCommand>>,
    task_handle: Option<JoinHandle<()>>,
    last_error: Option<String>,
    discovery_error: Option<String>,
    approval_timeout: Duration,
    idle_connection_timeout: Duration,
}

impl Default for NetworkInner {
    fn default() -> Self {
        Self {
            state: NodeLifecycleState::Stopped,
            listen_mode: None,
            discovery_state: DiscoveryState::Inactive,
            local_peer_id: None,
            telemetry: Arc::new(StdMutex::new(RuntimeTelemetry::default())),
            started_at: None,
            shutdown_tx: None,
            command_tx: None,
            task_handle: None,
            last_error: None,
            discovery_error: None,
            approval_timeout: DEFAULT_APPROVAL_TIMEOUT,
            idle_connection_timeout: DEFAULT_APPROVAL_TIMEOUT + Duration::from_secs(15),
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
/// and authenticated connection approval.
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

    /// Starts the local libp2p node in Loopback mode (mDNS disabled).
    pub async fn start_with_identity<S: SecretStore>(
        &self,
        identity_service: &IdentityService<S>,
        listen_addr: &str,
    ) -> Result<NetworkNodeStatus, String> {
        self.start_with_mode(identity_service, listen_addr, ListenMode::Loopback, false)
            .await
    }

    /// Explicitly enables Local Network mode (`/ip4/0.0.0.0/tcp/0`) with mDNS discovery.
    pub async fn start_local_network_discovery<S: SecretStore>(
        &self,
        identity_service: &IdentityService<S>,
    ) -> Result<NetworkNodeStatus, String> {
        self.start_with_mode(
            identity_service,
            DEFAULT_LAN_LISTEN_ADDR,
            ListenMode::LocalNetwork,
            true,
        )
        .await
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
        let approval_timeout = guard.approval_timeout;
        let idle_timeout = guard.idle_connection_timeout;

        let behaviour = ShadowBehaviour::new(keypair.public(), enable_mdns, approval_timeout)
            .map_err(|err| {
                let net_err = NetworkError::SwarmInitFailed(err);
                guard.state = NodeLifecycleState::Error;
                if enable_mdns {
                    guard.discovery_state = DiscoveryState::Error;
                    guard.discovery_error = Some(net_err.to_string());
                }
                guard.last_error = Some(net_err.to_string());
                net_err.to_string()
            })?;

        let parsed_addr: Multiaddr = listen_addr.parse().map_err(|err| {
            let net_err = NetworkError::InvalidListenAddress(format!("{err}"));
            guard.state = NodeLifecycleState::Error;
            guard.listen_mode = None;
            guard.last_error = Some(net_err.to_string());
            net_err.to_string()
        })?;

        let mut swarm = match SwarmBuilder::with_existing_identity(keypair)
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
            })?
            .with_behaviour(|_| behaviour)
        {
            Ok(builder) => builder
                .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(idle_timeout))
                .build(),
            Err(infallible) => match infallible {},
        };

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
        let task_telemetry = Arc::clone(&telemetry);
        let task_peer_id = local_peer_id.clone();

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let (command_tx, mut command_rx) = mpsc::channel::<SwarmCommand>(32);
        let (ready_tx, ready_rx) = oneshot::channel::<Result<String, String>>();

        let task_handle = tokio::spawn(async move {
            run_swarm_loop(
                swarm,
                task_peer_id,
                task_telemetry,
                approval_timeout,
                ready_tx,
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

    /// Initiates an authenticated Noise dial and waits for the remote user's Accept/Reject.
    pub async fn connect_to_peer(&self, peer_id_str: &str) -> Result<NetworkNodeStatus, String> {
        let target_peer = PeerId::from_str(peer_id_str)
            .map_err(|e| NetworkError::InvalidPeerId(e.to_string()).to_string())?;

        let (command_tx, telemetry, addresses, wait_timeout) = {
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

            let addresses = {
                let mut t = guard
                    .telemetry
                    .lock()
                    .map_err(|_| "Telemetry lock poisoned.".to_string())?;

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

                let discovered = t.discovered_peers.get(peer_id_str).ok_or_else(|| {
                    NetworkError::PeerNotDiscovered(peer_id_str.to_string()).to_string()
                })?;

                let parsed_addrs: Vec<Multiaddr> = discovered
                    .addresses
                    .iter()
                    .filter_map(|raw| raw.parse::<Multiaddr>().ok())
                    .collect();

                if parsed_addrs.is_empty() {
                    return Err(
                        NetworkError::PeerNotDiscovered(peer_id_str.to_string()).to_string()
                    );
                }

                t.mark_connecting(
                    peer_id_str,
                    Some(parsed_addrs[0].to_string()),
                    current_epoch_ms(),
                );
                parsed_addrs
            };

            (
                command_tx,
                Arc::clone(&guard.telemetry),
                addresses,
                DIAL_TIMEOUT + guard.approval_timeout + Duration::from_secs(5),
            )
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(SwarmCommand::DialPeer {
                peer_id: target_peer,
                addresses,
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

    #[allow(dead_code)]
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

    pub async fn stop(&self) -> NetworkNodeStatus {
        let mut guard = self.inner.lock().await;
        if let Some(peer) = &guard.local_peer_id {
            if let Ok(mut t) = guard.telemetry.lock() {
                t.push_lifecycle_log(ConnectionLifecycleLog {
                    timestamp_ms: current_epoch_ms(),
                    local_peer_id: peer.clone(),
                    remote_peer_id: None,
                    connection_id: None,
                    event_type: "SwarmShutdown".to_string(),
                    connection_state: "Stopped".to_string(),
                    request_id: None,
                    approval_deadline_ms: None,
                    reason: Some("User stopped local libp2p node.".to_string()),
                    initiator: Some("local".to_string()),
                });
            }
        }
        cleanup_handles(&mut guard).await;
        guard.state = NodeLifecycleState::Stopped;
        guard.listen_mode = None;
        guard.discovery_state = DiscoveryState::Inactive;
        guard.discovery_error = None;
        guard.started_at = None;
        if let Ok(mut telemetry) = guard.telemetry.lock() {
            telemetry.listening_addresses.clear();
            telemetry.discovered_peers.clear();
            telemetry.active_connections.clear();
            telemetry.unapproved_connections.clear();
            telemetry.pending_requests.clear();
            telemetry.connection_states.clear();
            telemetry.discovery_error = None;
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
        if let Ok(mut t) = guard.telemetry.lock() {
            t.record_discovered_peers(vec![(peer_id, addr)], local.as_deref(), current_epoch_ms());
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

async fn run_swarm_loop(
    mut swarm: Swarm<ShadowBehaviour>,
    local_peer_id: String,
    telemetry: Arc<StdMutex<RuntimeTelemetry>>,
    approval_timeout: Duration,
    ready_tx: oneshot::Sender<Result<String, String>>,
    shutdown_rx: &mut oneshot::Receiver<()>,
    command_rx: &mut mpsc::Receiver<SwarmCommand>,
) {
    let mut ready_sender = Some(ready_tx);
    let mut pending_dials: HashMap<PeerId, oneshot::Sender<Result<(), String>>> = HashMap::new();
    let mut pending_outbound_approvals: HashMap<OutboundRequestId, PendingOutboundApproval> =
        HashMap::new();
    let mut pending_inbound_approvals: HashMap<String, PendingInboundChannel> = HashMap::new();
    let mut pending_closes: Vec<(ConnectionId, Instant)> = Vec::new();
    let mut locally_closed_connections: HashSet<ConnectionId> = HashSet::new();
    let mut locally_disconnected_peers: HashSet<PeerId> = HashSet::new();
    let mut next_request_seq: u64 = 1;
    let mut sweep_interval = tokio::time::interval(Duration::from_millis(100));

    loop {
        tokio::select! {
            _ = &mut *shutdown_rx => {
                for (_, tx) in pending_dials.drain() {
                    let _ = tx.send(Err("Node stopped during connection attempt.".to_string()));
                }
                for (_, pending) in pending_outbound_approvals.drain() {
                    let _ = pending.reply.send(Err("Node stopped during approval.".to_string()));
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
            }
            Some(cmd) = command_rx.recv() => {
                match cmd {
                    SwarmCommand::DialPeer { peer_id, addresses, reply } => {
                        if swarm.is_connected(&peer_id) {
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

                        if let Ok(mut t) = telemetry.lock() {
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: current_epoch_ms(),
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_id.to_string()),
                                connection_id: None,
                                event_type: "DialInitiated".to_string(),
                                connection_state: "Connecting".to_string(),
                                request_id: None,
                                approval_deadline_ms: None,
                                reason: addresses.first().map(|a| format!("Dialing {a}")),
                                initiator: Some("local".to_string()),
                            });
                        }

                        let dial_opts = DialOpts::peer_id(peer_id)
                            .addresses(addresses)
                            .condition(PeerCondition::Disconnected)
                            .allocate_new_port()
                            .build();

                        match swarm.dial(dial_opts) {
                            Ok(()) => {
                                pending_dials.insert(peer_id, reply);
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

                        // Enable keepalive BEFORE recording active connection so Swarm cancels any idle timer.
                        swarm.behaviour_mut().keepalive.set_approved(pending.peer_id, true);

                        let now_ms = current_epoch_ms();
                        let peer_str = pending.peer_id.to_string();
                        let conn_str = pending.connection_id.to_string();
                        if let Ok(mut t) = telemetry.lock() {
                            t.pending_requests.remove(&request_id);
                            t.record_approved_connection(
                                &peer_str,
                                &conn_str,
                                pending.remote_address,
                                now_ms,
                            );
                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                timestamp_ms: now_ms,
                                local_peer_id: local_peer_id.clone(),
                                remote_peer_id: Some(peer_str),
                                connection_id: Some(conn_str),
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
                                event_type: "ApprovalRejected".to_string(),
                                connection_state: "Rejected".to_string(),
                                request_id: Some(request_id),
                                approval_deadline_ms: Some(pending.expires_at_ms),
                                reason: Some("Approval response sent: Rejected".to_string()),
                                initiator: Some("local".to_string()),
                            });
                        }

                        pending_closes.push((pending.connection_id, Instant::now() + Duration::from_millis(60)));
                        let _ = reply.send(Ok(()));
                    }
                    SwarmCommand::DisconnectPeer { peer_id, reply } => {
                        swarm.behaviour_mut().keepalive.set_approved(peer_id, false);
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
                }
            }
            event = swarm.select_next_some() => {
                match event {
                    SwarmEvent::NewListenAddr { address, .. } => {
                        let addr_str = address.to_string();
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
                    SwarmEvent::ExpiredListenAddr { address, .. } => {
                        let addr_str = address.to_string();
                        if let Ok(mut t) = telemetry.lock() {
                            t.listening_addresses.retain(|a| a != &addr_str);
                        }
                    }
                    SwarmEvent::ListenerError { error, .. } => {
                        let err_msg = error.to_string();
                        if let Ok(mut t) = telemetry.lock() {
                            t.last_error = Some(err_msg.clone());
                        }
                        if let Some(tx) = ready_sender.take() {
                            let _ = tx.send(Err(err_msg));
                        }
                    }
                    SwarmEvent::ListenerClosed { reason, .. } => {
                        if let Err(err) = reason {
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
                        let remote_addr = endpoint.get_remote_address().to_string();
                        let peer_str = peer_id.to_string();
                        let conn_str = connection_id.to_string();
                        let now_ms = current_epoch_ms();

                        match endpoint {
                            ConnectedPoint::Dialer { .. } => {
                                if let Some(reply) = pending_dials.remove(&peer_id) {
                                    if let Err(err) = verify_expected_peer_id(&peer_id, &peer_id) {
                                        let _ = reply.send(Err(err));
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
                                            event_type: "NoiseAuthenticatedOutbound".to_string(),
                                            connection_state: "PendingApproval".to_string(),
                                            request_id: None,
                                            approval_deadline_ms: None,
                                            reason: Some("Noise completed; approval request sent".to_string()),
                                            initiator: Some("local".to_string()),
                                        });
                                    }

                                    pending_outbound_approvals.insert(
                                        req_id,
                                        PendingOutboundApproval {
                                            peer_id,
                                            connection_id,
                                            remote_address: remote_addr,
                                            reply,
                                        },
                                    );
                                }
                            }
                            ConnectedPoint::Listener { .. } => {
                                if let Ok(mut t) = telemetry.lock() {
                                    if t.active_connections.contains_key(&peer_str) {
                                        swarm.behaviour_mut().keepalive.set_approved(peer_id, true);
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

                        let was_local = locally_closed_connections.remove(&connection_id)
                            || (num_established == 0 && locally_disconnected_peers.remove(&peer_id));

                        if num_established == 0 {
                            swarm.behaviour_mut().keepalive.set_approved(peer_id, false);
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
                    SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                        let msg = format_dial_error(&error, peer_id.as_ref());
                        let now_ms = current_epoch_ms();
                        if let Some(pid) = peer_id {
                            if let Ok(mut t) = telemetry.lock() {
                                t.record_connection_failed(&pid.to_string(), msg.clone(), now_ms);
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: now_ms,
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(pid.to_string()),
                                    connection_id: None,
                                    event_type: "DialFailure".to_string(),
                                    connection_state: "Failed".to_string(),
                                    request_id: None,
                                    approval_deadline_ms: None,
                                    reason: Some(msg.clone()),
                                    initiator: Some("local".to_string()),
                                });
                            }
                            if let Some(tx) = pending_dials.remove(&pid) {
                                let _ = tx.send(Err(msg));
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
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_approved_connection(
                                                &peer_str,
                                                &conn_str,
                                                pending.remote_address,
                                                now_ms,
                                            );
                                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                                timestamp_ms: now_ms,
                                                local_peer_id: local_peer_id.clone(),
                                                remote_peer_id: Some(peer_str),
                                                connection_id: Some(conn_str),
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
                                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                                timestamp_ms: now_ms,
                                                local_peer_id: local_peer_id.clone(),
                                                remote_peer_id: Some(peer_str),
                                                connection_id: Some(conn_str),
                                                event_type: "ApprovalResponseReceived".to_string(),
                                                connection_state: "Rejected".to_string(),
                                                request_id: None,
                                                approval_deadline_ms: None,
                                                reason: Some(reason.clone()),
                                                initiator: Some("remote".to_string()),
                                            });
                                        }
                                        locally_closed_connections.insert(pending.connection_id);
                                        let _ = swarm.close_connection(pending.connection_id);
                                        let _ = pending.reply.send(Err(reason));
                                    }
                                    ApprovalResponse::TimedOut => {
                                        let msg = "Approval request expired on remote peer.".to_string();
                                        if let Ok(mut t) = telemetry.lock() {
                                            t.record_connection_failed(&peer_str, msg.clone(), now_ms);
                                            t.push_lifecycle_log(ConnectionLifecycleLog {
                                                timestamp_ms: now_ms,
                                                local_peer_id: local_peer_id.clone(),
                                                remote_peer_id: Some(peer_str),
                                                connection_id: Some(conn_str),
                                                event_type: "ApprovalResponseReceived".to_string(),
                                                connection_state: "Failed".to_string(),
                                                request_id: None,
                                                approval_deadline_ms: None,
                                                reason: Some(msg.clone()),
                                                initiator: Some("remote".to_string()),
                                            });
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
                            let now_ms = current_epoch_ms();
                            if let Ok(mut t) = telemetry.lock() {
                                t.record_connection_failed(
                                    &pending.peer_id.to_string(),
                                    msg.clone(),
                                    now_ms,
                                );
                                t.push_lifecycle_log(ConnectionLifecycleLog {
                                    timestamp_ms: now_ms,
                                    local_peer_id: local_peer_id.clone(),
                                    remote_peer_id: Some(pending.peer_id.to_string()),
                                    connection_id: Some(pending.connection_id.to_string()),
                                    event_type: "ApprovalOutboundFailure".to_string(),
                                    connection_state: "Failed".to_string(),
                                    request_id: None,
                                    approval_deadline_ms: None,
                                    reason: Some(msg.clone()),
                                    initiator: Some("system".to_string()),
                                });
                            }
                            locally_closed_connections.insert(pending.connection_id);
                            let _ = swarm.close_connection(pending.connection_id);
                            let _ = pending.reply.send(Err(msg));
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Mdns(mdns::Event::Discovered(list))) => {
                        let now_ms = current_epoch_ms();
                        if let Ok(mut t) = telemetry.lock() {
                            t.record_discovered_peers(list, Some(&local_peer_id), now_ms);
                            t.discovery_error = None;
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Mdns(mdns::Event::Expired(list))) => {
                        if let Ok(mut t) = telemetry.lock() {
                            t.expire_discovered_peers(list);
                        }
                    }
                    SwarmEvent::Behaviour(ShadowBehaviourEvent::Identify(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::Ping(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::Approval(_))
                    | SwarmEvent::Behaviour(ShadowBehaviourEvent::Keepalive(_))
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

    let is_running = guard.state == NodeLifecycleState::Running;
    let is_listening = is_running && !listening_addresses.is_empty();
    let uptime_seconds = if is_running {
        guard.started_at.map(|t| t.elapsed().as_secs())
    } else {
        None
    };

    NetworkNodeStatus {
        state: guard.state,
        listen_mode: guard.listen_mode,
        local_peer_id: guard.local_peer_id.clone(),
        listening_addresses,
        is_listening,
        discovery_state: guard.discovery_state,
        discovery_error: guard.discovery_error.clone().or(telemetry_disc_err),
        discovered_peers,
        connected_peers,
        connected_peer_details,
        peer_connection_states,
        pending_connection_requests,
        recent_lifecycle_events,
        transport: "TCP".to_string(),
        security: "Noise".to_string(),
        multiplexer: "Yamux".to_string(),
        identify_status: if is_running { "Active" } else { "Inactive" }.to_string(),
        ping_status: if is_running { "Active" } else { "Inactive" }.to_string(),
        uptime_seconds,
        last_error: guard.last_error.clone().or(telemetry_err),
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
        for _ in 0..40 {
            let snap = node.pending_requests_snapshot().await;
            if let Some(req) = snap.pending_requests.first() {
                return req.request_id.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("timed out waiting for incoming approval request");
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

        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_b, addr_b).await;

        let connect_task = {
            let node_a = node_a.clone();
            let peer_b_str = peer_b_str.clone();
            tokio::spawn(async move { node_a.connect_to_peer(&peer_b_str).await })
        };

        let req_id = wait_for_pending_request(&node_b).await;
        node_b.accept_connection_request(&req_id).await.unwrap();

        let res = connect_task.await.unwrap();
        assert!(
            res.is_ok(),
            "dial on wildcard listener must succeed: {res:?}"
        );

        node_a.stop().await;
        node_b.stop().await;
    }

    #[tokio::test]
    async fn approval_request_remains_pending_through_polling_and_full_lifetime() {
        let (id_a, _) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        // Configure a 1.2s approval timeout and 1.5s idle timeout to test deterministically
        let node_a =
            NetworkManager::with_timeouts(Duration::from_millis(1200), Duration::from_millis(1500));
        let node_b =
            NetworkManager::with_timeouts(Duration::from_millis(1200), Duration::from_millis(1500));

        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_b, addr_b).await;

        let connect_task = {
            let node_a = node_a.clone();
            let peer_b_str = peer_b_str.clone();
            tokio::spawn(async move { node_a.connect_to_peer(&peer_b_str).await })
        };

        let req_id = wait_for_pending_request(&node_b).await;

        // Simulate 800ms of frequent frontend status/pending polling: request must NOT disappear!
        for _ in 0..8 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let snap = node_b.pending_requests_snapshot().await;
            assert_eq!(snap.pending_requests.len(), 1);
            assert_eq!(snap.pending_requests[0].request_id, req_id);
        }

        // Accepting at ~850ms (before 1200ms deadline) must still succeed!
        node_b.accept_connection_request(&req_id).await.unwrap();
        assert!(connect_task.await.unwrap().is_ok());

        node_a.stop().await;
        node_b.stop().await;
    }

    #[tokio::test]
    async fn accepted_connection_remains_alive_past_idle_and_approval_timeouts() {
        let (id_a, peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        // Short 250ms idle timeout and 350ms approval timeout: without ApprovedKeepAliveBehaviour,
        // Swarm would drop the accepted connection after 250ms!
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

        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_b, addr_b).await;

        let connect_task = {
            let node_a = node_a.clone();
            let peer_b_str = peer_b_str.clone();
            tokio::spawn(async move { node_a.connect_to_peer(&peer_b_str).await })
        };

        let req_id = wait_for_pending_request(&node_b).await;
        node_b.accept_connection_request(&req_id).await.unwrap();
        connect_task.await.unwrap().unwrap();

        // Sleep 1000ms (4x the 250ms idle timeout and ~3x the approval timeout!)
        tokio::time::sleep(Duration::from_millis(1000)).await;

        let status_a_later = node_a.status().await;
        let status_b_later = node_b.status().await;
        assert_eq!(status_a_later.connected_peers, 1);
        assert_eq!(status_b_later.connected_peers, 1);
        assert!(node_a.ensure_peer_approved(&peer_b_str).await.is_ok());
        assert!(node_b.ensure_peer_approved(&peer_a_str).await.is_ok());

        // Real disconnect must update BOTH peers and require fresh approval afterwards
        node_a.disconnect_from_peer(&peer_b_str).await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;

        assert_eq!(node_a.status().await.connected_peers, 0);
        assert_eq!(node_b.status().await.connected_peers, 0);
        assert!(node_a.ensure_peer_approved(&peer_b_str).await.is_err());
        assert!(node_b.ensure_peer_approved(&peer_a_str).await.is_err());

        node_a.stop().await;
        node_b.stop().await;
    }

    #[tokio::test]
    async fn incoming_request_requires_approval_before_becoming_connected() {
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

        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_b, addr_b).await;

        assert!(node_a.ensure_peer_approved(&peer_b_str).await.is_err());

        let connect_task = {
            let node_a = node_a.clone();
            let peer_b_str = peer_b_str.clone();
            tokio::spawn(async move { node_a.connect_to_peer(&peer_b_str).await })
        };

        let req_id = wait_for_pending_request(&node_b).await;

        assert_eq!(node_b.status().await.connected_peers, 0);
        assert!(node_b.ensure_peer_approved(&peer_a_str).await.is_err());

        let status_b_accepted = node_b.accept_connection_request(&req_id).await.unwrap();
        assert_eq!(status_b_accepted.connected_peers, 1);
        assert!(node_b.ensure_peer_approved(&peer_a_str).await.is_ok());

        let status_a_connected = connect_task.await.unwrap().unwrap();
        assert_eq!(status_a_connected.connected_peers, 1);
        assert!(node_a.ensure_peer_approved(&peer_b_str).await.is_ok());

        let dup_err = node_a.connect_to_peer(&peer_b_str).await.unwrap_err();
        assert!(dup_err.contains("already connected"));

        let disconnected = node_a.disconnect_from_peer(&peer_b_str).await.unwrap();
        assert_eq!(disconnected.connected_peers, 0);

        assert!(node_a.has_active_task().await);
        node_a.stop().await;
        assert!(!node_a.has_active_task().await);
        node_b.stop().await;
    }

    #[tokio::test]
    async fn rejecting_incoming_request_closes_connection_and_notifies_dialer() {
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

        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_b, addr_b).await;

        let connect_task = {
            let node_a = node_a.clone();
            let peer_b_str = peer_b_str.clone();
            tokio::spawn(async move { node_a.connect_to_peer(&peer_b_str).await })
        };

        let req_id = wait_for_pending_request(&node_b).await;
        let status_b_rej = node_b.reject_connection_request(&req_id).await.unwrap();
        assert_eq!(status_b_rej.connected_peers, 0);
        assert!(status_b_rej.pending_connection_requests.is_empty());

        let err = connect_task.await.unwrap().unwrap_err();
        assert!(err.contains("rejected"));
        assert_eq!(node_a.status().await.connected_peers, 0);
        assert!(node_b.ensure_peer_approved(&peer_a_str).await.is_err());

        node_a.stop().await;
        node_b.stop().await;
    }

    #[tokio::test]
    async fn approval_timeout_expires_pending_request_and_closes_connection() {
        let (id_a, _) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a =
            NetworkManager::with_timeouts(Duration::from_millis(250), Duration::from_millis(1000));
        let node_b =
            NetworkManager::with_timeouts(Duration::from_millis(250), Duration::from_millis(1000));

        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .unwrap();

        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_b, addr_b).await;

        let err = node_a.connect_to_peer(&peer_b_str).await.unwrap_err();
        assert!(err.contains("expired") || err.contains("timed out") || err.contains("closed"));

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            node_b
                .pending_requests_snapshot()
                .await
                .pending_requests
                .is_empty()
        );
        assert_eq!(node_b.status().await.connected_peers, 0);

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
        assert!(
            node_b
                .pending_requests_snapshot()
                .await
                .pending_requests
                .is_empty()
        );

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

        let self_err = manager.connect_to_peer(&local_peer_id).await.unwrap_err();
        assert!(self_err.contains("Cannot connect to the local node itself"));

        let missing_err = manager
            .accept_connection_request("req-999")
            .await
            .unwrap_err();
        assert!(missing_err.contains("not found"));

        manager.stop().await;
    }

    #[tokio::test]
    async fn disconnect_before_approval_clears_pending_request_and_logs_reason() {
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

        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();
        node_a.inject_discovered_peer_for_test(peer_b, addr_b).await;

        let connect_task = {
            let node_a = node_a.clone();
            let peer_b_str = peer_b_str.clone();
            tokio::spawn(async move { node_a.connect_to_peer(&peer_b_str).await })
        };

        let _req_id = wait_for_pending_request(&node_b).await;

        // Node A abruptly stops before Node B accepts or rejects.
        node_a.stop().await;
        let _ = connect_task.await;

        // Node B must clear the pending request and record the closure reason.
        for _ in 0..20 {
            if node_b
                .pending_requests_snapshot()
                .await
                .pending_requests
                .is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            node_b
                .pending_requests_snapshot()
                .await
                .pending_requests
                .is_empty()
        );
        let status_b_after = node_b.status().await;
        assert_eq!(status_b_after.connected_peers, 0);
        assert!(
            status_b_after
                .recent_lifecycle_events
                .iter()
                .any(|ev| ev.event_type == "ConnectionClosed"
                    && ev.remote_peer_id.as_deref() == Some(peer_a_str.as_str()))
        );

        node_b.stop().await;
    }

    #[tokio::test]
    async fn default_timeouts_exceed_10s_request_and_idle_thresholds() {
        let manager = NetworkManager::new();
        let guard = manager.inner.lock().await;
        assert_eq!(guard.approval_timeout, Duration::from_secs(30));
        assert!(guard.idle_connection_timeout > guard.approval_timeout);
    }
}
