use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use libp2p::{
    Multiaddr, PeerId, SwarmBuilder, noise,
    swarm::dial_opts::{DialOpts, PeerCondition},
    tcp, yamux,
};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::identity::manager::IdentityService;
use crate::identity::storage::SecretStore;

use super::behaviour::ShadowBehaviour;
use super::error::NetworkError;
use super::events::{RuntimeTelemetry, current_epoch_ms, handle_swarm_event};
use super::state::{
    ConnectedPeersSnapshot, DiscoveredPeersSnapshot, DiscoveryState, ListenMode, NetworkNodeStatus,
    NodeLifecycleState, PeerConnectionState,
};

pub const DEFAULT_LOOPBACK_LISTEN_ADDR: &str = "/ip4/127.0.0.1/tcp/0";
pub const DEFAULT_LAN_LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

enum SwarmCommand {
    DialPeer {
        peer_id: PeerId,
        addresses: Vec<Multiaddr>,
        reply: oneshot::Sender<Result<(), String>>,
    },
    DisconnectPeer {
        peer_id: PeerId,
        reply: oneshot::Sender<Result<(), String>>,
    },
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

/// Manages the lifecycle of the local libp2p Swarm node, mDNS discovery, and peer connections.
#[derive(Clone, Default)]
pub struct NetworkManager {
    inner: Arc<Mutex<NetworkInner>>,
}

impl NetworkManager {
    pub fn new() -> Self {
        Self::default()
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
    /// If the node is currently running in Loopback mode, replaces it cleanly without
    /// creating duplicate Swarm instances.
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

        // Clean up any existing Swarm (e.g., switching from Loopback to LocalNetwork) before starting.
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
        let behaviour = ShadowBehaviour::new(keypair.public(), enable_mdns).map_err(|err| {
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
            Ok(builder) => builder.build(),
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
            let mut ready_sender = Some(ready_tx);
            let mut pending_dials: HashMap<PeerId, oneshot::Sender<Result<(), String>>> =
                HashMap::new();

            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => {
                        for (_, tx) in pending_dials.drain() {
                            let _ = tx.send(Err("Node stopped during connection attempt.".to_string()));
                        }
                        break;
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
                                if pending_dials.contains_key(&peer_id) {
                                    let _ = reply.send(Err(
                                        NetworkError::DuplicateConnection("Connection attempt already in progress.".to_string()).to_string()
                                    ));
                                    continue;
                                }

                                let dial_opts = DialOpts::peer_id(peer_id)
                                    .addresses(addresses)
                                    .condition(PeerCondition::Disconnected)
                                    .build();

                                match swarm.dial(dial_opts) {
                                    Ok(()) => {
                                        pending_dials.insert(peer_id, reply);
                                    }
                                    Err(err) => {
                                        let msg = super::events::format_dial_error(&err, Some(&peer_id));
                                        if let Ok(mut t) = task_telemetry.lock() {
                                            t.record_connection_failed(&peer_id.to_string(), msg.clone(), current_epoch_ms());
                                        }
                                        let _ = reply.send(Err(msg));
                                    }
                                }
                            }
                            SwarmCommand::DisconnectPeer { peer_id, reply } => {
                                if !swarm.is_connected(&peer_id) {
                                    let _ = reply.send(Err("Peer is not currently connected.".to_string()));
                                    continue;
                                }
                                match swarm.disconnect_peer_id(peer_id) {
                                    Ok(()) => {
                                        let _ = reply.send(Ok(()));
                                    }
                                    Err(()) => {
                                        let _ = reply.send(Err("Failed to disconnect peer.".to_string()));
                                    }
                                }
                            }
                        }
                    }
                    event = swarm.select_next_some() => {
                        handle_swarm_event(
                            event,
                            &task_peer_id,
                            &task_telemetry,
                            &mut ready_sender,
                            &mut pending_dials,
                        );
                    }
                }
            }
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

    /// Initiates an authenticated Noise connection to a discovered peer using its
    /// backend-tracked discovered LAN multiaddresses.
    pub async fn connect_to_peer(&self, peer_id_str: &str) -> Result<NetworkNodeStatus, String> {
        let target_peer = PeerId::from_str(peer_id_str)
            .map_err(|e| NetworkError::InvalidPeerId(e.to_string()).to_string())?;

        let (command_tx, telemetry, addresses) = {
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
                if t.connection_states
                    .get(peer_id_str)
                    .is_some_and(|s| s.state == PeerConnectionState::Connecting)
                {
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

            (command_tx, Arc::clone(&guard.telemetry), addresses)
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

        match tokio::time::timeout(DIAL_TIMEOUT, reply_rx).await {
            Ok(Ok(Ok(()))) => Ok(self.status().await),
            Ok(Ok(Err(err_msg))) => {
                if let Ok(mut t) = telemetry.lock() {
                    t.record_connection_failed(peer_id_str, err_msg.clone(), current_epoch_ms());
                }
                Err(err_msg)
            }
            Ok(Err(_)) | Err(_) => {
                let timeout_msg = "Timed out waiting for Noise handshake with peer.".to_string();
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

    /// Disconnects an active peer connection cleanly.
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
                // Allow the Swarm loop a brief tick to process ConnectionClosed if immediate.
                tokio::time::sleep(Duration::from_millis(25)).await;
                Ok(self.status().await)
            }
            Ok(Ok(Err(err_msg))) => Err(err_msg),
            Ok(Err(_)) | Err(_) => Err("Timed out waiting for peer disconnect.".to_string()),
        }
    }

    /// Gracefully stops the Swarm event loop and cleans up the background task.
    /// Clears listening addresses, discovered peers, and active connections. Idempotent.
    pub async fn stop(&self) -> NetworkNodeStatus {
        let mut guard = self.inner.lock().await;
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
            telemetry.connection_states.clear();
            telemetry.discovery_error = None;
        }
        build_status_snapshot(&guard)
    }

    /// Returns a snapshot of the current node lifecycle, listening, discovery, and connection state.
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

    /// Returns the currently discovered mDNS peers and discovery status.
    pub async fn discovered_peers_snapshot(&self) -> DiscoveredPeersSnapshot {
        let status = self.status().await;
        DiscoveredPeersSnapshot {
            local_peer_id: status.local_peer_id,
            discovery_state: status.discovery_state,
            discovered_peers: status.discovered_peers,
            discovery_error: status.discovery_error,
        }
    }

    /// Returns the currently connected peers and connection attempt states.
    pub async fn connected_peers_snapshot(&self) -> ConnectedPeersSnapshot {
        let status = self.status().await;
        ConnectedPeersSnapshot {
            local_peer_id: status.local_peer_id,
            connected_peers: status.connected_peer_details,
            connection_states: status.peer_connection_states,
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
    use std::net::TcpListener;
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

    #[tokio::test]
    async fn node_starts_with_existing_persistent_peer_id_and_binds_loopback_port() {
        let (identity_service, expected_peer_id) = create_test_identity();
        let manager = NetworkManager::new();

        let status = manager
            .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("node should start");

        assert_eq!(status.state, NodeLifecycleState::Running);
        assert_eq!(status.listen_mode, Some(ListenMode::Loopback));
        assert_eq!(status.discovery_state, DiscoveryState::Inactive);
        assert_eq!(
            status.local_peer_id.as_deref(),
            Some(expected_peer_id.as_str())
        );
        assert!(status.is_listening);
        assert!(!status.listening_addresses.is_empty());
        assert!(status.listening_addresses[0].starts_with("/ip4/127.0.0.1/tcp/"));
        assert!(!status.listening_addresses[0].ends_with("/tcp/0"));
        assert_eq!(status.transport, "TCP");
        assert_eq!(status.security, "Noise");
        assert_eq!(status.multiplexer, "Yamux");
        assert_eq!(status.identify_status, "Active");
        assert_eq!(status.ping_status, "Active");
        assert_eq!(status.connected_peers, 0);

        manager.stop().await;
    }

    #[tokio::test]
    async fn local_network_discovery_starts_on_lan_and_stops_cleanly() {
        let (identity_service, expected_peer_id) = create_test_identity();
        let manager = NetworkManager::new();

        let status = manager
            .start_local_network_discovery(&identity_service)
            .await
            .expect("local network discovery should start");

        assert_eq!(status.state, NodeLifecycleState::Running);
        assert_eq!(status.listen_mode, Some(ListenMode::LocalNetwork));
        assert_eq!(status.discovery_state, DiscoveryState::Active);
        assert_eq!(
            status.local_peer_id.as_deref(),
            Some(expected_peer_id.as_str())
        );
        assert!(status.is_listening);
        assert!(!status.listening_addresses.is_empty());
        assert!(
            status
                .listening_addresses
                .iter()
                .all(|a| !a.ends_with("/tcp/0"))
        );

        let stopped = manager.stop().await;
        assert_eq!(stopped.state, NodeLifecycleState::Stopped);
        assert_eq!(stopped.listen_mode, None);
        assert_eq!(stopped.discovery_state, DiscoveryState::Inactive);
        assert!(stopped.discovered_peers.is_empty());
        assert!(!manager.has_active_task().await);
    }

    #[tokio::test]
    async fn repeated_local_network_discovery_start_is_idempotent() {
        let (identity_service, _) = create_test_identity();
        let manager = NetworkManager::new();

        let first = manager
            .start_local_network_discovery(&identity_service)
            .await
            .expect("first discovery start succeeds");
        let second = manager
            .start_local_network_discovery(&identity_service)
            .await
            .expect("second discovery start is idempotent");

        assert_eq!(first.local_peer_id, second.local_peer_id);
        assert_eq!(first.listening_addresses, second.listening_addresses);
        assert!(manager.has_active_task().await);

        manager.stop().await;
    }

    #[tokio::test]
    async fn switching_from_loopback_to_local_network_discovery_replaces_swarm_cleanly() {
        let (identity_service, expected_peer_id) = create_test_identity();
        let manager = NetworkManager::new();

        let loopback = manager
            .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("loopback start");
        assert_eq!(loopback.listen_mode, Some(ListenMode::Loopback));
        assert_eq!(loopback.discovery_state, DiscoveryState::Inactive);

        let lan = manager
            .start_local_network_discovery(&identity_service)
            .await
            .expect("upgrade to local network discovery");
        assert_eq!(lan.listen_mode, Some(ListenMode::LocalNetwork));
        assert_eq!(lan.discovery_state, DiscoveryState::Active);
        assert_eq!(
            lan.local_peer_id.as_deref(),
            Some(expected_peer_id.as_str())
        );
        assert!(manager.has_active_task().await);

        manager.stop().await;
    }

    #[tokio::test]
    async fn repeated_start_does_not_create_duplicate_node() {
        let (identity_service, _) = create_test_identity();
        let manager = NetworkManager::new();

        let first = manager
            .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("first start succeeds");
        let second = manager
            .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("second start is idempotent");

        assert_eq!(first.local_peer_id, second.local_peer_id);
        assert_eq!(first.listening_addresses, second.listening_addresses);
        assert!(manager.has_active_task().await);

        manager.stop().await;
    }

    #[tokio::test]
    async fn node_stops_cleanly_and_cleans_up_task() {
        let (identity_service, _) = create_test_identity();
        let manager = NetworkManager::new();

        manager
            .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("start succeeds");
        assert!(manager.has_active_task().await);

        let stopped = manager.stop().await;
        assert_eq!(stopped.state, NodeLifecycleState::Stopped);
        assert!(!stopped.is_listening);
        assert!(stopped.listening_addresses.is_empty());
        assert_eq!(stopped.identify_status, "Inactive");
        assert_eq!(stopped.ping_status, "Inactive");
        assert!(!manager.has_active_task().await);
    }

    #[tokio::test]
    async fn repeated_stop_is_safe_and_idempotent() {
        let manager = NetworkManager::new();
        let first = manager.stop().await;
        let second = manager.stop().await;

        assert_eq!(first.state, NodeLifecycleState::Stopped);
        assert_eq!(second.state, NodeLifecycleState::Stopped);
        assert!(!manager.has_active_task().await);
    }

    #[tokio::test]
    async fn start_fails_cleanly_when_no_identity_exists() {
        let store = TestSecretStore::new();
        let identity_service = IdentityService::new(store);
        let manager = NetworkManager::new();

        let err = manager
            .start_local_network_discovery(&identity_service)
            .await
            .expect_err("must fail without identity");
        assert!(err.contains("No local identity found"));

        let status = manager.status().await;
        assert_eq!(status.state, NodeLifecycleState::Error);
        assert_eq!(status.discovery_state, DiscoveryState::Error);
        assert!(!manager.has_active_task().await);
    }

    #[tokio::test]
    async fn bind_failure_on_invalid_multiaddr_is_handled_safely() {
        let (identity_service, _) = create_test_identity();
        let manager = NetworkManager::new();

        let err = manager
            .start_with_identity(&identity_service, "not-a-valid-multiaddr")
            .await
            .expect_err("invalid multiaddr must fail");
        assert!(err.contains("Invalid listen multiaddr"));
        assert!(!manager.has_active_task().await);
    }

    #[tokio::test]
    async fn bind_failure_on_occupied_port_is_handled_safely() {
        let (identity_service, _) = create_test_identity();
        let manager = NetworkManager::new();

        let occupied = TcpListener::bind("127.0.0.1:0").expect("bind test port");
        let port = occupied.local_addr().unwrap().port();
        let occupied_multiaddr = format!("/ip4/127.0.0.1/tcp/{port}");

        let err = manager
            .start_with_identity(&identity_service, &occupied_multiaddr)
            .await
            .expect_err("occupied port must fail cleanly");
        assert!(err.contains("Failed to bind listener"));
        assert!(!manager.has_active_task().await);

        let status = manager.status().await;
        assert_eq!(status.state, NodeLifecycleState::Error);
        assert!(status.last_error.is_some());

        drop(occupied);
    }

    #[tokio::test]
    async fn self_connection_is_rejected() {
        let (identity_service, local_peer_id) = create_test_identity();
        let manager = NetworkManager::new();
        manager
            .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("start succeeds");

        let err = manager
            .connect_to_peer(&local_peer_id)
            .await
            .expect_err("self-connection must be rejected");
        assert!(err.contains("Cannot connect to the local node itself"));

        manager.stop().await;
    }

    #[tokio::test]
    async fn connect_rejects_undiscovered_peer_and_failed_dial_sets_failed_state() {
        let (identity_service, _) = create_test_identity();
        let manager = NetworkManager::new();
        manager
            .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("start succeeds");

        let unknown_peer = PeerId::random();
        let err = manager
            .connect_to_peer(&unknown_peer.to_string())
            .await
            .expect_err("undiscovered peer must fail");
        assert!(err.contains("No discovered LAN address available"));

        // Inject an unreachable loopback port (bind & drop immediately)
        let closed_port = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let unreachable_addr: Multiaddr =
            format!("/ip4/127.0.0.1/tcp/{closed_port}").parse().unwrap();
        manager
            .inject_discovered_peer_for_test(unknown_peer, unreachable_addr)
            .await;

        let dial_err = manager
            .connect_to_peer(&unknown_peer.to_string())
            .await
            .expect_err("dial to closed port must fail");
        assert!(!dial_err.is_empty());

        let snapshot = manager.connected_peers_snapshot().await;
        assert!(snapshot.connected_peers.is_empty());
        assert_eq!(
            snapshot.connection_states[0].state,
            PeerConnectionState::Failed
        );

        manager.stop().await;
    }

    #[tokio::test]
    async fn two_real_nodes_authenticate_via_noise_prevent_duplicates_and_disconnect() {
        let (id_a, peer_a_str) = create_test_identity();
        let (id_b, peer_b_str) = create_test_identity();

        let node_a = NetworkManager::new();
        let node_b = NetworkManager::new();

        node_a
            .start_with_identity(&id_a, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("node A starts");
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("node B starts");

        let peer_b = PeerId::from_str(&peer_b_str).unwrap();
        let addr_b: Multiaddr = status_b.listening_addresses[0].parse().unwrap();

        // Inject B's real listening address as discovered on A
        node_a
            .inject_discovered_peer_for_test(peer_b, addr_b.clone())
            .await;

        // Connect A -> B via real TCP + Noise + Yamux
        let connected_status = node_a
            .connect_to_peer(&peer_b_str)
            .await
            .expect("authenticated connection should succeed");
        assert_eq!(connected_status.connected_peers, 1);
        assert_eq!(connected_status.connected_peer_details.len(), 1);
        assert_eq!(
            connected_status.connected_peer_details[0].peer_id,
            peer_b_str
        );
        assert_eq!(
            connected_status.connected_peer_details[0].state,
            PeerConnectionState::Connected
        );

        // Duplicate connection attempt must be prevented
        let dup_err = node_a
            .connect_to_peer(&peer_b_str)
            .await
            .expect_err("duplicate connection must be prevented");
        assert!(dup_err.contains("already connected"));

        // Node B's Swarm loop processes ConnectionEstablished asynchronously; poll briefly.
        let mut status_b_after = node_b.status().await;
        for _ in 0..20 {
            if status_b_after.connected_peers == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
            status_b_after = node_b.status().await;
        }
        assert_eq!(status_b_after.connected_peers, 1);
        assert_eq!(status_b_after.connected_peer_details[0].peer_id, peer_a_str);

        // Disconnect A -> B
        let disconnected_status = node_a
            .disconnect_from_peer(&peer_b_str)
            .await
            .expect("disconnect succeeds");
        assert_eq!(disconnected_status.connected_peers, 0);
        assert!(disconnected_status.connected_peer_details.is_empty());

        // Stopping node cleans up everything
        let stopped_a = node_a.stop().await;
        assert_eq!(stopped_a.connected_peers, 0);
        assert!(stopped_a.connected_peer_details.is_empty());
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
            .expect("node A starts");
        let status_b = node_b
            .start_with_identity(&id_b, DEFAULT_LOOPBACK_LISTEN_ADDR)
            .await
            .expect("node B starts");

        // Spoof a wrong Peer ID pointing to Node B's real listening address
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

        let snap = node_a.connected_peers_snapshot().await;
        assert!(snap.connected_peers.is_empty());

        node_a.stop().await;
        node_b.stop().await;
    }
}
