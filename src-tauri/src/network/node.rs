use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use libp2p::{noise, tcp, yamux, Multiaddr, SwarmBuilder};
use tokio::sync::{oneshot, Mutex};
use tokio::task::JoinHandle;

use crate::identity::manager::IdentityService;
use crate::identity::storage::SecretStore;

use super::behaviour::ShadowBehaviour;
use super::error::NetworkError;
use super::events::{handle_swarm_event, RuntimeTelemetry};
use super::state::{
    DiscoveredPeersSnapshot, DiscoveryState, ListenMode, NetworkNodeStatus, NodeLifecycleState,
};

pub const DEFAULT_LOOPBACK_LISTEN_ADDR: &str = "/ip4/127.0.0.1/tcp/0";
pub const DEFAULT_LAN_LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

struct NetworkInner {
    state: NodeLifecycleState,
    listen_mode: Option<ListenMode>,
    discovery_state: DiscoveryState,
    local_peer_id: Option<String>,
    telemetry: Arc<StdMutex<RuntimeTelemetry>>,
    started_at: Option<Instant>,
    shutdown_tx: Option<oneshot::Sender<()>>,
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

/// Manages the lifecycle of the local libp2p Swarm node and mDNS discovery.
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

        let keypair = identity_service
            .load_keypair_for_runtime()
            .map_err(|err| {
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
        let (ready_tx, ready_rx) = oneshot::channel::<Result<String, String>>();

        let task_handle = tokio::spawn(async move {
            let mut ready_sender = Some(ready_tx);
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => {
                        break;
                    }
                    event = swarm.select_next_some() => {
                        handle_swarm_event(event, &task_peer_id, &task_telemetry, &mut ready_sender);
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

    /// Gracefully stops the Swarm event loop and cleans up the background task.
    /// Clears listening addresses and discovered peers. Idempotent.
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
            telemetry.connected_peers = 0;
            telemetry.discovery_error = None;
        }
        build_status_snapshot(&guard)
    }

    /// Returns a snapshot of the current node lifecycle, listening, and discovery state.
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
                if guard.discovery_state == DiscoveryState::Active {
                    guard.discovery_state = DiscoveryState::Error;
                }
                if guard.last_error.is_none() {
                    guard.last_error =
                        Some("Networking task exited unexpectedly.".to_string());
                }
                guard.started_at = None;
            }
        }
        build_status_snapshot(&guard)
    }

    /// Returns the currently discovered peers and discovery status.
    pub async fn discovered_peers_snapshot(&self) -> DiscoveredPeersSnapshot {
        let status = self.status().await;
        DiscoveredPeersSnapshot {
            local_peer_id: status.local_peer_id,
            discovery_state: status.discovery_state,
            discovered_peers: status.discovered_peers,
            discovery_error: status.discovery_error,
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
    if let Some(tx) = guard.shutdown_tx.take() {
        let _ = tx.send(());
    }
    if let Some(handle) = guard.task_handle.take() {
        let abort_handle = handle.abort_handle();
        if tokio::time::timeout(SHUTDOWN_TIMEOUT, handle).await.is_err() {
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
        .map(|t| t.discovered_peers.values().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    let connected_peers = telemetry.as_ref().map(|t| t.connected_peers).unwrap_or(0);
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
        assert_eq!(status.local_peer_id.as_deref(), Some(expected_peer_id.as_str()));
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
        assert_eq!(status.local_peer_id.as_deref(), Some(expected_peer_id.as_str()));
        assert!(status.is_listening);
        assert!(!status.listening_addresses.is_empty());
        assert!(status.listening_addresses.iter().all(|a| !a.ends_with("/tcp/0")));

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
        assert_eq!(lan.local_peer_id.as_deref(), Some(expected_peer_id.as_str()));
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
        assert!(err.contains("Failed to bind loopback listener"));
        assert!(!manager.has_active_task().await);

        let status = manager.status().await;
        assert_eq!(status.state, NodeLifecycleState::Error);
        assert!(status.last_error.is_some());

        drop(occupied);
    }
}
