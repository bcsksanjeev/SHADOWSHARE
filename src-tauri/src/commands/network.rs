use tauri::State;

use crate::identity::manager::IdentityService;
use crate::identity::storage::default_secret_store;
use crate::network::node::{DEFAULT_LOOPBACK_LISTEN_ADDR, NetworkManager};
use crate::network::state::{
    ConnectedPeersSnapshot, DiscoveredPeersSnapshot, NetworkNodeStatus, PendingRequestsSnapshot,
};

/// Starts the local libp2p node on loopback (`/ip4/127.0.0.1/tcp/0`)
/// using the existing persistent Ed25519 identity from the OS secure keyring.
#[tauri::command]
pub async fn start_network_node(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    let identity_service = IdentityService::new(default_secret_store());
    network
        .start_with_identity(&identity_service, DEFAULT_LOOPBACK_LISTEN_ADDR)
        .await
}

/// Gracefully stops the local libp2p node and cleans up its Swarm task.
#[tauri::command]
pub async fn stop_network_node(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    Ok(network.stop().await)
}

/// Returns the current lifecycle, listening, discovery, approval, and connection status.
#[tauri::command]
pub async fn get_network_node_status(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    Ok(network.status().await)
}

/// Explicitly enables Local Network mode (`/ip4/0.0.0.0/tcp/0`) and mDNS peer discovery
/// using the existing persistent Ed25519 identity.
#[tauri::command]
pub async fn start_local_network_discovery(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    let identity_service = IdentityService::new(default_secret_store());
    network
        .start_local_network_discovery(&identity_service)
        .await
}

/// Stops Local Network mDNS discovery while preserving active approved peer connections.
#[tauri::command]
pub async fn stop_local_network_discovery(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network.stop_local_network_discovery().await
}

/// Returns currently discovered mDNS peers and discovery state.
#[tauri::command]
pub async fn get_discovered_peers(
    network: State<'_, NetworkManager>,
) -> Result<DiscoveredPeersSnapshot, String> {
    Ok(network.discovered_peers_snapshot().await)
}

/// Dials a discovered peer using its backend-tracked LAN multiaddresses,
/// authenticates via Noise, and waits for remote user approval.
#[tauri::command]
pub async fn connect_to_peer(
    peer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network.connect_to_peer(&peer_id).await
}

/// Disconnects an active approved peer connection.
#[tauri::command]
pub async fn disconnect_from_peer(
    peer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network.disconnect_from_peer(&peer_id).await
}

/// Returns currently approved connected peers and connection attempt states.
#[tauri::command]
pub async fn get_connected_peers(
    network: State<'_, NetworkManager>,
) -> Result<ConnectedPeersSnapshot, String> {
    Ok(network.connected_peers_snapshot().await)
}

/// Returns incoming Noise-authenticated connection requests awaiting user approval.
#[tauri::command]
pub async fn get_pending_connection_requests(
    network: State<'_, NetworkManager>,
) -> Result<PendingRequestsSnapshot, String> {
    Ok(network.pending_requests_snapshot().await)
}

/// Accepts an incoming connection request and promotes the peer to Connected.
#[tauri::command]
pub async fn accept_connection_request(
    request_id: String,
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network.accept_connection_request(&request_id).await
}

/// Rejects an incoming connection request and closes the pending connection.
#[tauri::command]
pub async fn reject_connection_request(
    request_id: String,
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network.reject_connection_request(&request_id).await
}

/// Configures community/self-hosted bootstrap and Circuit Relay v2 multiaddresses.
#[tauri::command]
pub async fn configure_internet_infrastructure(
    bootstrap_addrs: Vec<String>,
    relay_addrs: Vec<String>,
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network
        .configure_internet_infrastructure(bootstrap_addrs, relay_addrs)
        .await
}

/// Enables Internet-wide P2P connectivity (AutoNAT, Kademlia DHT, DCUtR, Circuit Relay v2).
#[tauri::command]
pub async fn enable_internet_connectivity(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    let identity_service = IdentityService::new(default_secret_store());
    network
        .enable_internet_connectivity(&identity_service)
        .await
}

/// Disables Internet-wide P2P connectivity while preserving LAN discovery and active connections.
#[tauri::command]
pub async fn disable_internet_connectivity(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network.disable_internet_connectivity().await
}

/// Looks up a remote peer by Peer ID (signed Kademlia DHT) or shareable multiaddress.
#[tauri::command]
pub async fn lookup_internet_peer(
    target: String,
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network.lookup_internet_peer(&target).await
}

/// Refreshes internet bootstrap connections, relay reservations, and signed DHT presence.
#[tauri::command]
pub async fn refresh_internet_connectivity(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    network.refresh_internet_connectivity().await
}
