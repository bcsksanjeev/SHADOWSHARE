use tauri::State;

use crate::identity::manager::IdentityService;
use crate::identity::storage::default_secret_store;
use crate::network::node::{NetworkManager, DEFAULT_LOOPBACK_LISTEN_ADDR};
use crate::network::state::{DiscoveredPeersSnapshot, NetworkNodeStatus};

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

/// Returns the current lifecycle, listening, and discovery status of the local node.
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

/// Stops Local Network mDNS discovery and cleans up the Swarm task and discovered peer list.
#[tauri::command]
pub async fn stop_local_network_discovery(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    Ok(network.stop().await)
}

/// Returns currently discovered mDNS peers and discovery state.
#[tauri::command]
pub async fn get_discovered_peers(
    network: State<'_, NetworkManager>,
) -> Result<DiscoveredPeersSnapshot, String> {
    Ok(network.discovered_peers_snapshot().await)
}
