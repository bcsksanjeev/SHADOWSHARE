mod commands;
mod identity;
mod network;

use commands::identity::{create_local_identity, get_local_identity};
use commands::network::{
    accept_connection_request, connect_to_peer, disconnect_from_peer, get_connected_peers,
    get_discovered_peers, get_network_node_status, get_pending_connection_requests,
    reject_connection_request, start_local_network_discovery, start_network_node,
    stop_local_network_discovery, stop_network_node,
};
use commands::system::get_app_runtime_info;
use network::node::NetworkManager;

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .manage(NetworkManager::new())
        .invoke_handler(tauri::generate_handler![
            get_app_runtime_info,
            get_local_identity,
            create_local_identity,
            start_network_node,
            stop_network_node,
            get_network_node_status,
            start_local_network_discovery,
            stop_local_network_discovery,
            get_discovered_peers,
            connect_to_peer,
            disconnect_from_peer,
            get_connected_peers,
            get_pending_connection_requests,
            accept_connection_request,
            reject_connection_request,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
