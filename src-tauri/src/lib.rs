mod commands;
mod identity;
mod messaging;
pub mod network;
mod torrent;
mod transfer;

use commands::identity::{create_local_identity, get_local_identity};
use commands::messaging::{
    accept_contact_request, add_contact_request, connect_accepted_contact,
    get_global_presence_state, get_messaging_state, mark_conversation_read,
    refresh_global_presence, reject_contact_request, remove_contact, send_direct_message,
    start_auto_presence,
};
use commands::network::{
    accept_connection_request, configure_bootstrap_peers, connect_to_peer,
    disable_internet_connectivity, disconnect_from_peer, enable_internet_connectivity,
    get_connected_peers, get_discovered_peers, get_network_node_status,
    get_pending_connection_requests, lookup_internet_peer, refresh_internet_connectivity,
    reject_connection_request, start_local_network_discovery, start_network_node,
    stop_local_network_discovery, stop_network_node,
};
use commands::system::get_app_runtime_info;
use commands::torrent::{
    add_manual_torrent_peer, check_torrent_connectivity, create_torrent_package, get_torrent_peers,
    get_torrents_state, inspect_create_torrent_source, inspect_magnet_link, inspect_torrent_file,
    pause_all_torrent_seeding, pause_torrent, refresh_torrent_peers, remove_torrent,
    resume_all_torrent_seeding, resume_torrent, save_created_torrent_file,
    set_torrent_seeding_enabled, set_torrent_upload_limit, set_torrent_utp_enabled,
    start_magnet_download, start_seeding_created_torrent, start_seeding_torrent,
    start_torrent_file_download, stop_seeding_torrent,
};
use commands::transfer::{
    accept_file_transfer, cancel_file_transfer, clear_transfer_history, get_transfers_state,
    inspect_local_files, reject_file_transfer, send_file_to_peer,
};
use network::node::NetworkManager;
use tauri::Manager;
use torrent::manager::TorrentManager;

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_dialog::init())
        .manage(NetworkManager::new())
        .manage(TorrentManager::new())
        .setup(|app| {
            let download_dir = app
                .path()
                .download_dir()
                .unwrap_or_else(|_| std::env::temp_dir().join("ShadowShare"))
                .join("ShadowShare");
            let app_data_dir = app
                .path()
                .app_data_dir()
                .unwrap_or_else(|_| std::env::temp_dir().join("ShadowShareData"));
            let db_path = app_data_dir.join("shadowshare_transfers.db");
            let messages_db_path = app_data_dir.join("shadowshare_messages.db");
            let bootstrap_config_path = app_data_dir.join("bootstrap_peers.json");
            let torrent_download_dir = download_dir.join("Torrents");
            let torrent_persist_dir = app_data_dir.join("torrent_session");

            let manager = app.state::<NetworkManager>();
            tauri::async_runtime::block_on(manager.configure_storage(download_dir, db_path));
            tauri::async_runtime::block_on(manager.configure_messaging_storage(messages_db_path));
            tauri::async_runtime::block_on(manager.configure_bootstrap_storage(bootstrap_config_path));

            let torrent_manager = app.state::<TorrentManager>();
            let has_persisted_session = torrent_persist_dir.exists()
                && std::fs::read_dir(&torrent_persist_dir)
                    .map(|mut d| d.next().is_some())
                    .unwrap_or(false);
            tauri::async_runtime::block_on(
                torrent_manager.configure_storage(torrent_download_dir, torrent_persist_dir),
            );
            if has_persisted_session {
                let app_handle = app.handle().clone();
                tauri::async_runtime::spawn(async move {
                    let tm = app_handle.state::<TorrentManager>();
                    let _ = tm.initialize_session().await;
                });
            }
            Ok(())
        })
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
            configure_bootstrap_peers,
            enable_internet_connectivity,
            disable_internet_connectivity,
            lookup_internet_peer,
            refresh_internet_connectivity,
            inspect_local_files,
            send_file_to_peer,
            accept_file_transfer,
            reject_file_transfer,
            cancel_file_transfer,
            get_transfers_state,
            clear_transfer_history,
            get_torrents_state,
            inspect_magnet_link,
            inspect_torrent_file,
            start_magnet_download,
            start_torrent_file_download,
            pause_torrent,
            resume_torrent,
            remove_torrent,
            set_torrent_seeding_enabled,
            start_seeding_torrent,
            stop_seeding_torrent,
            inspect_create_torrent_source,
            create_torrent_package,
            save_created_torrent_file,
            start_seeding_created_torrent,
            refresh_torrent_peers,
            get_torrent_peers,
            add_manual_torrent_peer,
            set_torrent_upload_limit,
            set_torrent_utp_enabled,
            pause_all_torrent_seeding,
            resume_all_torrent_seeding,
            check_torrent_connectivity,
            get_messaging_state,
            add_contact_request,
            accept_contact_request,
            reject_contact_request,
            remove_contact,
            send_direct_message,
            mark_conversation_read,
            start_auto_presence,
            get_global_presence_state,
            refresh_global_presence,
            connect_accepted_contact,
        ])
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|app_handle, event| {
            if let tauri::RunEvent::Exit = event {
                let nm = app_handle.state::<NetworkManager>();
                tauri::async_runtime::block_on(nm.stop());
                let tm = app_handle.state::<TorrentManager>();
                tauri::async_runtime::block_on(tm.shutdown());
            }
        });
}
