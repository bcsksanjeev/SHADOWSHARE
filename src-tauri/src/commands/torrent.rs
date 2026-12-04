use std::path::PathBuf;
use tauri::State;

use crate::torrent::manager::TorrentManager;
use crate::torrent::state::{
    CreateTorrentSourcePreview, CreatedTorrentInfo, NatConnectivityDiagnostics,
    TorrentEngineSnapshot, TorrentMetadataPreview, TorrentPeersSnapshot, TorrentRecord,
};

#[tauri::command]
pub async fn get_torrents_state(
    manager: State<'_, TorrentManager>,
) -> Result<TorrentEngineSnapshot, String> {
    Ok(manager.snapshot().await)
}

#[tauri::command]
pub async fn inspect_magnet_link(
    manager: State<'_, TorrentManager>,
    magnet_uri: String,
) -> Result<TorrentMetadataPreview, String> {
    manager.inspect_magnet(&magnet_uri).await
}

#[tauri::command]
pub async fn inspect_torrent_file(
    manager: State<'_, TorrentManager>,
    file_path: String,
) -> Result<TorrentMetadataPreview, String> {
    manager
        .inspect_torrent_file(&PathBuf::from(file_path))
        .await
}

#[tauri::command]
pub async fn start_magnet_download(
    manager: State<'_, TorrentManager>,
    magnet_uri: String,
    output_folder: Option<String>,
) -> Result<TorrentRecord, String> {
    manager
        .start_magnet_download(&magnet_uri, output_folder.map(PathBuf::from))
        .await
}

#[tauri::command]
pub async fn start_torrent_file_download(
    manager: State<'_, TorrentManager>,
    file_path: String,
    output_folder: Option<String>,
) -> Result<TorrentRecord, String> {
    manager
        .start_torrent_file_download(&PathBuf::from(file_path), output_folder.map(PathBuf::from))
        .await
}

#[tauri::command]
pub async fn pause_torrent(
    manager: State<'_, TorrentManager>,
    id: usize,
) -> Result<TorrentRecord, String> {
    manager.pause_torrent(id).await
}

#[tauri::command]
pub async fn resume_torrent(
    manager: State<'_, TorrentManager>,
    id: usize,
) -> Result<TorrentRecord, String> {
    manager.resume_torrent(id).await
}

#[tauri::command]
pub async fn remove_torrent(
    manager: State<'_, TorrentManager>,
    id: usize,
    delete_files: bool,
) -> Result<(), String> {
    manager.remove_torrent(id, delete_files).await
}

#[tauri::command]
pub async fn set_torrent_seeding_enabled(
    manager: State<'_, TorrentManager>,
    enabled: bool,
) -> Result<TorrentEngineSnapshot, String> {
    Ok(manager.set_seeding_enabled(enabled).await)
}

#[tauri::command]
pub async fn start_seeding_torrent(
    manager: State<'_, TorrentManager>,
    id: usize,
) -> Result<TorrentRecord, String> {
    manager.start_seeding_torrent(id).await
}

#[tauri::command]
pub async fn stop_seeding_torrent(
    manager: State<'_, TorrentManager>,
    id: usize,
) -> Result<TorrentRecord, String> {
    manager.stop_seeding_torrent(id).await
}

#[tauri::command]
pub async fn inspect_create_torrent_source(
    manager: State<'_, TorrentManager>,
    source_path: String,
) -> Result<CreateTorrentSourcePreview, String> {
    manager
        .inspect_create_torrent_source(&PathBuf::from(source_path))
        .await
}

#[tauri::command]
pub async fn create_torrent_package(
    manager: State<'_, TorrentManager>,
    source_path: String,
    custom_name: Option<String>,
    piece_length_bytes: Option<u32>,
    trackers: Vec<String>,
) -> Result<CreatedTorrentInfo, String> {
    manager
        .create_torrent_package(
            &PathBuf::from(source_path),
            custom_name,
            piece_length_bytes,
            trackers,
        )
        .await
}

#[tauri::command]
pub async fn save_created_torrent_file(
    manager: State<'_, TorrentManager>,
    info_hash: String,
    destination_path: String,
) -> Result<String, String> {
    manager
        .save_created_torrent_file(&info_hash, &PathBuf::from(destination_path))
        .await
}

#[tauri::command]
pub async fn start_seeding_created_torrent(
    manager: State<'_, TorrentManager>,
    info_hash: String,
) -> Result<TorrentRecord, String> {
    manager.start_seeding_created_torrent(&info_hash).await
}

#[tauri::command]
pub async fn refresh_torrent_peers(
    manager: State<'_, TorrentManager>,
    id: usize,
) -> Result<TorrentRecord, String> {
    manager.refresh_torrent_peers(id).await
}

#[tauri::command]
pub async fn get_torrent_peers(
    manager: State<'_, TorrentManager>,
    id: usize,
) -> Result<TorrentPeersSnapshot, String> {
    manager.get_torrent_peers(id).await
}

#[tauri::command]
pub async fn set_torrent_upload_limit(
    manager: State<'_, TorrentManager>,
    limit_bps: Option<u64>,
) -> Result<TorrentEngineSnapshot, String> {
    manager.set_upload_limit_bps(limit_bps).await
}

#[tauri::command]
pub async fn pause_all_torrent_seeding(
    manager: State<'_, TorrentManager>,
) -> Result<TorrentEngineSnapshot, String> {
    manager.pause_all_seeding().await
}

#[tauri::command]
pub async fn resume_all_torrent_seeding(
    manager: State<'_, TorrentManager>,
) -> Result<TorrentEngineSnapshot, String> {
    manager.resume_all_seeding().await
}

#[tauri::command]
pub async fn check_torrent_connectivity(
    manager: State<'_, TorrentManager>,
) -> Result<NatConnectivityDiagnostics, String> {
    manager.check_torrent_connectivity().await
}

#[tauri::command]
pub async fn add_manual_torrent_peer(
    manager: State<'_, TorrentManager>,
    id: usize,
    peer_addr: String,
) -> Result<TorrentPeersSnapshot, String> {
    manager.add_manual_peer(id, &peer_addr).await
}

#[tauri::command]
pub async fn set_torrent_utp_enabled(
    manager: State<'_, TorrentManager>,
    enabled: bool,
) -> Result<TorrentEngineSnapshot, String> {
    manager.set_utp_enabled(enabled).await
}
