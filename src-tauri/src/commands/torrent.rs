use std::path::PathBuf;
use tauri::State;

use crate::torrent::manager::TorrentManager;
use crate::torrent::state::{
    TorrentEngineSnapshot, TorrentMetadataPreview, TorrentRecord,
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
