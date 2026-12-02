use tauri::State;

use crate::network::node::NetworkManager;
use crate::transfer::state::{LocalFileInfo, TransferRecord, TransfersSnapshot};

/// Inspects user-selected local files (name, size, inferred type) without reading file contents.
#[tauri::command]
pub fn inspect_local_files(paths: Vec<String>) -> Result<Vec<LocalFileInfo>, String> {
    NetworkManager::inspect_local_files(&paths)
}

/// Initiates an outbound consent-based P2P file transfer to an already-approved connected peer.
#[tauri::command]
pub async fn send_file_to_peer(
    peer_id: String,
    file_path: String,
    network: State<'_, NetworkManager>,
) -> Result<TransferRecord, String> {
    network.send_file_to_peer(&peer_id, &file_path).await
}

/// Accepts a pending incoming transfer request from an authenticated connected peer.
#[tauri::command]
pub async fn accept_file_transfer(
    transfer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<TransferRecord, String> {
    network.accept_file_transfer(&transfer_id).await
}

/// Rejects a pending incoming transfer request.
#[tauri::command]
pub async fn reject_file_transfer(
    transfer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<TransferRecord, String> {
    network.reject_file_transfer(&transfer_id).await
}

/// Cancels an active or pending file transfer and cleans up partial state.
#[tauri::command]
pub async fn cancel_file_transfer(
    transfer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<TransferRecord, String> {
    network.cancel_file_transfer(&transfer_id).await
}

/// Returns pending incoming requests, active transfers, completed history, and storage status.
#[tauri::command]
pub async fn get_transfers_state(
    network: State<'_, NetworkManager>,
) -> Result<TransfersSnapshot, String> {
    Ok(network.get_transfers_state().await)
}

/// Clears completed/terminal historical transfer records matching `scope` without touching
/// active transfers or files on disk.
#[tauri::command]
pub async fn clear_transfer_history(
    scope: String,
    cutoff_ms: Option<u64>,
    network: State<'_, NetworkManager>,
) -> Result<usize, String> {
    network.clear_transfer_history(&scope, cutoff_ms).await
}
