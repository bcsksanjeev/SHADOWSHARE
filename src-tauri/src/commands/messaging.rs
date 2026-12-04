use tauri::State;

use crate::identity::manager::IdentityService;
use crate::identity::storage::default_secret_store;
use crate::messaging::state::{GlobalPresenceSnapshot, MessagingSnapshot};
use crate::network::node::NetworkManager;
use crate::network::state::NetworkNodeStatus;

#[tauri::command]
pub async fn start_auto_presence(
    network: State<'_, NetworkManager>,
) -> Result<NetworkNodeStatus, String> {
    let identity_service = IdentityService::new(default_secret_store());
    network.start_auto_presence(&identity_service).await
}

#[tauri::command]
pub async fn get_global_presence_state(
    network: State<'_, NetworkManager>,
) -> Result<GlobalPresenceSnapshot, String> {
    Ok(network.global_presence_snapshot().await)
}

#[tauri::command]
pub async fn refresh_global_presence(
    network: State<'_, NetworkManager>,
) -> Result<GlobalPresenceSnapshot, String> {
    network.refresh_global_presence().await
}

#[tauri::command]
pub async fn connect_accepted_contact(
    peer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<MessagingSnapshot, String> {
    network.connect_accepted_contact(&peer_id).await
}

#[tauri::command]
pub async fn get_messaging_state(
    network: State<'_, NetworkManager>,
) -> Result<MessagingSnapshot, String> {
    Ok(network.messaging_snapshot().await)
}

#[tauri::command]
pub async fn add_contact_request(
    peer_id: String,
    display_name: Option<String>,
    network: State<'_, NetworkManager>,
) -> Result<MessagingSnapshot, String> {
    network.send_contact_request(&peer_id, display_name).await
}

#[tauri::command]
pub async fn accept_contact_request(
    peer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<MessagingSnapshot, String> {
    network.accept_contact_request(&peer_id).await
}

#[tauri::command]
pub async fn reject_contact_request(
    peer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<MessagingSnapshot, String> {
    network.reject_contact_request(&peer_id).await
}

#[tauri::command]
pub async fn remove_contact(
    peer_id: String,
    delete_history: Option<bool>,
    network: State<'_, NetworkManager>,
) -> Result<MessagingSnapshot, String> {
    network
        .remove_contact(&peer_id, delete_history.unwrap_or(false))
        .await
}

#[tauri::command]
pub async fn send_direct_message(
    peer_id: String,
    body: String,
    network: State<'_, NetworkManager>,
) -> Result<MessagingSnapshot, String> {
    network.send_direct_message(&peer_id, body).await
}

#[tauri::command]
pub async fn mark_conversation_read(
    peer_id: String,
    network: State<'_, NetworkManager>,
) -> Result<MessagingSnapshot, String> {
    network.mark_conversation_read(&peer_id).await
}
