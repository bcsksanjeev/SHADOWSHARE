use crate::identity::manager::{IdentityService, PublicIdentityInfo};
use crate::identity::storage::default_secret_store;

/// Reads the local node's public identity without generating a new one.
#[tauri::command]
pub fn get_local_identity() -> Result<PublicIdentityInfo, String> {
    let service = IdentityService::new(default_secret_store());
    service.get_identity()
}

/// Generates and securely stores an Ed25519 identity if none exists yet.
#[tauri::command]
pub fn create_local_identity() -> Result<PublicIdentityInfo, String> {
    let service = IdentityService::new(default_secret_store());
    service.create_identity()
}
