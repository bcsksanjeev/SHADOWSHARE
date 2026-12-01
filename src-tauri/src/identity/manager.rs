use libp2p_identity::{Keypair, PeerId};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::storage::SecretStore;

/// Safe, public-only representation of the local cryptographic identity.
/// Never contains private key material.
#[derive(Debug, Serialize, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublicIdentityInfo {
    pub peer_id: Option<String>,
    pub public_key: Option<String>,
    pub public_key_fingerprint: Option<String>,
    pub algorithm: String,
    pub identity_type: String,
    pub created: bool,
    pub storage_status: String,
}

pub struct IdentityService<S: SecretStore> {
    store: S,
}

impl<S: SecretStore> IdentityService<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }

    /// Reads the existing identity from secure storage without creating one.
    pub fn get_identity(&self) -> Result<PublicIdentityInfo, String> {
        match self.store.load_keypair_bytes() {
            Ok(None) => Ok(PublicIdentityInfo {
                peer_id: None,
                public_key: None,
                public_key_fingerprint: None,
                algorithm: "Ed25519".to_string(),
                identity_type: "libp2p-Ed25519".to_string(),
                created: false,
                storage_status: format!("{} (No identity stored)", self.store.backend_name()),
            }),
            Ok(Some(bytes)) => {
                let keypair = decode_keypair(&bytes)?;
                Ok(build_public_info(&keypair, self.store.backend_name()))
            }
            Err(err) => Err(format!(
                "Secure storage unavailable ({err}). Existing identity was not modified."
            )),
        }
    }

    /// Creates and persists a new Ed25519 identity only if none exists.
    /// Refuses to overwrite an existing identity or ignore storage errors.
    pub fn create_identity(&self) -> Result<PublicIdentityInfo, String> {
        match self.store.load_keypair_bytes() {
            Ok(Some(existing_bytes)) => {
                let keypair = decode_keypair(&existing_bytes)?;
                return Ok(build_public_info(&keypair, self.store.backend_name()));
            }
            Ok(None) => {}
            Err(err) => {
                return Err(format!(
                    "Cannot verify existing identity in {} ({err}). Aborting creation.",
                    self.store.backend_name()
                ));
            }
        }

        let keypair = Keypair::generate_ed25519();
        let encoded = keypair
            .to_protobuf_encoding()
            .map_err(|e| format!("Failed to encode Ed25519 keypair: {e}"))?;

        self.store.save_keypair_bytes(&encoded).map_err(|err| {
            format!(
                "Failed to persist identity in {} ({err}).",
                self.store.backend_name()
            )
        })?;

        Ok(build_public_info(&keypair, self.store.backend_name()))
    }

    /// Loads the existing Ed25519 keypair for in-process libp2p Swarm initialization.
    /// Never generates a new identity and never exposes private key bytes outside Rust.
    pub(crate) fn load_keypair_for_runtime(&self) -> Result<Keypair, String> {
        match self.store.load_keypair_bytes() {
            Ok(Some(bytes)) => decode_keypair(&bytes),
            Ok(None) => Err(
                "No local identity found. Create an Ed25519 identity in Settings before starting the P2P node."
                    .to_string(),
            ),
            Err(err) => Err(format!(
                "Unable to load local identity from {} ({err}).",
                self.store.backend_name()
            )),
        }
    }
}

fn decode_keypair(bytes: &[u8]) -> Result<Keypair, String> {
    Keypair::from_protobuf_encoding(bytes).map_err(|_| {
        "Stored credential could not be decoded as a valid libp2p keypair. Refusing to overwrite."
            .to_string()
    })
}

fn build_public_info(keypair: &Keypair, backend_name: &str) -> PublicIdentityInfo {
    let public_key = keypair.public();
    let peer_id = PeerId::from(public_key.clone()).to_string();
    let pub_bytes = public_key.encode_protobuf();

    PublicIdentityInfo {
        peer_id: Some(peer_id),
        public_key: Some(encode_hex_lower(&pub_bytes)),
        public_key_fingerprint: Some(format_sha256_fingerprint(&pub_bytes)),
        algorithm: "Ed25519".to_string(),
        identity_type: "libp2p-Ed25519".to_string(),
        created: true,
        storage_status: format!("{backend_name} (Secured)"),
    }
}

fn encode_hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn format_sha256_fingerprint(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest
        .iter()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .join(":")
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::str::FromStr;

    use super::*;
    use crate::identity::storage::StorageError;

    #[derive(Clone, Default)]
    struct MockState {
        backend: &'static str,
        secret: Option<Vec<u8>>,
        fail_read: bool,
        fail_write: bool,
        write_count: usize,
    }

    #[derive(Clone)]
    struct MockSecretStore {
        state: Rc<RefCell<MockState>>,
    }

    impl MockSecretStore {
        fn new() -> Self {
            Self::with_backend("Mock Secret Store")
        }

        fn with_backend(backend: &'static str) -> Self {
            Self {
                state: Rc::new(RefCell::new(MockState {
                    backend,
                    ..MockState::default()
                })),
            }
        }
    }

    impl SecretStore for MockSecretStore {
        fn backend_name(&self) -> &'static str {
            self.state.borrow().backend
        }

        fn load_keypair_bytes(&self) -> Result<Option<Vec<u8>>, StorageError> {
            let state = self.state.borrow();
            if state.fail_read {
                return Err(StorageError::ReadFailed("simulated read error".into()));
            }
            Ok(state.secret.clone())
        }

        fn save_keypair_bytes(&self, bytes: &[u8]) -> Result<(), StorageError> {
            let mut state = self.state.borrow_mut();
            if state.fail_write {
                return Err(StorageError::WriteFailed("simulated write error".into()));
            }
            state.secret = Some(bytes.to_vec());
            state.write_count += 1;
            Ok(())
        }
    }

    #[test]
    fn returns_uncreated_state_when_no_identity_exists() {
        let store = MockSecretStore::new();
        let service = IdentityService::new(store);

        let info = service.get_identity().expect("get_identity should succeed");
        assert!(!info.created);
        assert!(info.peer_id.is_none());
        assert!(info.public_key.is_none());
        assert!(info.public_key_fingerprint.is_none());
        assert_eq!(info.algorithm, "Ed25519");
    }

    #[test]
    fn creates_ed25519_identity_and_valid_libp2p_peer_id() {
        let store = MockSecretStore::new();
        let service = IdentityService::new(store);

        let info = service
            .create_identity()
            .expect("create_identity should succeed");
        assert!(info.created);
        assert_eq!(info.algorithm, "Ed25519");
        assert_eq!(info.identity_type, "libp2p-Ed25519");

        let peer_id_str = info.peer_id.as_deref().expect("peer_id should be present");
        let parsed = PeerId::from_str(peer_id_str).expect("must be a valid libp2p PeerId");
        assert_eq!(parsed.to_string(), peer_id_str);
        assert!(info.public_key.is_some());
        assert!(info.public_key_fingerprint.is_some());
    }

    #[test]
    fn serialized_public_info_never_contains_private_key_material() {
        let store = MockSecretStore::new();
        let service = IdentityService::new(store.clone());
        let info = service.create_identity().expect("create should succeed");

        let stored_bytes = store.state.borrow().secret.clone().unwrap();
        let stored_hex = encode_hex_lower(&stored_bytes);
        let json = serde_json::to_string(&info).expect("json serialize");

        assert!(!json.contains(&stored_hex));
        assert!(!json.contains("private"));
        assert!(!json.contains("secret"));
    }

    #[test]
    fn identity_persists_across_service_restarts() {
        let store = MockSecretStore::new();
        let first_peer_id = {
            let service = IdentityService::new(store.clone());
            service.create_identity().unwrap().peer_id.unwrap()
        };

        let second_service = IdentityService::new(store);
        let loaded = second_service.get_identity().unwrap();
        assert!(loaded.created);
        assert_eq!(loaded.peer_id.as_deref(), Some(first_peer_id.as_str()));
    }

    #[test]
    fn create_identity_does_not_overwrite_existing_identity() {
        let store = MockSecretStore::new();
        let service = IdentityService::new(store.clone());

        let first = service.create_identity().unwrap();
        let second = service.create_identity().unwrap();

        assert_eq!(first.peer_id, second.peer_id);
        assert_eq!(store.state.borrow().write_count, 1);
    }

    #[test]
    fn read_failure_does_not_overwrite_existing_identity() {
        let store = MockSecretStore::new();
        let service = IdentityService::new(store.clone());
        let original = service.create_identity().unwrap();

        store.state.borrow_mut().fail_read = true;
        assert!(service.get_identity().is_err());
        assert!(service.create_identity().is_err());
        assert_eq!(store.state.borrow().write_count, 1);

        store.state.borrow_mut().fail_read = false;
        let recovered = service.get_identity().unwrap();
        assert_eq!(recovered.peer_id, original.peer_id);
    }

    #[test]
    fn write_failure_returns_error_without_silent_fallback() {
        let store = MockSecretStore::new();
        store.state.borrow_mut().fail_write = true;
        let service = IdentityService::new(store.clone());

        let result = service.create_identity();
        assert!(result.is_err());
        assert!(store.state.borrow().secret.is_none());
    }

    #[test]
    fn independent_installations_generate_distinct_compatible_peer_ids() {
        let win_service =
            IdentityService::new(MockSecretStore::with_backend("Windows Credential Manager"));
        let linux_service =
            IdentityService::new(MockSecretStore::with_backend("Linux Secret Service"));

        let win_id = win_service.create_identity().expect("windows create");
        let linux_id = linux_service.create_identity().expect("linux create");

        assert_ne!(win_id.peer_id, linux_id.peer_id);
        assert_eq!(win_id.identity_type, "libp2p-Ed25519");
        assert_eq!(linux_id.identity_type, "libp2p-Ed25519");
        assert_eq!(
            win_id.storage_status,
            "Windows Credential Manager (Secured)"
        );
        assert_eq!(linux_id.storage_status, "Linux Secret Service (Secured)");

        // Both PeerIds parse identically via libp2p-identity
        let win_peer = PeerId::from_str(win_id.peer_id.as_deref().unwrap()).unwrap();
        let linux_peer = PeerId::from_str(linux_id.peer_id.as_deref().unwrap()).unwrap();
        assert_ne!(win_peer, linux_peer);
    }

    #[test]
    fn linux_backend_status_reports_linux_secret_service() {
        let linux_service =
            IdentityService::new(MockSecretStore::with_backend("Linux Secret Service"));

        let initial = linux_service.get_identity().expect("initial state");
        assert!(!initial.created);
        assert_eq!(
            initial.storage_status,
            "Linux Secret Service (No identity stored)"
        );

        let created = linux_service.create_identity().expect("created state");
        assert!(created.created);
        assert_eq!(created.storage_status, "Linux Secret Service (Secured)");
    }
}
