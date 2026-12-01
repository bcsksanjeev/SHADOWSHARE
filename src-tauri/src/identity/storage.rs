use std::fmt;

#[cfg(any(target_os = "windows", target_os = "linux"))]
use keyring::Entry;

#[cfg(target_os = "linux")]
use super::platform::{detect_dbus_session, detect_linux_distro};

const CREDENTIAL_SERVICE: &str = "com.shadowshare.desktop";
const CREDENTIAL_ACCOUNT: &str = "local_node_ed25519_keypair";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    ReadFailed(String),
    WriteFailed(String),
    #[cfg_attr(any(target_os = "windows", target_os = "linux"), allow(dead_code))]
    UnsupportedPlatform(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadFailed(msg) => write!(f, "Credential read failed: {msg}"),
            Self::WriteFailed(msg) => write!(f, "Credential write failed: {msg}"),
            Self::UnsupportedPlatform(msg) => write!(f, "Unsupported secure storage: {msg}"),
        }
    }
}

impl std::error::Error for StorageError {}

/// Platform-independent abstraction over OS-backed secret persistence.
/// Implementations must never fall back to plaintext storage.
pub trait SecretStore {
    fn backend_name(&self) -> &'static str;
    fn load_keypair_bytes(&self) -> Result<Option<Vec<u8>>, StorageError>;
    fn save_keypair_bytes(&self, bytes: &[u8]) -> Result<(), StorageError>;
}

/// OS-backed keyring store:
/// - Windows: Windows Credential Manager (`windows-native`)
/// - Linux: freedesktop.org Secret Service (`sync-secret-service` + `crypto-rust`)
#[cfg(any(target_os = "windows", target_os = "linux"))]
pub struct KeyringSecretStore {
    service: String,
    account: String,
}

#[cfg(any(target_os = "windows", target_os = "linux"))]
impl Default for KeyringSecretStore {
    fn default() -> Self {
        Self {
            service: CREDENTIAL_SERVICE.to_string(),
            account: CREDENTIAL_ACCOUNT.to_string(),
        }
    }
}

#[cfg(any(target_os = "windows", target_os = "linux"))]
impl KeyringSecretStore {
    fn entry(&self) -> Result<Entry, StorageError> {
        Entry::new(&self.service, &self.account)
            .map_err(|e| StorageError::ReadFailed(e.to_string()))
    }
}

#[cfg(any(target_os = "windows", target_os = "linux"))]
impl SecretStore for KeyringSecretStore {
    fn backend_name(&self) -> &'static str {
        #[cfg(target_os = "windows")]
        {
            "Windows Credential Manager"
        }
        #[cfg(target_os = "linux")]
        {
            "Linux Secret Service"
        }
    }

    fn load_keypair_bytes(&self) -> Result<Option<Vec<u8>>, StorageError> {
        #[cfg(target_os = "linux")]
        if !detect_dbus_session() {
            let distro = detect_linux_distro()
                .map(|d| d.summary())
                .unwrap_or_else(|| "Linux".to_string());
            return Err(StorageError::ReadFailed(format!(
                "No active D-Bus user session detected on {distro}. Start a desktop/D-Bus session with a Secret Service provider (org.freedesktop.secrets)."
            )));
        }

        let entry = self.entry()?;
        match entry.get_secret() {
            Ok(secret) => Ok(Some(secret)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(err) => Err(StorageError::ReadFailed(format_linux_or_generic_error(
                &err.to_string(),
            ))),
        }
    }

    fn save_keypair_bytes(&self, bytes: &[u8]) -> Result<(), StorageError> {
        #[cfg(target_os = "linux")]
        if !detect_dbus_session() {
            let distro = detect_linux_distro()
                .map(|d| d.summary())
                .unwrap_or_else(|| "Linux".to_string());
            return Err(StorageError::WriteFailed(format!(
                "No active D-Bus user session detected on {distro}. Cannot store keypair without a Secret Service provider."
            )));
        }

        let entry = Entry::new(&self.service, &self.account)
            .map_err(|e| StorageError::WriteFailed(e.to_string()))?;
        entry
            .set_secret(bytes)
            .map_err(|e| StorageError::WriteFailed(format_linux_or_generic_error(&e.to_string())))
    }
}

fn format_linux_or_generic_error(raw: &str) -> String {
    #[cfg(target_os = "linux")]
    {
        let distro = detect_linux_distro()
            .map(|d| d.summary())
            .unwrap_or_else(|| "Linux".to_string());
        return format!(
            "{raw} (Host: {distro}; requires an unlocked org.freedesktop.secrets provider)"
        );
    }
    #[cfg(not(target_os = "linux"))]
    {
        raw.to_string()
    }
}

#[cfg(target_os = "windows")]
pub type PlatformSecretStore = KeyringSecretStore;

#[cfg(target_os = "linux")]
pub type PlatformSecretStore = KeyringSecretStore;

#[cfg(not(any(target_os = "windows", target_os = "linux")))]
#[derive(Default)]
pub struct UnsupportedSecretStore;

#[cfg(not(any(target_os = "windows", target_os = "linux")))]
impl SecretStore for UnsupportedSecretStore {
    fn backend_name(&self) -> &'static str {
        "Unsupported Platform"
    }

    fn load_keypair_bytes(&self) -> Result<Option<Vec<u8>>, StorageError> {
        Err(StorageError::UnsupportedPlatform(
            "No OS keyring backend configured for this target.".to_string(),
        ))
    }

    fn save_keypair_bytes(&self, _bytes: &[u8]) -> Result<(), StorageError> {
        Err(StorageError::UnsupportedPlatform(
            "No OS keyring backend configured for this target.".to_string(),
        ))
    }
}

#[cfg(not(any(target_os = "windows", target_os = "linux")))]
pub type PlatformSecretStore = UnsupportedSecretStore;

/// Returns the default OS-native secure storage backend for the current platform.
pub fn default_secret_store() -> PlatformSecretStore {
    PlatformSecretStore::default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_store_uses_expected_platform_backend_name() {
        let store = default_secret_store();
        #[cfg(target_os = "windows")]
        assert_eq!(store.backend_name(), "Windows Credential Manager");
        #[cfg(target_os = "linux")]
        assert_eq!(store.backend_name(), "Linux Secret Service");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_secret_service_store_handles_missing_daemon_without_panicking() {
        // On headless Linux CI or environments without a running Secret Service daemon,
        // loading/saving must return a clean StorageError or Ok(None) — never panic or fall back to plaintext.
        let store = KeyringSecretStore {
            service: "com.shadowshare.desktop.test".to_string(),
            account: "ephemeral_probe".to_string(),
        };
        let result = store.load_keypair_bytes();
        assert!(matches!(
            result,
            Ok(None) | Ok(Some(_)) | Err(StorageError::ReadFailed(_))
        ));
    }
}
