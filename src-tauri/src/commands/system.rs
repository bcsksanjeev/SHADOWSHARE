use serde::Serialize;

/// Runtime and subsystem status reported honestly by the Rust backend.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AppRuntimeInfo {
    pub app_name: String,
    pub version: String,
    pub os: String,
    pub arch: String,
    pub p2p_status: String,
    pub storage_status: String,
}

/// Returns real host/runtime metadata and honest subsystem initialization states.
#[tauri::command]
pub fn get_app_runtime_info() -> AppRuntimeInfo {
    AppRuntimeInfo {
        app_name: "SHADOWSHARE".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        p2p_status: "Not initialized".to_string(),
        storage_status: "Not initialized".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_info_reports_real_host_and_honest_states() {
        let info = get_app_runtime_info();
        assert_eq!(info.app_name, "SHADOWSHARE");
        assert!(!info.version.is_empty());
        assert_eq!(info.os, std::env::consts::OS);
        assert_eq!(info.arch, std::env::consts::ARCH);
        assert_eq!(info.p2p_status, "Not initialized");
        assert_eq!(info.storage_status, "Not initialized");
    }
}
