use std::path::Path;

/// Parsed Linux distribution metadata from `/etc/os-release`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinuxDistroInfo {
    pub id: String,
    pub name: String,
    pub version_id: Option<String>,
    pub ubuntu_codename: Option<String>,
    pub pretty_name: Option<String>,
    pub is_pop_os: bool,
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
impl LinuxDistroInfo {
    /// Formats a concise human-readable summary, e.g. `Pop!_OS 24.04 (Ubuntu noble)`.
    pub fn summary(&self) -> String {
        let base = match &self.ubuntu_codename {
            Some(codename) => format!("Ubuntu {codename}"),
            None => "Ubuntu/Debian base".to_string(),
        };
        match &self.version_id {
            Some(ver) => format!("{} {} ({})", self.name, ver, base),
            None => format!("{} ({})", self.name, base),
        }
    }
}

/// Parses `/etc/os-release` key=value lines cleanly without shell evaluation.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub fn parse_os_release(content: &str) -> LinuxDistroInfo {
    let mut id = String::new();
    let mut name = String::new();
    let mut version_id = None;
    let mut ubuntu_codename = None;
    let mut pretty_name = None;

    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let cleaned = val.trim().trim_matches('"').trim_matches('\'').to_string();
        match key.trim() {
            "ID" => id = cleaned,
            "NAME" => name = cleaned,
            "VERSION_ID" => version_id = Some(cleaned),
            "UBUNTU_CODENAME" => ubuntu_codename = Some(cleaned),
            "PRETTY_NAME" => pretty_name = Some(cleaned),
            _ => {}
        }
    }

    let is_pop_os = id.eq_ignore_ascii_case("pop") || name.to_ascii_lowercase().contains("pop!_os");

    LinuxDistroInfo {
        id,
        name,
        version_id,
        ubuntu_codename,
        pretty_name,
        is_pop_os,
    }
}

/// Reads `/etc/os-release` on Linux hosts.
#[cfg(target_os = "linux")]
pub fn detect_linux_distro() -> Option<LinuxDistroInfo> {
    let content = std::fs::read_to_string("/etc/os-release").ok()?;
    Some(parse_os_release(&content))
}

/// Checks whether a user D-Bus session is reachable via `DBUS_SESSION_BUS_ADDRESS`
/// or the standard `$XDG_RUNTIME_DIR/bus` socket.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub fn has_dbus_session_from_env(
    dbus_addr: Option<&str>,
    xdg_runtime_dir: Option<&str>,
    bus_socket_exists: bool,
) -> bool {
    if dbus_addr.is_some_and(|v| !v.trim().is_empty()) {
        return true;
    }
    xdg_runtime_dir.is_some_and(|v| !v.trim().is_empty()) && bus_socket_exists
}

#[cfg(target_os = "linux")]
pub fn detect_dbus_session() -> bool {
    let dbus_addr = std::env::var("DBUS_SESSION_BUS_ADDRESS").ok();
    let xdg_dir = std::env::var("XDG_RUNTIME_DIR").ok();
    let bus_exists = xdg_dir
        .as_deref()
        .is_some_and(|dir| Path::new(dir).join("bus").exists());
    has_dbus_session_from_env(dbus_addr.as_deref(), xdg_dir.as_deref(), bus_exists)
}

#[cfg(not(target_os = "linux"))]
#[allow(dead_code)]
pub fn detect_dbus_session() -> bool {
    let _ = Path::new("");
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pop_os_22_04_os_release() {
        let sample = r#"
NAME="Pop!_OS"
VERSION="22.04 LTS"
ID=pop
ID_LIKE="ubuntu debian"
PRETTY_NAME="Pop!_OS 22.04 LTS"
VERSION_ID="22.04"
UBUNTU_CODENAME=jammy
"#;
        let info = parse_os_release(sample);
        assert!(info.is_pop_os);
        assert_eq!(info.id, "pop");
        assert_eq!(info.version_id.as_deref(), Some("22.04"));
        assert_eq!(info.ubuntu_codename.as_deref(), Some("jammy"));
        assert_eq!(info.summary(), "Pop!_OS 22.04 (Ubuntu jammy)");
    }

    #[test]
    fn parses_pop_os_24_04_os_release() {
        let sample = r#"
NAME="Pop!_OS"
VERSION="24.04 LTS"
ID=pop
ID_LIKE="ubuntu debian"
PRETTY_NAME="Pop!_OS 24.04 LTS"
VERSION_ID="24.04"
UBUNTU_CODENAME=noble
"#;
        let info = parse_os_release(sample);
        assert!(info.is_pop_os);
        assert_eq!(info.version_id.as_deref(), Some("24.04"));
        assert_eq!(info.ubuntu_codename.as_deref(), Some("noble"));
        assert_eq!(info.summary(), "Pop!_OS 24.04 (Ubuntu noble)");
    }

    #[test]
    fn detects_dbus_session_from_env_or_xdg_socket() {
        assert!(has_dbus_session_from_env(
            Some("unix:path=/run/user/1000/bus"),
            None,
            false
        ));
        assert!(has_dbus_session_from_env(
            None,
            Some("/run/user/1000"),
            true
        ));
        assert!(!has_dbus_session_from_env(
            None,
            Some("/run/user/1000"),
            false
        ));
        assert!(!has_dbus_session_from_env(Some(""), None, false));
    }
}
