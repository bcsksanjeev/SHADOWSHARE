use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use librqbit::api::TorrentIdOrHash;
use librqbit::dht::{DhtPersistenceConfig, Id20};
use librqbit::limits::LimitsConfig;
use librqbit::spawn_utils::BlockingSpawner;
use librqbit::storage::filesystem::{FilesystemStorage, FilesystemStorageFactory};
use librqbit::storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, CreateTorrentOptions, ListenerMode,
    ListenerOptions, ManagedTorrent, ManagedTorrentShared, PeerConnectionOptions, Session,
    SessionOptions, SessionPersistenceConfig, TorrentMetadata, TorrentStatsState, create_torrent,
};
use tokio::sync::Mutex;

use crate::torrent::nat::{
    NatTraversalReport, detect_global_ipv6_address, detect_local_ipv4_for_gateway,
    discover_default_gateway_ipv4, is_cgnat_or_private_ipv4, remove_port_mappings, try_nat_pmp_map,
    try_pcp_map, try_upnp_igd_map,
};
use crate::torrent::state::{
    CreateTorrentSourcePreview, CreatedTorrentInfo, GlobalPeerInfo, ManualPeerInfo,
    NatConnectivityDiagnostics, PeerFailureBreakdown, TorrentDiagnostics, TorrentEngineSnapshot,
    TorrentFileEntry, TorrentMetadataPreview, TorrentPeersSnapshot, TorrentRecord,
    TorrentStatusKind,
};
use crate::torrent::validation::{
    recommend_piece_length, validate_create_torrent_source, validate_destination_folder,
    validate_magnet_uri, validate_piece_length, validate_save_torrent_path, validate_torrent_bytes,
    validate_torrent_relative_path, validate_tracker_urls,
};
use crate::transfer::security::sanitize_filename;

const MIN_UPLOAD_LIMIT_BPS: u64 = 32 * 1024;

const STANDARD_DHT_BOOTSTRAPS: &[&str] = &[
    "router.bittorrent.com:6881",
    "router.utorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.libtorrent.org:25401",
    "dht.aelitis.com:6881",
];

#[derive(Clone)]
struct SingleFileAliasStorageFactory {
    aliases: Arc<std::sync::RwLock<HashMap<Id20, PathBuf>>>,
}

impl StorageFactory for SingleFileAliasStorageFactory {
    type Storage = EitherTorrentStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        let alias = self
            .aliases
            .read()
            .ok()
            .and_then(|map| map.get(&shared.info_hash).cloned());
        if let Some(target_path) = alias
            && metadata.file_infos.len() == 1
        {
            return Ok(EitherTorrentStorage::SingleFileAlias(
                SingleFileAliasStorage {
                    target_path,
                    file: None,
                    writable: false,
                },
            ));
        }
        let fs = FilesystemStorageFactory::default().create(shared, metadata)?;
        Ok(EitherTorrentStorage::Filesystem(fs))
    }

    fn is_type_id(&self, type_id: std::any::TypeId) -> bool {
        type_id == std::any::TypeId::of::<FilesystemStorageFactory>()
            || type_id == std::any::TypeId::of::<Self>()
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

struct SingleFileAliasStorage {
    target_path: PathBuf,
    file: Option<Arc<std::fs::File>>,
    writable: bool,
}

impl TorrentStorage for SingleFileAliasStorage {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        let (file, writable) = match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.target_path)
        {
            Ok(f) => (f, true),
            Err(_) => {
                let f = std::fs::OpenOptions::new()
                    .read(true)
                    .open(&self.target_path)
                    .map_err(|err| {
                        anyhow::anyhow!(
                            "Failed to open single-file source '{}': {err}",
                            self.target_path.display()
                        )
                    })?;
                (f, false)
            }
        };
        self.file = Some(Arc::new(file));
        self.writable = writable;
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        if file_id != 0 {
            anyhow::bail!("Single-file alias storage has only file_id 0, got {file_id}");
        }
        let file = self
            .file
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Single-file alias storage not initialized"))?;
        let mut done = 0usize;
        while done < buf.len() {
            #[cfg(windows)]
            let read_n = {
                use std::os::windows::fs::FileExt;
                file.seek_read(&mut buf[done..], offset + done as u64)?
            };
            #[cfg(unix)]
            let read_n = {
                use std::os::unix::fs::FileExt;
                file.read_at(&mut buf[done..], offset + done as u64)?
            };
            if read_n == 0 {
                anyhow::bail!("Unexpected EOF reading single-file source at offset {offset}");
            }
            done += read_n;
        }
        Ok(())
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        if file_id != 0 {
            anyhow::bail!("Single-file alias storage has only file_id 0, got {file_id}");
        }
        if !self.writable {
            anyhow::bail!(
                "Single-file source '{}' is read-only",
                self.target_path.display()
            );
        }
        let file = self
            .file
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Single-file alias storage not initialized"))?;
        let mut done = 0usize;
        while done < buf.len() {
            #[cfg(windows)]
            let wrote = {
                use std::os::windows::fs::FileExt;
                file.seek_write(&buf[done..], offset + done as u64)?
            };
            #[cfg(unix)]
            let wrote = {
                use std::os::unix::fs::FileExt;
                file.write_at(&buf[done..], offset + done as u64)?
            };
            if wrote == 0 {
                anyhow::bail!("Write returned 0 bytes");
            }
            done += wrote;
        }
        Ok(())
    }

    fn remove_file(&self, file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        if file_id == 0 && self.target_path.exists() {
            std::fs::remove_file(&self.target_path)?;
        }
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        if file_id != 0 {
            anyhow::bail!("Single-file alias storage has only file_id 0, got {file_id}");
        }
        let file = self
            .file
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Single-file alias storage not initialized"))?;
        let actual_len = file.metadata()?.len();
        if actual_len != length && self.writable {
            file.set_len(length)?;
        }
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let cloned = self
            .file
            .as_ref()
            .map(|f| f.try_clone().map(Arc::new))
            .transpose()?;
        Ok(Box::new(Self {
            target_path: self.target_path.clone(),
            file: cloned,
            writable: self.writable,
        }))
    }
}

enum EitherTorrentStorage {
    Filesystem(FilesystemStorage),
    SingleFileAlias(SingleFileAliasStorage),
}

impl TorrentStorage for EitherTorrentStorage {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        match self {
            Self::Filesystem(s) => s.init(shared, metadata),
            Self::SingleFileAlias(s) => s.init(shared, metadata),
        }
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        match self {
            Self::Filesystem(s) => s.pread_exact(file_id, offset, buf),
            Self::SingleFileAlias(s) => s.pread_exact(file_id, offset, buf),
        }
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        match self {
            Self::Filesystem(s) => s.pwrite_all(file_id, offset, buf),
            Self::SingleFileAlias(s) => s.pwrite_all(file_id, offset, buf),
        }
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [std::io::IoSlice<'_>; 2],
    ) -> anyhow::Result<usize> {
        match self {
            Self::Filesystem(s) => s.pwrite_all_vectored(file_id, offset, bufs),
            Self::SingleFileAlias(s) => s.pwrite_all_vectored(file_id, offset, bufs),
        }
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        match self {
            Self::Filesystem(s) => s.remove_file(file_id, filename),
            Self::SingleFileAlias(s) => s.remove_file(file_id, filename),
        }
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        match self {
            Self::Filesystem(s) => s.remove_directory_if_empty(path),
            Self::SingleFileAlias(s) => s.remove_directory_if_empty(path),
        }
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        match self {
            Self::Filesystem(s) => s.ensure_file_length(file_id, length),
            Self::SingleFileAlias(s) => s.ensure_file_length(file_id, length),
        }
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        match self {
            Self::Filesystem(s) => s.take(),
            Self::SingleFileAlias(s) => s.take(),
        }
    }
}

fn load_single_file_aliases(persistence_dir: &Path) -> HashMap<Id20, PathBuf> {
    let path = persistence_dir.join("single_file_aliases.json");
    let Ok(raw) = std::fs::read_to_string(path) else {
        return HashMap::new();
    };
    let Ok(map) = serde_json::from_str::<HashMap<String, PathBuf>>(&raw) else {
        return HashMap::new();
    };
    map.into_iter()
        .filter_map(|(hex, p)| hex.parse::<Id20>().ok().map(|id| (id, p)))
        .collect()
}

fn persist_single_file_aliases(persistence_dir: &Path, aliases: &HashMap<Id20, PathBuf>) {
    let path = persistence_dir.join("single_file_aliases.json");
    let serializable: HashMap<String, &PathBuf> =
        aliases.iter().map(|(id, p)| (id.as_string(), p)).collect();
    if let Ok(json) = serde_json::to_string_pretty(&serializable) {
        let _ = std::fs::write(path, json);
    }
}

#[derive(Debug, Clone, Copy)]
struct TorrentProgressTracker {
    started_at_ms: u64,
    last_progress_at_ms: Option<u64>,
    last_piece_at_ms: Option<u64>,
    seeding_started_at_ms: Option<u64>,
    last_downloaded_bytes: u64,
    last_fetched_bytes: u64,
    last_uploaded_bytes: u64,
    last_logged_live_peers: u32,
    last_logged_dead_peers: u32,
    last_logged_not_needed_peers: u32,
    last_logged_total_errors: u32,
    last_upload_activity_at_ms: Option<u64>,
    last_upload_stall_log_at_ms: Option<u64>,
}

impl TorrentProgressTracker {
    fn new(now_ms: u64, downloaded_bytes: u64, fetched_bytes: u64) -> Self {
        Self {
            started_at_ms: now_ms,
            last_progress_at_ms: if downloaded_bytes > 0 || fetched_bytes > 0 {
                Some(now_ms)
            } else {
                None
            },
            last_piece_at_ms: if downloaded_bytes > 0 {
                Some(now_ms)
            } else {
                None
            },
            seeding_started_at_ms: None,
            last_downloaded_bytes: downloaded_bytes,
            last_fetched_bytes: fetched_bytes,
            last_uploaded_bytes: 0,
            last_logged_live_peers: 0,
            last_logged_dead_peers: 0,
            last_logged_not_needed_peers: 0,
            last_logged_total_errors: 0,
            last_upload_activity_at_ms: None,
            last_upload_stall_log_at_ms: None,
        }
    }
}

#[derive(Debug, Clone)]
struct CreatedTorrentCache {
    torrent_bytes: Vec<u8>,
    output_folder: PathBuf,
}

#[derive(Debug, Clone, Default)]
struct CachedFailureProbe {
    last_probed_at_ms: u64,
    in_flight: bool,
    connection_timeout: u32,
    connection_refused: u32,
    invalid_or_unreachable: u32,
    nat_or_firewall: u32,
    handshake_or_disconnect_from_probe: u32,
    last_probe_summary: Option<String>,
}

fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy)]
struct PeerRateSample {
    fetched_bytes: u64,
    uploaded_bytes: u64,
    sampled_at_ms: u64,
}

struct TorrentManagerInner {
    default_download_dir: PathBuf,
    persistence_dir: PathBuf,
    dht_enabled: bool,
    utp_enabled: bool,
    disable_lsd: bool,
    enable_listener: bool,
    listen_port: Option<u16>,
    seeding_enabled: bool,
    upload_limit_bps: Option<NonZeroU32>,
    user_consented_seed_ids: HashSet<usize>,
    output_folders: HashMap<usize, PathBuf>,
    progress_trackers: HashMap<usize, TorrentProgressTracker>,
    created_torrents: HashMap<String, CreatedTorrentCache>,
    single_file_aliases: Arc<std::sync::RwLock<HashMap<Id20, PathBuf>>>,
    failure_probes: Arc<std::sync::Mutex<HashMap<usize, CachedFailureProbe>>>,
    peer_rate_cache: HashMap<(usize, String), PeerRateSample>,
    nat_report: Option<NatTraversalReport>,
    nat_gateway: Option<std::net::Ipv4Addr>,
    nat_local_ip: Option<std::net::Ipv4Addr>,
    upnp_control: Option<String>,
    manual_peers: HashMap<usize, Vec<ManualPeerInfo>>,
    session: Option<Arc<Session>>,
    session_error: Option<String>,
}

impl Default for TorrentManagerInner {
    fn default() -> Self {
        let base_tmp = std::env::temp_dir().join("ShadowShare");
        Self {
            default_download_dir: base_tmp.join("Torrents"),
            persistence_dir: base_tmp.join("torrent_session"),
            dht_enabled: true,
            utp_enabled: false,
            disable_lsd: false,
            enable_listener: true,
            listen_port: None,
            seeding_enabled: false,
            upload_limit_bps: NonZeroU32::new(1024 * 1024),
            user_consented_seed_ids: HashSet::new(),
            output_folders: HashMap::new(),
            progress_trackers: HashMap::new(),
            created_torrents: HashMap::new(),
            single_file_aliases: Arc::new(std::sync::RwLock::new(HashMap::new())),
            failure_probes: Arc::new(std::sync::Mutex::new(HashMap::new())),
            peer_rate_cache: HashMap::new(),
            nat_report: None,
            nat_gateway: None,
            nat_local_ip: None,
            upnp_control: None,
            manual_peers: HashMap::new(),
            session: None,
            session_error: None,
        }
    }
}

pub struct TorrentManager {
    inner: Arc<Mutex<TorrentManagerInner>>,
}

impl Default for TorrentManager {
    fn default() -> Self {
        Self::new()
    }
}

impl TorrentManager {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(TorrentManagerInner::default())),
        }
    }

    #[cfg(test)]
    pub fn new_for_test(
        default_download_dir: PathBuf,
        persistence_dir: PathBuf,
        listen_port: Option<u16>,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(TorrentManagerInner {
                default_download_dir,
                persistence_dir,
                dht_enabled: false,
                utp_enabled: false,
                disable_lsd: true,
                enable_listener: listen_port.is_some(),
                listen_port,
                seeding_enabled: false,
                upload_limit_bps: None,
                user_consented_seed_ids: HashSet::new(),
                output_folders: HashMap::new(),
                progress_trackers: HashMap::new(),
                created_torrents: HashMap::new(),
                single_file_aliases: Arc::new(std::sync::RwLock::new(HashMap::new())),
                failure_probes: Arc::new(std::sync::Mutex::new(HashMap::new())),
                peer_rate_cache: HashMap::new(),
                nat_report: None,
                nat_gateway: None,
                nat_local_ip: None,
                upnp_control: None,
                manual_peers: HashMap::new(),
                session: None,
                session_error: None,
            })),
        }
    }

    pub async fn configure_storage(&self, default_download_dir: PathBuf, persistence_dir: PathBuf) {
        let _ = std::fs::create_dir_all(&default_download_dir);
        let _ = std::fs::create_dir_all(&persistence_dir);
        let loaded_aliases = load_single_file_aliases(&persistence_dir);
        let mut guard = self.inner.lock().await;
        guard.default_download_dir = default_download_dir;
        guard.persistence_dir = persistence_dir;
        if let Ok(mut map) = guard.single_file_aliases.write() {
            for (k, v) in loaded_aliases {
                map.entry(k).or_insert(v);
            }
        }
    }

    pub async fn ensure_session(&self) -> Result<Arc<Session>, String> {
        let (
            existing,
            download_dir,
            persistence_dir,
            dht_enabled,
            utp_enabled,
            disable_lsd,
            enable_listener,
            listen_port,
            upload_limit_bps,
            single_file_aliases,
        ) = {
            let guard = self.inner.lock().await;
            (
                guard.session.clone(),
                guard.default_download_dir.clone(),
                guard.persistence_dir.clone(),
                guard.dht_enabled,
                guard.utp_enabled,
                guard.disable_lsd,
                guard.enable_listener,
                guard.listen_port,
                guard.upload_limit_bps,
                Arc::clone(&guard.single_file_aliases),
            )
        };

        if let Some(session) = existing {
            return Ok(session);
        }

        validate_destination_folder(&download_dir)?;
        std::fs::create_dir_all(&persistence_dir)
            .map_err(|err| format!("Failed to prepare torrent persistence directory: {err}"))?;

        let saved_port_file = persistence_dir.join("listen_port.txt");
        let saved_port = if enable_listener && listen_port.is_none() {
            std::fs::read_to_string(&saved_port_file)
                .ok()
                .and_then(|s| s.trim().parse::<u16>().ok())
                .filter(|&p| p >= 1024)
        } else {
            None
        };

        let build_opts = |ipv4_only_fallback: bool, preferred_port: Option<u16>| {
            let dht_cfg = if dht_enabled {
                let mut cfg = librqbit::DhtSessionConfig::default();
                cfg.bootstrap_addrs = Some(
                    STANDARD_DHT_BOOTSTRAPS
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect(),
                );
                cfg.persistence = Some(DhtPersistenceConfig {
                    dump_interval: None,
                    config_filename: Some(persistence_dir.join("dht.json")),
                });
                Some(cfg)
            } else {
                None
            };

            let listener_mode = if utp_enabled {
                ListenerMode::TcpAndUtp
            } else {
                ListenerMode::TcpOnly
            };

            let listen = if enable_listener {
                if let Some(port) = listen_port {
                    Some(ListenerOptions {
                        mode: listener_mode,
                        listen_addr: std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                        enable_upnp_port_forwarding: false,
                        ..Default::default()
                    })
                } else if ipv4_only_fallback {
                    Some(ListenerOptions {
                        mode: listener_mode,
                        listen_addr: std::net::SocketAddr::from((
                            [0, 0, 0, 0],
                            preferred_port.unwrap_or(0),
                        )),
                        enable_upnp_port_forwarding: true,
                        ipv4_only: true,
                        ..Default::default()
                    })
                } else {
                    Some(ListenerOptions {
                        mode: listener_mode,
                        listen_addr: (std::net::Ipv6Addr::UNSPECIFIED, preferred_port.unwrap_or(0))
                            .into(),
                        enable_upnp_port_forwarding: true,
                        ..Default::default()
                    })
                }
            } else {
                None
            };

            SessionOptions {
                dht: dht_cfg,
                fastresume: true,
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(persistence_dir.clone()),
                }),
                listen,
                connect: Some(ConnectionOptions {
                    enable_tcp: true,
                    peer_opts: Some(PeerConnectionOptions {
                        connect_timeout: Some(std::time::Duration::from_secs(15)),
                        // Must exceed librqbit's default 120s keep-alive interval so slow/paused
                        // remote downloaders are not disconnected mid-transfer after 15s of silence.
                        read_write_timeout: Some(std::time::Duration::from_secs(180)),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                default_storage_factory: Some(
                    SingleFileAliasStorageFactory {
                        aliases: Arc::clone(&single_file_aliases),
                    }
                    .boxed(),
                ),
                ratelimits: LimitsConfig {
                    upload_bps: upload_limit_bps,
                    download_bps: None,
                },
                disable_local_service_discovery: disable_lsd,
                ipv4_only: ipv4_only_fallback,
                client_name_and_version: Some("SHADOWSHARE/0.1.0".to_string()),
                ..Default::default()
            }
        };

        let session_result =
            match Session::new_with_opts(download_dir.clone(), build_opts(false, saved_port)).await
            {
                Ok(session) => Ok(session),
                Err(_) if saved_port.is_some() => {
                    // Saved port may be occupied; retry with ephemeral port [::]:0
                    match Session::new_with_opts(download_dir.clone(), build_opts(false, None))
                        .await
                    {
                        Ok(session) => Ok(session),
                        Err(first_err) if enable_listener && listen_port.is_none() => {
                            match Session::new_with_opts(download_dir, build_opts(true, None)).await
                            {
                                Ok(session) => Ok(session),
                                Err(_) => Err(first_err),
                            }
                        }
                        Err(err) => Err(err),
                    }
                }
                Err(first_err) if enable_listener && listen_port.is_none() => {
                    match Session::new_with_opts(download_dir, build_opts(true, None)).await {
                        Ok(session) => Ok(session),
                        Err(_) => Err(first_err),
                    }
                }
                Err(err) => Err(err),
            };

        match session_result {
            Ok(session) => {
                if enable_listener && listen_port.is_none() {
                    if let Some(addr) = session.listen_addr() {
                        let _ = std::fs::write(&saved_port_file, addr.port().to_string());
                    }
                }
                let mut guard = self.inner.lock().await;
                if let Some(already) = &guard.session {
                    return Ok(Arc::clone(already));
                }
                guard.session = Some(Arc::clone(&session));
                guard.session_error = None;
                Ok(session)
            }
            Err(err) => {
                let msg = format!("Failed to initialize BitTorrent session: {err}");
                let mut guard = self.inner.lock().await;
                guard.session_error = Some(msg.clone());
                Err(msg)
            }
        }
    }

    pub async fn initialize_session(&self) -> Result<TorrentEngineSnapshot, String> {
        let _ = self.ensure_session().await?;
        Ok(self.snapshot().await)
    }

    pub async fn inspect_magnet(&self, magnet_uri: &str) -> Result<TorrentMetadataPreview, String> {
        let (_, preview) = validate_magnet_uri(magnet_uri)?;
        Ok(preview)
    }

    pub async fn inspect_torrent_file(
        &self,
        file_path: &Path,
    ) -> Result<TorrentMetadataPreview, String> {
        let bytes = tokio::fs::read(file_path)
            .await
            .map_err(|err| format!("Failed to read .torrent file: {err}"))?;
        validate_torrent_bytes(&bytes)
    }

    pub async fn inspect_create_torrent_source(
        &self,
        source_path: &Path,
    ) -> Result<CreateTorrentSourcePreview, String> {
        let path_owned = source_path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let (clean_path, name, is_directory, file_count, total_size_bytes) =
                validate_create_torrent_source(&path_owned)?;
            let recommended_piece_length_bytes = recommend_piece_length(total_size_bytes);
            Ok(CreateTorrentSourcePreview {
                source_path: clean_path.to_string_lossy().into_owned(),
                name,
                is_directory,
                file_count,
                total_size_bytes,
                recommended_piece_length_bytes,
            })
        })
        .await
        .map_err(|err| format!("Failed to inspect source path: {err}"))?
    }

    pub async fn create_torrent_package(
        &self,
        source_path: &Path,
        custom_name: Option<String>,
        piece_length_bytes: Option<u32>,
        raw_trackers: Vec<String>,
    ) -> Result<CreatedTorrentInfo, String> {
        let path_owned = source_path.to_path_buf();
        let (clean_path, default_name, _is_dir, file_count, total_size_bytes) =
            tokio::task::spawn_blocking(move || validate_create_torrent_source(&path_owned))
                .await
                .map_err(|err| format!("Failed to inspect source path: {err}"))??;

        let effective_name = match custom_name {
            Some(ref raw) if !raw.trim().is_empty() => sanitize_filename(raw.trim())?,
            _ => default_name,
        };
        let piece_length = validate_piece_length(piece_length_bytes, total_size_bytes)?;
        let trackers = validate_tracker_urls(&raw_trackers)?;

        let spawner = BlockingSpawner::new(4);
        let mut created = create_torrent(
            &clean_path,
            CreateTorrentOptions {
                name: Some(&effective_name),
                trackers: trackers.clone(),
                piece_length: Some(piece_length),
            },
            &spawner,
        )
        .await
        .map_err(|err| format!("Failed to create torrent: {err}"))?;

        if trackers.is_empty() {
            // Omit empty announce and announce-list fields for clean trackerless BEP-3 metadata.
            created.meta.announce = None;
            created.meta.announce_list = Vec::new();
        } else {
            // Populate primary tracker in `announce` and each tracker as a tier in `announce-list`.
            created.meta.announce = Some(trackers[0].as_bytes().to_vec().into());
            created.meta.announce_list = trackers
                .iter()
                .map(|t| vec![t.as_bytes().to_vec().into()])
                .collect();
        }

        let torrent_bytes = created
            .as_bytes()
            .map_err(|err| format!("Failed to serialize .torrent metadata: {err}"))?
            .to_vec();
        let info_hash_id = created.info_hash();
        let info_hash = info_hash_id.as_string();
        let output_folder = created.output_folder.clone();

        let mut magnet_uri = created.as_magnet().to_string();
        let encoded_dn: String = effective_name
            .bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    (b as char).to_string()
                }
                b' ' => "+".to_string(),
                _ => format!("%{b:02X}"),
            })
            .collect();
        if !magnet_uri.contains("&dn=") {
            if let Some(tr_pos) = magnet_uri.find("&tr=") {
                magnet_uri.insert_str(tr_pos, &format!("&dn={encoded_dn}"));
            } else {
                magnet_uri.push_str(&format!("&dn={encoded_dn}"));
            }
        }

        {
            let mut guard = self.inner.lock().await;
            guard.created_torrents.insert(
                info_hash.clone(),
                CreatedTorrentCache {
                    torrent_bytes,
                    output_folder: output_folder.clone(),
                },
            );
            if !_is_dir {
                let persistence_dir = guard.persistence_dir.clone();
                if let Ok(mut map) = guard.single_file_aliases.write() {
                    map.insert(info_hash_id, clean_path.clone());
                    persist_single_file_aliases(&persistence_dir, &map);
                }
            }
        }

        Ok(CreatedTorrentInfo {
            info_hash,
            name: effective_name,
            source_path: clean_path.to_string_lossy().into_owned(),
            output_folder: output_folder.to_string_lossy().into_owned(),
            total_size_bytes,
            file_count,
            piece_length_bytes: piece_length,
            trackers,
            magnet_uri,
        })
    }

    pub async fn save_created_torrent_file(
        &self,
        info_hash: &str,
        destination_path: &Path,
    ) -> Result<String, String> {
        let dest = validate_save_torrent_path(destination_path)?;
        let torrent_bytes = {
            let guard = self.inner.lock().await;
            guard
                .created_torrents
                .get(info_hash)
                .map(|c| c.torrent_bytes.clone())
                .ok_or_else(|| {
                    "Created torrent data is no longer in memory. Please generate it again."
                        .to_string()
                })?
        };
        tokio::fs::write(&dest, torrent_bytes)
            .await
            .map_err(|err| format!("Failed to write .torrent file: {err}"))?;
        Ok(dest.to_string_lossy().into_owned())
    }

    pub async fn start_seeding_created_torrent(
        &self,
        info_hash: &str,
    ) -> Result<TorrentRecord, String> {
        let cached = {
            let guard = self.inner.lock().await;
            guard
                .created_torrents
                .get(info_hash)
                .cloned()
                .ok_or_else(|| {
                    "Created torrent data is no longer in memory. Please generate it again."
                        .to_string()
                })?
        };

        let session = self.ensure_session().await?;
        let opts = AddTorrentOptions {
            paused: false,
            overwrite: true,
            output_folder: Some(cached.output_folder.to_string_lossy().into_owned()),
            ..Default::default()
        };

        let response = session
            .add_torrent(AddTorrent::from_bytes(cached.torrent_bytes), Some(opts))
            .await
            .map_err(|err| format!("Failed to start sharing torrent: {err}"))?;

        let handle = response.into_handle().ok_or_else(|| {
            "Unexpected list-only response while starting torrent share.".to_string()
        })?;
        let id = handle.id();
        let mut guard = self.inner.lock().await;
        guard.user_consented_seed_ids.insert(id);
        guard
            .output_folders
            .insert(id, cached.output_folder.clone());
        let tracker = guard
            .progress_trackers
            .entry(id)
            .or_insert_with(|| TorrentProgressTracker::new(current_epoch_ms(), 0, 0));
        Ok(build_torrent_record(
            id,
            &handle,
            &cached.output_folder,
            true,
            Some(session.as_ref()),
            tracker,
        ))
    }

    pub async fn start_magnet_download(
        &self,
        magnet_uri: &str,
        output_folder: Option<PathBuf>,
    ) -> Result<TorrentRecord, String> {
        let _ = validate_magnet_uri(magnet_uri)?;
        let session = self.ensure_session().await?;
        let dest = self.resolve_output_folder(output_folder).await?;

        let opts = AddTorrentOptions {
            overwrite: false,
            output_folder: Some(dest.to_string_lossy().into_owned()),
            ..Default::default()
        };

        let response = session
            .add_torrent(AddTorrent::from_url(magnet_uri.trim()), Some(opts))
            .await
            .map_err(|err| format!("Failed to add magnet torrent: {err}"))?;

        let handle = response
            .into_handle()
            .ok_or_else(|| "Unexpected list-only response while adding magnet.".to_string())?;
        let mut guard = self.inner.lock().await;
        let id = handle.id();
        guard.output_folders.insert(id, dest.clone());
        let allow_seed = guard.seeding_enabled;
        let tracker = guard
            .progress_trackers
            .entry(id)
            .or_insert_with(|| TorrentProgressTracker::new(current_epoch_ms(), 0, 0));
        Ok(build_torrent_record(
            id,
            &handle,
            &dest,
            allow_seed,
            Some(session.as_ref()),
            tracker,
        ))
    }

    pub async fn start_torrent_file_download(
        &self,
        file_path: &Path,
        output_folder: Option<PathBuf>,
    ) -> Result<TorrentRecord, String> {
        let bytes = tokio::fs::read(file_path)
            .await
            .map_err(|err| format!("Failed to read .torrent file: {err}"))?;
        let _ = validate_torrent_bytes(&bytes)?;

        let session = self.ensure_session().await?;
        let dest = self.resolve_output_folder(output_folder).await?;

        let opts = AddTorrentOptions {
            overwrite: false,
            output_folder: Some(dest.to_string_lossy().into_owned()),
            ..Default::default()
        };

        let response = session
            .add_torrent(AddTorrent::from_bytes(bytes), Some(opts))
            .await
            .map_err(|err| format!("Failed to start torrent download: {err}"))?;

        let handle = response
            .into_handle()
            .ok_or_else(|| "Unexpected list-only response while adding .torrent.".to_string())?;
        let mut guard = self.inner.lock().await;
        let id = handle.id();
        guard.output_folders.insert(id, dest.clone());
        let allow_seed = guard.seeding_enabled;
        let tracker = guard
            .progress_trackers
            .entry(id)
            .or_insert_with(|| TorrentProgressTracker::new(current_epoch_ms(), 0, 0));
        Ok(build_torrent_record(
            id,
            &handle,
            &dest,
            allow_seed,
            Some(session.as_ref()),
            tracker,
        ))
    }

    #[cfg(test)]
    pub async fn start_torrent_bytes_with_peers_for_test(
        &self,
        bytes: Vec<u8>,
        output_folder: PathBuf,
        initial_peers: Option<Vec<std::net::SocketAddr>>,
        overwrite: bool,
    ) -> Result<TorrentRecord, String> {
        let _ = validate_torrent_bytes(&bytes)?;
        let session = self.ensure_session().await?;
        let dest = validate_destination_folder(&output_folder)?;
        let opts = AddTorrentOptions {
            overwrite,
            output_folder: Some(dest.to_string_lossy().into_owned()),
            initial_peers,
            disable_trackers: true,
            ..Default::default()
        };
        let response = session
            .add_torrent(AddTorrent::from_bytes(bytes), Some(opts))
            .await
            .map_err(|err| format!("Failed to start test torrent: {err}"))?;
        let handle = response
            .into_handle()
            .ok_or_else(|| "Unexpected list-only response.".to_string())?;
        let mut guard = self.inner.lock().await;
        let id = handle.id();
        guard.output_folders.insert(id, dest.clone());
        let tracker = guard
            .progress_trackers
            .entry(id)
            .or_insert_with(|| TorrentProgressTracker::new(current_epoch_ms(), 0, 0));
        Ok(build_torrent_record(
            id,
            &handle,
            &dest,
            true,
            Some(session.as_ref()),
            tracker,
        ))
    }

    pub async fn pause_torrent(&self, id: usize) -> Result<TorrentRecord, String> {
        let session = self.ensure_session().await?;
        let handle = session
            .get(TorrentIdOrHash::Id(id))
            .ok_or_else(|| format!("Torrent #{id} not found."))?;
        session
            .pause(&handle)
            .await
            .map_err(|err| format!("Failed to pause torrent: {err}"))?;

        let mut guard = self.inner.lock().await;
        guard.user_consented_seed_ids.remove(&id);
        let default_dir = guard
            .output_folders
            .get(&id)
            .cloned()
            .unwrap_or_else(|| guard.default_download_dir.clone());
        let seeding_enabled = guard.seeding_enabled;
        let tracker = guard
            .progress_trackers
            .entry(id)
            .or_insert_with(|| TorrentProgressTracker::new(current_epoch_ms(), 0, 0));

        Ok(build_torrent_record(
            id,
            &handle,
            &default_dir,
            seeding_enabled,
            Some(session.as_ref()),
            tracker,
        ))
    }

    pub async fn resume_torrent(&self, id: usize) -> Result<TorrentRecord, String> {
        let session = self.ensure_session().await?;
        let handle = session
            .get(TorrentIdOrHash::Id(id))
            .ok_or_else(|| format!("Torrent #{id} not found."))?;

        let stats = handle.stats();
        {
            let mut guard = self.inner.lock().await;
            if stats.finished {
                // Explicit user resume on a completed torrent grants seeding consent for it.
                guard.user_consented_seed_ids.insert(id);
            }
        }

        session
            .unpause(&handle)
            .await
            .map_err(|err| format!("Failed to resume torrent: {err}"))?;

        let mut guard = self.inner.lock().await;
        let out_dir = guard
            .output_folders
            .get(&id)
            .cloned()
            .unwrap_or_else(|| guard.default_download_dir.clone());
        let allow_seed = guard.seeding_enabled || guard.user_consented_seed_ids.contains(&id);
        let tracker = guard
            .progress_trackers
            .entry(id)
            .or_insert_with(|| TorrentProgressTracker::new(current_epoch_ms(), 0, 0));
        Ok(build_torrent_record(
            id,
            &handle,
            &out_dir,
            allow_seed,
            Some(session.as_ref()),
            tracker,
        ))
    }

    pub async fn remove_torrent(&self, id: usize, delete_files: bool) -> Result<(), String> {
        let session = self.ensure_session().await?;
        let removed_info_hash = session.get(TorrentIdOrHash::Id(id)).map(|h| h.info_hash());
        session
            .delete(TorrentIdOrHash::Id(id), delete_files)
            .await
            .map_err(|err| format!("Failed to remove torrent: {err}"))?;
        let mut guard = self.inner.lock().await;
        guard.user_consented_seed_ids.remove(&id);
        guard.output_folders.remove(&id);
        guard.progress_trackers.remove(&id);
        guard.manual_peers.remove(&id);
        if let Some(ih) = removed_info_hash {
            let persistence_dir = guard.persistence_dir.clone();
            if let Ok(mut map) = guard.single_file_aliases.write()
                && map.remove(&ih).is_some()
            {
                persist_single_file_aliases(&persistence_dir, &map);
            }
        }
        if let Ok(mut probes) = guard.failure_probes.lock() {
            probes.remove(&id);
        }
        Ok(())
    }

    pub async fn refresh_torrent_peers(&self, id: usize) -> Result<TorrentRecord, String> {
        let session = self.ensure_session().await?;
        let handle = session
            .get(TorrentIdOrHash::Id(id))
            .ok_or_else(|| format!("Torrent #{id} not found."))?;

        let stats = handle.stats();
        if matches!(stats.state, TorrentStatsState::Live) && !stats.finished {
            let _ = session.pause(&handle).await;
            tokio::time::sleep(std::time::Duration::from_millis(120)).await;
            session
                .unpause(&handle)
                .await
                .map_err(|err| format!("Failed to refresh peer discovery: {err}"))?;
        }

        let mut guard = self.inner.lock().await;
        if let Ok(mut probes) = guard.failure_probes.lock() {
            probes.remove(&id);
        }
        let out_dir = guard
            .output_folders
            .get(&id)
            .cloned()
            .unwrap_or_else(|| guard.default_download_dir.clone());
        let allow_seed = guard.seeding_enabled || guard.user_consented_seed_ids.contains(&id);
        let tracker = guard
            .progress_trackers
            .entry(id)
            .or_insert_with(|| TorrentProgressTracker::new(current_epoch_ms(), 0, 0));
        Ok(build_torrent_record(
            id,
            &handle,
            &out_dir,
            allow_seed,
            Some(session.as_ref()),
            tracker,
        ))
    }

    pub async fn start_seeding_torrent(&self, id: usize) -> Result<TorrentRecord, String> {
        self.resume_torrent(id).await
    }

    pub async fn stop_seeding_torrent(&self, id: usize) -> Result<TorrentRecord, String> {
        self.pause_torrent(id).await
    }

    pub async fn set_seeding_enabled(&self, enabled: bool) -> TorrentEngineSnapshot {
        {
            let mut guard = self.inner.lock().await;
            guard.seeding_enabled = enabled;
        }
        self.snapshot().await
    }

    pub async fn set_utp_enabled(&self, enabled: bool) -> Result<TorrentEngineSnapshot, String> {
        let (changed, old_session, consented_hashes) = {
            let mut guard = self.inner.lock().await;
            if guard.utp_enabled == enabled {
                (false, None, HashSet::new())
            } else {
                guard.utp_enabled = enabled;
                guard.nat_report = None;
                let old_session = guard.session.take();
                let hashes: HashSet<Id20> = if let Some(ref s) = old_session {
                    s.with_torrents(|iter| {
                        iter.filter(|(id, _)| guard.user_consented_seed_ids.contains(id))
                            .map(|(_, handle)| handle.info_hash())
                            .collect()
                    })
                } else {
                    HashSet::new()
                };
                guard.user_consented_seed_ids.clear();
                (true, old_session, hashes)
            }
        };

        eprintln!(
            "[SHADOWSHARE-TORRENT] event=set_utp_enabled enabled={} restarted_session={}",
            enabled,
            changed && old_session.is_some()
        );

        if let Some(s) = old_session {
            s.stop().await;
            drop(s);
            tokio::time::sleep(std::time::Duration::from_millis(120)).await;
            let new_session = self.ensure_session().await?;
            if !consented_hashes.is_empty() {
                let to_unpause: Vec<(usize, Arc<ManagedTorrent>)> =
                    new_session.with_torrents(|iter| {
                        iter.filter(|(_, h)| consented_hashes.contains(&h.info_hash()))
                            .map(|(id, h)| (id, h.clone()))
                            .collect()
                    });
                {
                    let mut guard = self.inner.lock().await;
                    for (id, _) in &to_unpause {
                        guard.user_consented_seed_ids.insert(*id);
                    }
                }
                for (_, h) in to_unpause {
                    let _ = new_session.unpause(&h).await;
                }
            }
        }

        Ok(self.snapshot().await)
    }

    pub async fn set_upload_limit_bps(
        &self,
        limit_bps: Option<u64>,
    ) -> Result<TorrentEngineSnapshot, String> {
        let parsed_limit = match limit_bps {
            None | Some(0) => None,
            Some(v) => {
                // Clamp non-zero limits above the 16 KiB BitTorrent chunk size so
                // governor's Quota::per_second never fails with InsufficientCapacity.
                let clamped = v.max(MIN_UPLOAD_LIMIT_BPS).min(u32::MAX as u64) as u32;
                NonZeroU32::new(clamped)
            }
        };

        eprintln!(
            "[SHADOWSHARE-TORRENT] event=set_upload_limit requested={:?} applied={:?}",
            limit_bps,
            parsed_limit.map(|v| v.get())
        );

        let session = {
            let mut guard = self.inner.lock().await;
            guard.upload_limit_bps = parsed_limit;
            guard.session.clone()
        };

        if let Some(s) = session {
            s.ratelimits.set_upload_bps(parsed_limit);
        }

        Ok(self.snapshot().await)
    }

    pub async fn pause_all_seeding(&self) -> Result<TorrentEngineSnapshot, String> {
        let session = {
            let mut guard = self.inner.lock().await;
            guard.seeding_enabled = false;
            guard.user_consented_seed_ids.clear();
            guard.session.clone()
        };

        if let Some(s) = session {
            let handles: Vec<Arc<ManagedTorrent>> = s.with_torrents(|iter| {
                iter.filter_map(|(_, h)| {
                    let st = h.stats();
                    if st.finished && matches!(st.state, TorrentStatsState::Live) {
                        Some(h.clone())
                    } else {
                        None
                    }
                })
                .collect()
            });
            for handle in handles {
                let _ = s.pause(&handle).await;
            }
        }

        Ok(self.snapshot().await)
    }

    pub async fn resume_all_seeding(&self) -> Result<TorrentEngineSnapshot, String> {
        let session = {
            let guard = self.inner.lock().await;
            guard.session.clone()
        };

        if let Some(s) = session {
            let handles: Vec<(usize, Arc<ManagedTorrent>)> = s.with_torrents(|iter| {
                iter.filter_map(|(id, h)| {
                    let st = h.stats();
                    if st.finished && matches!(st.state, TorrentStatsState::Paused) {
                        Some((id, h.clone()))
                    } else {
                        None
                    }
                })
                .collect()
            });

            {
                let mut guard = self.inner.lock().await;
                for (id, _) in &handles {
                    guard.user_consented_seed_ids.insert(*id);
                }
            }

            for (_, handle) in handles {
                let _ = s.unpause(&handle).await;
            }
        }

        Ok(self.snapshot().await)
    }

    pub async fn get_torrent_peers(&self, id: usize) -> Result<TorrentPeersSnapshot, String> {
        let session = {
            let guard = self.inner.lock().await;
            guard.session.clone()
        }
        .ok_or_else(|| "BitTorrent session is not active.".to_string())?;

        let handle = session
            .get(TorrentIdOrHash::Id(id))
            .ok_or_else(|| format!("Torrent #{id} not found."))?;

        let stats = handle.stats();
        let torrent_name = handle
            .name()
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| format!("Torrent #{id}"));

        let Some(live) = handle.live() else {
            let manual_list = self
                .inner
                .lock()
                .await
                .manual_peers
                .get(&id)
                .cloned()
                .unwrap_or_default();
            return Ok(TorrentPeersSnapshot {
                torrent_id: id,
                torrent_name,
                connected_peers: 0,
                discovered_peers: 0,
                connecting_peers: 0,
                failed_peers: 0,
                connected_seeders: 0,
                connected_downloaders: 0,
                live_tcp_peers: 0,
                live_utp_peers: 0,
                download_speed_bps: 0,
                upload_speed_bps: 0,
                peers: Vec::new(),
                manual_peers: manual_list,
            });
        };

        let agg = &live.stats_snapshot().peer_stats;
        let connected_downloaders = agg.live.saturating_sub(agg.live_seeders);
        let download_speed_bps = stats
            .live
            .as_ref()
            .map(|l| l.download_speed.as_bytes())
            .unwrap_or(0);
        let upload_speed_bps = stats
            .live
            .as_ref()
            .map(|l| l.upload_speed.as_bytes())
            .unwrap_or(0);

        let filter = serde_json::from_str(r#"{"state":"all"}"#)
            .map_err(|err| format!("Failed to construct peer filter: {err}"))?;
        let pss = live.per_peer_stats_snapshot(filter);
        let val = serde_json::to_value(&pss)
            .map_err(|err| format!("Failed to serialize peer stats: {err}"))?;

        let now_ms = current_epoch_ms();
        let mut raw_entries: Vec<(String, serde_json::Value)> = val
            .get("peers")
            .and_then(|v| v.as_object())
            .map(|obj| obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();

        // Sort deterministically: live -> connecting -> queued -> not needed -> dead
        raw_entries.sort_by(|(addr_a, a), (addr_b, b)| {
            let rank = |s: &str| match s {
                "live" => 0u8,
                "connecting" => 1,
                "queued" => 2,
                "not needed" => 3,
                _ => 4,
            };
            let sa = a.get("state").and_then(|v| v.as_str()).unwrap_or("dead");
            let sb = b.get("state").and_then(|v| v.as_str()).unwrap_or("dead");
            rank(sa).cmp(&rank(sb)).then_with(|| addr_a.cmp(addr_b))
        });

        let mut guard = self.inner.lock().await;
        let mut live_addrs = HashSet::new();
        for (addr_k, ps) in &raw_entries {
            if ps.get("state").and_then(|v| v.as_str()) == Some("live") {
                live_addrs.insert(addr_k.clone());
            }
        }
        let mut peers = Vec::with_capacity(raw_entries.len().min(200));

        for (idx, (addr_key, ps)) in raw_entries.into_iter().take(200).enumerate() {
            let state = ps
                .get("state")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string();
            let connection_type = ps
                .get("conn_kind")
                .and_then(|v| v.as_str())
                .map(|s| s.to_ascii_uppercase());
            let client_name = ps
                .get("client_name")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            let counters = ps.get("counters");
            let downloaded_bytes = counters
                .and_then(|c| c.get("fetched_bytes"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let uploaded_bytes = counters
                .and_then(|c| c.get("uploaded_bytes"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let verified_pieces = counters
                .and_then(|c| c.get("downloaded_and_checked_pieces"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as u32;
            let connection_attempts = counters
                .and_then(|c| c.get("connection_attempts"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as u32;
            let errors = counters
                .and_then(|c| c.get("errors"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as u32;

            let cache_key = (id, addr_key);
            let (dl_bps, up_bps) = if let Some(prev) = guard.peer_rate_cache.get(&cache_key) {
                let dt_ms = now_ms.saturating_sub(prev.sampled_at_ms);
                if dt_ms >= 200 {
                    let d_down = downloaded_bytes.saturating_sub(prev.fetched_bytes);
                    let d_up = uploaded_bytes.saturating_sub(prev.uploaded_bytes);
                    (
                        d_down.saturating_mul(1000) / dt_ms,
                        d_up.saturating_mul(1000) / dt_ms,
                    )
                } else {
                    (0, 0)
                }
            } else {
                (0, 0)
            };

            guard.peer_rate_cache.insert(
                cache_key,
                PeerRateSample {
                    fetched_bytes: downloaded_bytes,
                    uploaded_bytes,
                    sampled_at_ms: now_ms,
                },
            );

            peers.push(GlobalPeerInfo {
                peer_label: format!("Peer #{}", idx + 1),
                state,
                connection_type,
                client_name,
                country: None, // librqbit does not expose IP geolocation
                downloaded_bytes,
                uploaded_bytes,
                download_speed_bps: dl_bps,
                upload_speed_bps: up_bps,
                verified_pieces,
                connection_attempts,
                errors,
            });
        }

        let manual_peers = guard
            .manual_peers
            .get(&id)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|mut m| {
                m.connected = live_addrs.contains(&m.peer_addr);
                m
            })
            .collect();

        Ok(TorrentPeersSnapshot {
            torrent_id: id,
            torrent_name,
            connected_peers: agg.live,
            discovered_peers: agg.seen,
            connecting_peers: agg.connecting,
            failed_peers: agg.dead,
            connected_seeders: agg.live_seeders,
            connected_downloaders,
            live_tcp_peers: agg.live_tcp,
            live_utp_peers: agg.live_utp,
            download_speed_bps,
            upload_speed_bps,
            peers,
            manual_peers,
        })
    }

    pub async fn add_manual_peer(
        &self,
        id: usize,
        raw_addr: &str,
    ) -> Result<TorrentPeersSnapshot, String> {
        let sa: std::net::SocketAddr = raw_addr
            .trim()
            .parse()
            .map_err(|_| "Invalid peer address. Use IP:port (for example, 203.0.113.10:55470 or [2001:db8::1]:55470).".to_string())?;
        if sa.port() == 0 {
            return Err("Peer port must be between 1 and 65535.".to_string());
        }
        if sa.ip().is_unspecified() {
            return Err("Peer IP address cannot be unspecified (0.0.0.0 or ::).".to_string());
        }

        let session = self.ensure_session().await?;
        let handle = session
            .get(TorrentIdOrHash::Id(id))
            .ok_or_else(|| format!("Torrent #{id} not found."))?;

        let probe_status = match tokio::time::timeout(
            std::time::Duration::from_secs(3),
            tokio::net::TcpStream::connect(sa),
        )
        .await
        {
            Ok(Ok(_)) => "TCP reachable (manual peer recorded)".to_string(),
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                "TCP connection refused by peer".to_string()
            }
            Ok(Err(e)) => format!("TCP unreachable ({})", e.kind()),
            Err(_) => "TCP connection timed out (3s)".to_string(),
        };

        let addr_str = sa.to_string();
        let mut live_connected = false;
        if let Some(live) = handle.live() {
            if let Ok(filter) = serde_json::from_str(r#"{"state":"live"}"#) {
                let pss = live.per_peer_stats_snapshot(filter);
                if let Ok(val) = serde_json::to_value(&pss) {
                    if let Some(obj) = val.get("peers").and_then(|v| v.as_object()) {
                        live_connected = obj.contains_key(&addr_str);
                    }
                }
            }
        }

        {
            let mut guard = self.inner.lock().await;
            let list = guard.manual_peers.entry(id).or_default();
            list.retain(|item| item.peer_addr != addr_str);
            list.push(ManualPeerInfo {
                peer_addr: addr_str,
                probe_status,
                connected: live_connected,
                added_at_ms: current_epoch_ms(),
            });
        }

        self.get_torrent_peers(id).await
    }

    pub async fn snapshot(&self) -> TorrentEngineSnapshot {
        let (
            session,
            default_download_dir,
            persistence_dir,
            dht_enabled,
            utp_enabled,
            seeding_enabled,
            upload_limit_bps,
            session_error,
            consented_ids,
            output_folders,
        ) = {
            let guard = self.inner.lock().await;
            (
                guard.session.clone(),
                guard.default_download_dir.clone(),
                guard.persistence_dir.clone(),
                guard.dht_enabled,
                guard.utp_enabled,
                guard.seeding_enabled,
                guard.upload_limit_bps,
                guard.session_error.clone(),
                guard.user_consented_seed_ids.clone(),
                guard.output_folders.clone(),
            )
        };

        let mut torrents = Vec::new();
        let mut to_auto_pause = Vec::new();

        if let Some(ref s) = session {
            let handles: Vec<(usize, Arc<ManagedTorrent>)> =
                s.with_torrents(|iter| iter.map(|(id, h)| (id, h.clone())).collect());

            let mut guard = self.inner.lock().await;
            let failure_probes = Arc::clone(&guard.failure_probes);
            let now_ms = current_epoch_ms();
            for (id, handle) in handles {
                let allow_seed = seeding_enabled || consented_ids.contains(&id);
                let out_dir = output_folders.get(&id).unwrap_or(&default_download_dir);
                let tracker = guard
                    .progress_trackers
                    .entry(id)
                    .or_insert_with(|| TorrentProgressTracker::new(now_ms, 0, 0));
                let mut record = build_torrent_record(
                    id,
                    &handle,
                    out_dir,
                    allow_seed,
                    Some(s.as_ref()),
                    tracker,
                );
                enrich_failure_diagnostics(&mut record, &handle, &failure_probes);
                let fb = &record.diagnostics.failure_breakdown;
                let tracker_mut = guard
                    .progress_trackers
                    .entry(id)
                    .or_insert_with(|| TorrentProgressTracker::new(now_ms, 0, 0));
                if fb.total_errors > tracker_mut.last_logged_total_errors {
                    tracker_mut.last_logged_total_errors = fb.total_errors;
                    eprintln!(
                        "[SHADOWSHARE-TORRENT] event=peer_errors torrent_id={} total_errors={} handshake_or_disconnect={} timeout={} refused={} nat_or_firewall={}",
                        id,
                        fb.total_errors,
                        fb.handshake_or_disconnect,
                        fb.connection_timeout,
                        fb.connection_refused,
                        fb.nat_or_firewall
                    );
                }
                if !allow_seed
                    && matches!(handle.stats().state, TorrentStatsState::Live)
                    && handle.stats().finished
                {
                    to_auto_pause.push(handle);
                }
                torrents.push(record);
            }
            drop(guard);

            // Enforce no automatic upload/seeding after completion without user consent.
            for handle in to_auto_pause {
                let _ = s.pause(&handle).await;
            }
        }

        torrents.sort_by_key(|t| t.id);

        let nat_report = {
            let guard = self.inner.lock().await;
            guard.nat_report.clone()
        };
        let nat_diagnostics = build_nat_diagnostics(
            session.as_deref(),
            dht_enabled,
            utp_enabled,
            nat_report.as_ref(),
        );

        TorrentEngineSnapshot {
            session_active: session.is_some(),
            default_download_dir: default_download_dir.to_string_lossy().into_owned(),
            persistence_dir: persistence_dir.to_string_lossy().into_owned(),
            dht_enabled,
            utp_enabled,
            seeding_enabled,
            upload_limit_bps: upload_limit_bps.map(|v| v.get() as u64),
            session_error,
            nat_diagnostics,
            torrents,
        }
    }

    pub async fn check_torrent_connectivity(&self) -> Result<NatConnectivityDiagnostics, String> {
        let session = self.ensure_session().await?;
        let (dht_enabled, utp_enabled, existing_report, existing_gw, existing_lip, existing_ctrl) = {
            let guard = self.inner.lock().await;
            (
                guard.dht_enabled,
                guard.utp_enabled,
                guard.nat_report.clone(),
                guard.nat_gateway,
                guard.nat_local_ip,
                guard.upnp_control.clone(),
            )
        };

        let listen_port = session.listen_addr().map(|a| a.port());
        let now_ms = current_epoch_ms();

        // 1. Discover gateway, local IPv4, and global IPv6 address
        let gateway = tokio::task::spawn_blocking(discover_default_gateway_ipv4)
            .await
            .ok()
            .flatten();
        let local_ip = gateway.and_then(detect_local_ipv4_for_gateway);
        let global_ipv6 = tokio::task::spawn_blocking(detect_global_ipv6_address)
            .await
            .ok()
            .flatten();

        // 2. Automatic port mapping (UPnP IGD -> NAT-PMP -> PCP) for TCP and UDP, renewing if near expiry
        let mut active_mappings = Vec::new();
        let mut router_wan_ip: Option<std::net::Ipv4Addr> = None;
        let mut mapping_protocol: Option<String> = None;
        let mut upnp_control = existing_ctrl;

        let needs_remap = existing_report
            .as_ref()
            .map(|r| {
                r.active_mappings.is_empty()
                    || r.active_mappings
                        .iter()
                        .any(|m| m.expires_at_ms <= now_ms.saturating_add(300_000))
            })
            .unwrap_or(true);

        if let Some(port) = listen_port {
            if needs_remap {
                // Remove stale mappings before creating fresh ones if gateway changed
                if let Some(prev) = &existing_report {
                    if !prev.active_mappings.is_empty() {
                        remove_port_mappings(
                            existing_gw,
                            existing_lip,
                            upnp_control.as_deref(),
                            &prev.active_mappings,
                        )
                        .await;
                    }
                }

                // Try UPnP IGD (TCP + UDP)
                if let Some(lip) = local_ip {
                    let (wan, maps, ctrl) = try_upnp_igd_map(lip, port, 3600).await;
                    if wan.is_some() {
                        router_wan_ip = wan;
                    }
                    if ctrl.is_some() {
                        upnp_control = ctrl;
                    }
                    if !maps.is_empty() {
                        mapping_protocol = Some("UPnP IGD".to_string());
                        active_mappings = maps;
                    }
                }

                // Fallback to NAT-PMP (RFC 6886, TCP + UDP)
                if active_mappings.is_empty() {
                    if let Some(gw) = gateway {
                        let (wan, maps) =
                            tokio::task::spawn_blocking(move || try_nat_pmp_map(gw, port, 3600))
                                .await
                                .unwrap_or((None, Vec::new()));
                        if wan.is_some() {
                            router_wan_ip = wan;
                        }
                        if !maps.is_empty() {
                            mapping_protocol = Some("NAT-PMP".to_string());
                            active_mappings = maps;
                        }
                    }
                }

                // Fallback to PCP (RFC 6887, TCP + UDP)
                if active_mappings.is_empty() {
                    if let (Some(gw), Some(lip)) = (gateway, local_ip) {
                        let (wan, maps) =
                            tokio::task::spawn_blocking(move || try_pcp_map(gw, lip, port, 3600))
                                .await
                                .unwrap_or((None, Vec::new()));
                        if wan.is_some() {
                            router_wan_ip = wan;
                        }
                        if !maps.is_empty() {
                            mapping_protocol = Some("PCP".to_string());
                            active_mappings = maps;
                        }
                    }
                }
            } else if let Some(prev) = &existing_report {
                active_mappings = prev.active_mappings.clone();
                mapping_protocol = prev.port_mapping_protocol.clone();
                router_wan_ip = prev
                    .router_wan_ip
                    .as_deref()
                    .and_then(|s| s.parse::<std::net::Ipv4Addr>().ok());
            }
        }

        let tcp_mapped = active_mappings.iter().any(|m| m.transport == "TCP");
        let udp_mapped = active_mappings.iter().any(|m| m.transport == "UDP");

        // 3. Real external IPv4 TCP reachability probe
        let (tcp_reachable_opt, external_ipv4) = if let Some(port) = listen_port {
            probe_external_port_reachability_bool(port).await
        } else {
            (Some(false), None)
        };

        // 4. CGNAT and Restrictive NAT classification (honest, evidence-based)
        let ext_v4_parsed = external_ipv4
            .as_deref()
            .and_then(|s| s.parse::<std::net::Ipv4Addr>().ok());
        let cgnat_suspected = router_wan_ip
            .map(|wan| {
                is_cgnat_or_private_ipv4(wan)
                    || ext_v4_parsed.map(|ext| ext != wan).unwrap_or(false)
            })
            .unwrap_or(false);

        let tcp_inbound_ok = tcp_reachable_opt == Some(true);
        let restricted_nat_detected =
            !cgnat_suspected && !tcp_inbound_ok && active_mappings.is_empty();

        let ipv6_available = global_ipv6.is_some();

        let mut statuses = Vec::new();
        if external_ipv4.is_some() {
            statuses.push("Public address detected".to_string());
        }
        if !active_mappings.is_empty() {
            statuses.push("Automatic port mapping available".to_string());
        }
        if tcp_inbound_ok {
            statuses.push("Direct inbound connection available".to_string());
        }
        if cgnat_suspected {
            statuses.push("CGNAT suspected".to_string());
        } else if restricted_nat_detected {
            statuses.push("Restricted NAT detected".to_string());
        }
        if ipv6_available {
            statuses.push("IPv6 direct connection available".to_string());
        }
        if !tcp_inbound_ok && !ipv6_available && active_mappings.is_empty() {
            statuses.push("Direct connection unavailable".to_string());
        }

        let overall_status = if tcp_inbound_ok {
            "Direct inbound connection available".to_string()
        } else if ipv6_available {
            "IPv6 direct connection available".to_string()
        } else if cgnat_suspected {
            "CGNAT suspected".to_string()
        } else if !active_mappings.is_empty() {
            "Automatic port mapping available".to_string()
        } else if restricted_nat_detected {
            "Restricted NAT detected".to_string()
        } else {
            "Direct connection unavailable".to_string()
        };

        let tcp_status = if tcp_inbound_ok {
            "Direct inbound connection available".to_string()
        } else if tcp_mapped {
            "Port mapped; inbound verification failed".to_string()
        } else {
            "Direct connection unavailable".to_string()
        };

        let udp_status = if udp_mapped {
            "Automatic port mapping available".to_string()
        } else if ipv6_available {
            "IPv6 direct connection available".to_string()
        } else if cgnat_suspected || restricted_nat_detected {
            "Direct connection unavailable".to_string()
        } else {
            "NAT status unknown".to_string()
        };

        let port_mapping_status = match (&mapping_protocol, tcp_mapped, udp_mapped) {
            (Some(proto), true, true) => format!("Port mapping active ({proto}: TCP + UDP)"),
            (Some(proto), true, false) => format!("Port mapping active ({proto}: TCP only)"),
            (Some(proto), false, true) => format!("Port mapping active ({proto}: UDP only)"),
            _ => "Port mapping unavailable".to_string(),
        };

        let report = NatTraversalReport {
            overall_status,
            statuses,
            tcp_status,
            udp_status,
            port_mapping_protocol: mapping_protocol,
            port_mapping_status,
            tcp_mapped,
            udp_mapped,
            cgnat_suspected,
            restricted_nat_detected,
            ipv6_available,
            ipv6_global_address: global_ipv6.map(|ip| ip.to_string()),
            external_ipv4,
            router_wan_ip: router_wan_ip.map(|ip| ip.to_string()),
            active_mappings,
            last_checked_at_ms: Some(now_ms),
        };

        {
            let mut guard = self.inner.lock().await;
            guard.nat_report = Some(report.clone());
            guard.nat_gateway = gateway;
            guard.nat_local_ip = local_ip;
            guard.upnp_control = upnp_control;
        }

        Ok(build_nat_diagnostics(
            Some(session.as_ref()),
            dht_enabled,
            utp_enabled,
            Some(&report),
        ))
    }

    pub async fn shutdown(&self) {
        let (session, report, gateway, local_ip, upnp_control) = {
            let mut guard = self.inner.lock().await;
            (
                guard.session.take(),
                guard.nat_report.take(),
                guard.nat_gateway,
                guard.nat_local_ip,
                guard.upnp_control.take(),
            )
        };
        if let Some(rep) = report {
            if !rep.active_mappings.is_empty() {
                remove_port_mappings(
                    gateway,
                    local_ip,
                    upnp_control.as_deref(),
                    &rep.active_mappings,
                )
                .await;
            }
        }
        if let Some(s) = session {
            s.stop().await;
        }
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub fn configured_listen_port(&self) -> Option<u16> {
        let guard = self.inner.try_lock().ok()?;
        guard.listen_port
    }

    async fn resolve_output_folder(&self, requested: Option<PathBuf>) -> Result<PathBuf, String> {
        let target = match requested {
            Some(path) => path,
            None => self.inner.lock().await.default_download_dir.clone(),
        };
        validate_destination_folder(&target)
    }
}

fn build_torrent_record(
    id: usize,
    handle: &Arc<ManagedTorrent>,
    fallback_output_dir: &Path,
    allow_seeding: bool,
    session: Option<&Session>,
    tracker: &mut TorrentProgressTracker,
) -> TorrentRecord {
    let stats = handle.stats();
    let info_hash = handle.info_hash().as_string();
    let name = handle
        .name()
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| format!("Torrent {}", &info_hash[..info_hash.len().min(12)]));

    let output_folder = fallback_output_dir.to_string_lossy().into_owned();

    let files = handle
        .with_metadata(|meta| {
            meta.info
                .iter_file_details()
                .enumerate()
                .map(|(index, details)| {
                    let parts: Vec<String> = details
                        .filename
                        .iter_components()
                        .map(|s| s.to_string())
                        .collect();
                    let rel = validate_torrent_relative_path(&parts)
                        .unwrap_or_else(|_| format!("file-{index}"));
                    TorrentFileEntry {
                        index,
                        relative_path: rel,
                        size_bytes: details.len,
                    }
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let metadata_resolved = !files.is_empty();
    let download_speed_bps = stats
        .live
        .as_ref()
        .map(|l| l.download_speed.as_bytes())
        .unwrap_or(0);
    let upload_speed_bps = stats
        .live
        .as_ref()
        .map(|l| l.upload_speed.as_bytes())
        .unwrap_or(0);

    let peer_stats = stats.live.as_ref().map(|l| &l.snapshot.peer_stats);
    let connected_peers = peer_stats.as_ref().map(|p| p.live).unwrap_or(0);
    let seen_peers = peer_stats.as_ref().map(|p| p.seen).unwrap_or(0);
    let queued_peers = peer_stats.as_ref().map(|p| p.queued).unwrap_or(0);
    let connecting_peers = peer_stats.as_ref().map(|p| p.connecting).unwrap_or(0);
    let live_tcp_peers = peer_stats.as_ref().map(|p| p.live_tcp).unwrap_or(0);
    let live_utp_peers = peer_stats.as_ref().map(|p| p.live_utp).unwrap_or(0);
    let seeder_peers = peer_stats.as_ref().map(|p| p.live_seeders).unwrap_or(0);
    let failed_peers = peer_stats.as_ref().map(|p| p.dead).unwrap_or(0);
    let not_needed_peers = peer_stats.as_ref().map(|p| p.not_needed).unwrap_or(0);

    let downloaded_pieces = stats
        .live
        .as_ref()
        .map(|l| l.snapshot.downloaded_and_checked_pieces)
        .unwrap_or(0);
    let fetched_bytes = stats
        .live
        .as_ref()
        .map(|l| l.snapshot.fetched_bytes)
        .unwrap_or(0);

    let now_ms = current_epoch_ms();
    let downloaded_delta = stats.progress_bytes > tracker.last_downloaded_bytes;
    let fetched_delta = fetched_bytes > tracker.last_fetched_bytes;
    let uploaded_delta = stats.uploaded_bytes > tracker.last_uploaded_bytes;
    if downloaded_delta || fetched_delta || download_speed_bps > 0 {
        tracker.last_progress_at_ms = Some(now_ms);
        if downloaded_delta {
            tracker.last_piece_at_ms = Some(now_ms);
        }
    }
    tracker.last_downloaded_bytes = stats.progress_bytes;
    tracker.last_fetched_bytes = fetched_bytes;
    tracker.last_uploaded_bytes = stats.uploaded_bytes;

    let seconds_since_last_progress =
        if matches!(stats.state, TorrentStatsState::Live) && !stats.finished {
            let reference = tracker.last_progress_at_ms.unwrap_or(tracker.started_at_ms);
            Some(now_ms.saturating_sub(reference) / 1000)
        } else {
            None
        };

    let seeding_live =
        stats.finished && matches!(stats.state, TorrentStatsState::Live) && allow_seeding;
    if uploaded_delta || upload_speed_bps > 0 {
        tracker.last_upload_activity_at_ms = Some(now_ms);
    }
    let seeding_duration_seconds = if seeding_live {
        let started = *tracker.seeding_started_at_ms.get_or_insert(now_ms);
        Some(now_ms.saturating_sub(started) / 1000)
    } else {
        tracker.seeding_started_at_ms = None;
        None
    };

    if seeding_live {
        if connected_peers != tracker.last_logged_live_peers
            || failed_peers != tracker.last_logged_dead_peers
            || not_needed_peers != tracker.last_logged_not_needed_peers
        {
            tracker.last_logged_live_peers = connected_peers;
            tracker.last_logged_dead_peers = failed_peers;
            tracker.last_logged_not_needed_peers = not_needed_peers;
            eprintln!(
                "[SHADOWSHARE-TORRENT] event=seeding_peer_state torrent_id={} live_peers={} downloaders={} dead_peers={} not_needed_peers={} uploaded_bytes={} upload_bps={}",
                id,
                connected_peers,
                connected_peers.saturating_sub(seeder_peers),
                failed_peers,
                not_needed_peers,
                stats.uploaded_bytes,
                upload_speed_bps
            );
        }
        let connected_dl = connected_peers.saturating_sub(seeder_peers);
        if connected_dl > 0 && upload_speed_bps == 0 && !uploaded_delta {
            let last_act = tracker
                .last_upload_activity_at_ms
                .or(tracker.seeding_started_at_ms)
                .unwrap_or(now_ms);
            let idle_ms = now_ms.saturating_sub(last_act);
            let since_last_log = tracker
                .last_upload_stall_log_at_ms
                .map(|t| now_ms.saturating_sub(t))
                .unwrap_or(u64::MAX);
            if idle_ms >= 15_000 && since_last_log >= 15_000 {
                tracker.last_upload_stall_log_at_ms = Some(now_ms);
                eprintln!(
                    "[SHADOWSHARE-TORRENT] event=upload_stalled_or_choked torrent_id={} downloaders={} idle_ms={} uploaded_bytes={}",
                    id, connected_dl, idle_ms, stats.uploaded_bytes
                );
            }
        }
    }

    let remaining_bytes = stats.total_bytes.saturating_sub(stats.progress_bytes);
    let eta_seconds = if !stats.finished && download_speed_bps > 0 && remaining_bytes > 0 {
        Some(remaining_bytes / download_speed_bps)
    } else {
        None
    };

    let progress_percent = if stats.total_bytes > 0 {
        ((stats.progress_bytes as f64 / stats.total_bytes as f64) * 100.0).min(100.0)
    } else if stats.finished {
        100.0
    } else {
        0.0
    };

    // Only report Seeding when finished, live, consented, and genuinely uploading to peers.
    let is_seeding = seeding_live && (upload_speed_bps > 0 || uploaded_delta);
    let connected_downloaders = connected_peers.saturating_sub(seeder_peers);

    let mut status_reason: Option<String> = None;

    let status = match stats.state {
        TorrentStatsState::Error => {
            status_reason = stats.error.clone();
            TorrentStatusKind::Error
        }
        TorrentStatsState::Paused => {
            if stats.finished {
                TorrentStatusKind::Completed
            } else {
                TorrentStatusKind::Paused
            }
        }
        TorrentStatsState::Initializing { paused } => {
            if paused {
                TorrentStatusKind::Paused
            } else if !metadata_resolved {
                status_reason = Some("Initializing download and resolving metadata".to_string());
                TorrentStatusKind::Initializing
            } else {
                TorrentStatusKind::Initializing
            }
        }
        TorrentStatsState::Live => {
            if !metadata_resolved {
                status_reason = Some("Waiting for torrent metadata from peers or DHT".to_string());
                TorrentStatusKind::ResolvingMetadata
            } else if is_seeding {
                status_reason = Some(format!(
                    "Actively sharing pieces with {connected_downloaders} downloader(s)"
                ));
                TorrentStatusKind::Seeding
            } else if seeding_live {
                status_reason = Some(if connected_peers > 0 {
                    format!("Connected to {connected_peers} peer(s); awaiting piece requests")
                } else {
                    "Live in swarm, awaiting downloaders".to_string()
                });
                TorrentStatusKind::ReadyToShare
            } else if stats.finished {
                status_reason = Some("All files downloaded and verified".to_string());
                TorrentStatusKind::Completed
            } else if download_speed_bps > 0 || fetched_delta || downloaded_delta {
                status_reason = Some("Successfully downloading".to_string());
                TorrentStatusKind::Downloading
            } else if connected_peers > 0 {
                let elapsed = seconds_since_last_progress.unwrap_or(0);
                if elapsed >= 25 && seeder_peers == 0 {
                    status_reason = Some(format!(
                        "Connected to {connected_peers} peer(s), but no available pieces ({elapsed}s)"
                    ));
                    TorrentStatusKind::NoSeedersFound
                } else if elapsed >= 45 {
                    status_reason = Some(format!(
                        "Connected to {connected_peers} peer(s), but no piece data received for {elapsed}s"
                    ));
                    TorrentStatusKind::Stalled
                } else if seeder_peers == 0 {
                    status_reason = Some(format!(
                        "Connected to {connected_peers} peer(s); no available pieces yet"
                    ));
                    TorrentStatusKind::WaitingForAvailablePieces
                } else {
                    status_reason = Some(format!(
                        "Connected to {connected_peers} peer(s) ({seeder_peers} seeder(s)); requesting pieces"
                    ));
                    TorrentStatusKind::WaitingForAvailablePieces
                }
            } else if seen_peers == 0 {
                status_reason =
                    Some("No peers discovered yet; searching DHT and trackers".to_string());
                TorrentStatusKind::FindingPeers
            } else if connecting_peers > 0 || queued_peers > 0 {
                let elapsed = seconds_since_last_progress.unwrap_or(0);
                if elapsed >= 25
                    && failed_peers > 0
                    && (connecting_peers + queued_peers <= 2 || failed_peers >= seen_peers / 2)
                {
                    status_reason = Some(format!(
                        "Peers discovered ({seen_peers}), but {failed_peers} failed/unreachable and 0 seeders connected"
                    ));
                    TorrentStatusKind::NoSeedersFound
                } else if elapsed >= 60 {
                    status_reason = Some(format!(
                        "Peers discovered ({seen_peers}), but 0 connected after {elapsed}s"
                    ));
                    TorrentStatusKind::Stalled
                } else {
                    status_reason = Some(format!(
                        "Peers discovered ({seen_peers}); connection attempts pending ({connecting_peers} connecting, {queued_peers} queued)"
                    ));
                    TorrentStatusKind::ConnectingToPeers
                }
            } else if failed_peers > 0 {
                status_reason = Some(format!(
                    "No active seeders found ({seen_peers} peer(s) discovered, {failed_peers} unreachable, 0 seeders)"
                ));
                TorrentStatusKind::NoSeedersFound
            } else {
                status_reason = Some(format!(
                    "{seen_peers} peers discovered, {failed_peers} unreachable, 0 available peers"
                ));
                TorrentStatusKind::Stalled
            }
        }
    };

    let verification_label = if stats.finished {
        "File Verified".to_string()
    } else if matches!(
        status,
        TorrentStatusKind::Downloading | TorrentStatusKind::Verifying
    ) {
        "Verifying File".to_string()
    } else {
        "Verification Pending".to_string()
    };

    let dht_stats = session.and_then(|s| s.get_dht()).map(|d| d.stats());
    let (dht_status, dht_routing_table_size) = match dht_stats {
        Some(ds) => {
            let total_nodes = ds.routing_table_size + ds.routing_table_size_v6;
            let label = if total_nodes > 0 {
                format!("Active ({total_nodes} nodes)")
            } else {
                "Bootstrapping".to_string()
            };
            (label, total_nodes)
        }
        None => ("Disabled".to_string(), 0),
    };

    let trackers: Vec<String> = handle
        .shared()
        .trackers
        .iter()
        .map(|u| u.to_string())
        .collect();
    let tracker_count = trackers.len();
    let tracker_status = if tracker_count == 0 {
        "None (DHT only)".to_string()
    } else {
        let udp_count = trackers.iter().filter(|t| t.starts_with("udp://")).count();
        let http_count = tracker_count.saturating_sub(udp_count);
        format!("{tracker_count} configured ({udp_count} UDP, {http_count} HTTP/S)")
    };
    let listen_addr = session.and_then(|s| s.listen_addr()).map(|a| a.to_string());

    TorrentRecord {
        id,
        info_hash,
        name,
        output_folder,
        total_bytes: stats.total_bytes,
        downloaded_bytes: stats.progress_bytes,
        uploaded_bytes: stats.uploaded_bytes,
        progress_percent,
        download_speed_bps,
        upload_speed_bps,
        eta_seconds,
        connected_peers,
        seen_peers,
        status,
        verification_label,
        is_seeding,
        files,
        error: stats.error,
        diagnostics: TorrentDiagnostics {
            status_reason,
            dht_status,
            dht_routing_table_size,
            tracker_status,
            tracker_count,
            trackers,
            discovered_peers: seen_peers,
            queued_peers,
            connecting_peers,
            connected_peers,
            live_tcp_peers,
            live_utp_peers,
            seeder_peers,
            connected_downloaders,
            failed_peers,
            not_needed_peers,
            downloaded_pieces,
            fetched_bytes,
            last_piece_at_ms: tracker.last_piece_at_ms,
            seconds_since_last_progress,
            seeding_duration_seconds,
            listen_addr,
            failure_breakdown: PeerFailureBreakdown::default(),
        },
    }
}

fn enrich_failure_diagnostics(
    record: &mut TorrentRecord,
    handle: &Arc<ManagedTorrent>,
    failure_probes: &Arc<std::sync::Mutex<HashMap<usize, CachedFailureProbe>>>,
) {
    let Some(live) = handle.live() else {
        return;
    };
    let Ok(filter) = serde_json::from_str(r#"{"state":"all"}"#) else {
        return;
    };
    let pss = live.per_peer_stats_snapshot(filter);
    let Ok(val) = serde_json::to_value(&pss) else {
        return;
    };
    let Some(peers_obj) = val.get("peers").and_then(|v| v.as_object()) else {
        return;
    };

    let mut total_attempts = 0u32;
    let mut total_errors = 0u32;
    let mut handshake_or_disconnect = 0u32;
    let mut dial_failed_addrs: Vec<std::net::SocketAddr> = Vec::new();

    for (addr_str, ps) in peers_obj {
        let counters = ps.get("counters");
        let attempts = counters
            .and_then(|c| c.get("connection_attempts"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        let conns = counters
            .and_then(|c| c.get("connections"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        let errs = counters
            .and_then(|c| c.get("errors"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        let state = ps.get("state").and_then(|v| v.as_str()).unwrap_or("");

        total_attempts = total_attempts.saturating_add(attempts);
        total_errors = total_errors.saturating_add(errs);

        if state == "dead" && errs > 0 {
            if conns > 0 {
                handshake_or_disconnect = handshake_or_disconnect.saturating_add(1);
            } else if let Ok(sa) = addr_str.parse::<std::net::SocketAddr>() {
                if dial_failed_addrs.len() < 6 {
                    dial_failed_addrs.push(sa);
                }
            } else {
                record.diagnostics.failure_breakdown.invalid_or_unreachable = record
                    .diagnostics
                    .failure_breakdown
                    .invalid_or_unreachable
                    .saturating_add(1);
            }
        }
    }

    let now_ms = current_epoch_ms();
    let should_probe = record.connected_peers == 0 && !dial_failed_addrs.is_empty();
    let mut cached_snapshot: Option<CachedFailureProbe> = None;

    if let Ok(mut guard) = failure_probes.lock() {
        let entry = guard.entry(record.id).or_default();
        if should_probe
            && !entry.in_flight
            && now_ms.saturating_sub(entry.last_probed_at_ms) >= 30_000
        {
            entry.in_flight = true;
            entry.last_probed_at_ms = now_ms;
            let probes_arc = Arc::clone(failure_probes);
            let torrent_id = record.id;
            let addrs_to_probe = dial_failed_addrs.clone();
            tokio::spawn(async move {
                let mut timeout_cnt = 0u32;
                let mut refused_cnt = 0u32;
                let mut unreachable_cnt = 0u32;
                let mut nat_cnt = 0u32;
                let mut hs_cnt = 0u32;

                for sa in addrs_to_probe {
                    match tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        tokio::net::TcpStream::connect(sa),
                    )
                    .await
                    {
                        Ok(Ok(_)) => {
                            hs_cnt = hs_cnt.saturating_add(1);
                        }
                        Ok(Err(e)) => match e.kind() {
                            std::io::ErrorKind::ConnectionRefused => {
                                refused_cnt = refused_cnt.saturating_add(1);
                            }
                            std::io::ErrorKind::TimedOut => {
                                timeout_cnt = timeout_cnt.saturating_add(1);
                                nat_cnt = nat_cnt.saturating_add(1);
                            }
                            _ => {
                                unreachable_cnt = unreachable_cnt.saturating_add(1);
                            }
                        },
                        Err(_) => {
                            timeout_cnt = timeout_cnt.saturating_add(1);
                            nat_cnt = nat_cnt.saturating_add(1);
                        }
                    }
                }

                let summary = format!(
                    "Probe of unreachable peers: {timeout_cnt} timed out / NAT-blocked, {refused_cnt} refused, {unreachable_cnt} unreachable, {hs_cnt} dropped after TCP"
                );
                if let Ok(mut map) = probes_arc.lock() {
                    if let Some(st) = map.get_mut(&torrent_id) {
                        st.in_flight = false;
                        st.connection_timeout = timeout_cnt;
                        st.connection_refused = refused_cnt;
                        st.invalid_or_unreachable = unreachable_cnt;
                        st.nat_or_firewall = nat_cnt;
                        st.handshake_or_disconnect_from_probe = hs_cnt;
                        st.last_probe_summary = Some(summary);
                    }
                }
            });
        }
        cached_snapshot = Some(entry.clone());
    }

    let fb = &mut record.diagnostics.failure_breakdown;
    fb.total_attempts = total_attempts;
    fb.total_errors = total_errors;
    fb.handshake_or_disconnect = handshake_or_disconnect;
    if let Some(c) = cached_snapshot {
        fb.connection_timeout = c.connection_timeout;
        fb.connection_refused = c.connection_refused;
        fb.invalid_or_unreachable = fb
            .invalid_or_unreachable
            .saturating_add(c.invalid_or_unreachable);
        fb.nat_or_firewall = c.nat_or_firewall;
        fb.handshake_or_disconnect = fb
            .handshake_or_disconnect
            .saturating_add(c.handshake_or_disconnect_from_probe);
        fb.last_probe_summary = c.last_probe_summary;

        // Refine status_reason with the dominant real failure category when stalled/unseeded.
        if matches!(
            record.status,
            TorrentStatusKind::Stalled | TorrentStatusKind::NoSeedersFound
        ) && record.connected_peers == 0
        {
            if fb.connection_refused > 0 && fb.connection_refused >= fb.connection_timeout {
                record.diagnostics.status_reason = Some(format!(
                    "Connection refused by {}/{} unreachable peer(s)",
                    fb.connection_refused, record.diagnostics.failed_peers
                ));
            } else if fb.nat_or_firewall > 0 {
                record.diagnostics.status_reason = Some(format!(
                    "Connection timed out / NAT or firewall unreachable ({} peer(s) timed out)",
                    fb.connection_timeout
                ));
            } else if fb.invalid_or_unreachable > 0 {
                record.diagnostics.status_reason = Some(format!(
                    "Peers unreachable ({} invalid or unreachable address(es))",
                    fb.invalid_or_unreachable
                ));
            }
        }
    }
}

fn build_nat_diagnostics(
    session: Option<&Session>,
    dht_enabled: bool,
    utp_enabled: bool,
    probe: Option<&NatTraversalReport>,
) -> NatConnectivityDiagnostics {
    let listen_port = session.and_then(|s| s.listen_addr()).map(|a| a.port());
    let dht_stats = session.and_then(|s| s.get_dht()).map(|d| d.stats());
    let (dht_status, dht_nodes) = match (dht_enabled, dht_stats) {
        (false, _) => ("Disabled".to_string(), 0),
        (true, Some(ds)) => {
            let total = ds.routing_table_size + ds.routing_table_size_v6;
            let label = if total > 0 {
                format!("Active ({total} nodes)")
            } else {
                "Bootstrapping".to_string()
            };
            (label, total)
        }
        (true, None) => ("Inactive".to_string(), 0),
    };

    NatConnectivityDiagnostics {
        overall_status: probe
            .map(|p| p.overall_status.clone())
            .unwrap_or_else(|| "Checking network".to_string()),
        statuses: probe.map(|p| p.statuses.clone()).unwrap_or_default(),
        reachability_status: probe
            .map(|p| p.overall_status.clone())
            .unwrap_or_else(|| "NAT status unknown".to_string()),
        tcp_status: probe
            .map(|p| p.tcp_status.clone())
            .unwrap_or_else(|| "NAT status unknown".to_string()),
        udp_status: if !utp_enabled {
            "Disabled (TCP-only mode)".to_string()
        } else {
            probe
                .map(|p| p.udp_status.clone())
                .unwrap_or_else(|| "NAT status unknown".to_string())
        },
        port_mapping_status: probe
            .map(|p| p.port_mapping_status.clone())
            .unwrap_or_else(|| "Port mapping unknown".to_string()),
        port_mapping_protocol: probe.and_then(|p| p.port_mapping_protocol.clone()),
        cgnat_suspected: probe.map(|p| p.cgnat_suspected).unwrap_or(false),
        restricted_nat_detected: probe.map(|p| p.restricted_nat_detected).unwrap_or(false),
        ipv6_available: probe.map(|p| p.ipv6_available).unwrap_or(false),
        ipv6_global_address: probe.and_then(|p| p.ipv6_global_address.clone()),
        tcp_listen_port: listen_port,
        udp_listen_port: if utp_enabled { listen_port } else { None },
        dht_status,
        dht_nodes,
        external_ip: probe.and_then(|p| p.external_ipv4.clone()),
        active_mappings: probe.map(|p| p.active_mappings.clone()).unwrap_or_default(),
        last_checked_at_ms: probe.and_then(|p| p.last_checked_at_ms),
    }
}

async fn probe_external_port_reachability_bool(port: u16) -> (Option<bool>, Option<String>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let fut = async {
        let mut stream = tokio::net::TcpStream::connect("ifconfig.co:80")
            .await
            .ok()?;
        let req = format!(
            "GET /port/{port} HTTP/1.1\r\nHost: ifconfig.co\r\nUser-Agent: SHADOWSHARE/0.1.0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await.ok()?;
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.ok()?;
        let body = resp.split("\r\n\r\n").nth(1)?;
        let json: serde_json::Value = serde_json::from_str(body.trim()).ok()?;
        let reachable = json.get("reachable").and_then(|v| v.as_bool())?;
        let ip = json.get("ip").and_then(|v| v.as_str()).map(str::to_string);
        Some((reachable, ip))
    };

    match tokio::time::timeout(std::time::Duration::from_secs(5), fut).await {
        Ok(Some((reachable, ip))) => (Some(reachable), ip),
        _ => (None, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use librqbit::{CreateTorrentOptions, create_torrent};
    use std::time::Duration;

    #[test]
    fn magnet_validation_rejects_invalid_and_accepts_valid_btih() {
        assert!(validate_magnet_uri("").is_err());
        assert!(validate_magnet_uri("https://example.com/file.torrent").is_err());
        assert!(validate_magnet_uri("magnet:?dn=MissingHash").is_err());

        let (_, preview) = validate_magnet_uri(
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Sample+Archive&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce",
        )
        .expect("Valid magnet URI should parse");
        assert_eq!(preview.source_kind, "magnet");
        assert_eq!(preview.name, "Sample Archive");
        assert_eq!(
            preview.info_hash.to_ascii_lowercase(),
            "0123456789abcdef0123456789abcdef01234567"
        );
        assert!(!preview.metadata_resolved);
        assert_eq!(preview.trackers.len(), 1);
    }

    #[test]
    fn torrent_validation_rejects_corrupt_bytes_and_unsafe_paths() {
        assert!(validate_torrent_bytes(b"").is_err());
        assert!(validate_torrent_bytes(b"not valid bencode").is_err());
        assert!(
            validate_torrent_relative_path(&["..".to_string(), "evil.exe".to_string()]).is_err()
        );
        assert!(validate_torrent_relative_path(&["CON".to_string()]).is_err());
        assert_eq!(
            validate_torrent_relative_path(&["folder".to_string(), "readme.txt".to_string()])
                .unwrap(),
            "folder/readme.txt"
        );
    }

    #[tokio::test]
    async fn real_bittorrent_download_piece_verification_pause_resume_and_persistence() {
        let base_dir = std::env::temp_dir().join(format!(
            "shadowshare-bt-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let seed_data_dir = base_dir.join("seed_files");
        let seed_persist_dir = base_dir.join("seed_persist");
        let leech_dl_dir = base_dir.join("leech_downloads");
        let leech_persist_dir = base_dir.join("leech_persist");
        std::fs::create_dir_all(&seed_data_dir).unwrap();
        std::fs::create_dir_all(&seed_persist_dir).unwrap();
        std::fs::create_dir_all(&leech_dl_dir).unwrap();
        std::fs::create_dir_all(&leech_persist_dir).unwrap();

        // Create a real multi-piece payload (~192 KiB)
        let payload_path = seed_data_dir.join("shadowshare_swarm_payload.bin");
        let mut payload = Vec::with_capacity(192 * 1024);
        for i in 0..(192 * 1024) {
            payload.push(((i * 31 + 7) % 251) as u8);
        }
        std::fs::write(&payload_path, &payload).unwrap();

        // Bind two ephemeral localhost ports so seeder and leecher can connect directly in test
        let seeder_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let leecher_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };

        // Generate real .torrent metadata using librqbit
        let seeder = TorrentManager::new_for_test(
            seed_data_dir.clone(),
            seed_persist_dir.clone(),
            Some(seeder_port),
        );
        let _seeder_session = seeder.ensure_session().await.unwrap();
        let created = create_torrent(
            &payload_path,
            CreateTorrentOptions {
                name: Some("shadowshare_swarm_payload.bin"),
                piece_length: Some(32 * 1024),
                ..Default::default()
            },
            &librqbit::spawn_utils::BlockingSpawner::new(4),
        )
        .await
        .unwrap();
        let torrent_bytes = created.as_bytes().unwrap().to_vec();

        // Validate .torrent metadata parser
        let meta_preview = validate_torrent_bytes(&torrent_bytes).unwrap();
        assert_eq!(meta_preview.name, "shadowshare_swarm_payload.bin");
        assert_eq!(meta_preview.total_size_bytes, payload.len() as u64);
        assert!(meta_preview.metadata_resolved);

        // Start seeder with overwrite=true on existing seed payload so it serves pieces
        let _seed_rec = seeder
            .start_torrent_bytes_with_peers_for_test(
                torrent_bytes.clone(),
                seed_data_dir.clone(),
                None,
                true,
            )
            .await
            .unwrap();
        let seeder_addr: std::net::SocketAddr =
            std::net::SocketAddr::from(([127, 0, 0, 1], seeder_port));

        // Start leecher pointing directly at seeder peer
        let leecher = TorrentManager::new_for_test(
            leech_dl_dir.clone(),
            leech_persist_dir.clone(),
            Some(leecher_port),
        );
        let leech_rec = leecher
            .start_torrent_bytes_with_peers_for_test(
                torrent_bytes.clone(),
                leech_dl_dir.clone(),
                Some(vec![seeder_addr]),
                false,
            )
            .await
            .unwrap();

        // Test pause & resume controls
        let paused = leecher.pause_torrent(leech_rec.id).await.unwrap();
        assert!(matches!(
            paused.status,
            TorrentStatusKind::Paused | TorrentStatusKind::Completed
        ));
        let _resumed = leecher.resume_torrent(leech_rec.id).await.unwrap();

        // Wait for real BitTorrent piece transfer & verification to finish
        let mut completed = false;
        for _ in 0..80 {
            let snap = leecher.snapshot().await;
            if let Some(t) = snap.torrents.iter().find(|t| t.id == leech_rec.id) {
                if t.downloaded_bytes == payload.len() as u64
                    && matches!(
                        t.status,
                        TorrentStatusKind::Completed | TorrentStatusKind::Seeding
                    )
                {
                    assert_eq!(t.verification_label, "File Verified");
                    completed = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            completed,
            "BitTorrent download should complete and verify pieces"
        );

        let downloaded_bytes = std::fs::read(leech_dl_dir.join("shadowshare_swarm_payload.bin"))
            .expect("Downloaded torrent file should exist in destination folder");
        assert_eq!(downloaded_bytes, payload);

        // Test persistence across session restart
        leecher.shutdown().await;
        let leecher_restarted =
            TorrentManager::new_for_test(leech_dl_dir.clone(), leech_persist_dir.clone(), Some(0));
        let restored = leecher_restarted.initialize_session().await.unwrap();
        assert!(
            restored
                .torrents
                .iter()
                .any(|t| t.info_hash == meta_preview.info_hash),
            "Persisted torrent should be restored after restart"
        );

        leecher_restarted.shutdown().await;
        seeder.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    #[ignore]
    async fn real_public_ubuntu_torrent_download_test() {
        let torrent_path = std::env::temp_dir().join("ubuntu_test.torrent");
        if !torrent_path.exists() {
            println!("Skipping: {} not found", torrent_path.display());
            return;
        }
        let base_dir =
            std::env::temp_dir().join(format!("shadowshare_real_ubuntu_{}", std::process::id()));
        let dl_dir = base_dir.join("dl");
        let persist_dir = base_dir.join("persist");
        let _ = std::fs::create_dir_all(&dl_dir);
        let _ = std::fs::create_dir_all(&persist_dir);

        let manager = TorrentManager::new();
        manager
            .configure_storage(dl_dir.clone(), persist_dir.clone())
            .await;

        let started = manager
            .start_torrent_file_download(&torrent_path, Some(dl_dir.clone()))
            .await
            .expect("Ubuntu torrent should start");
        assert!(!started.files.is_empty(), "Metadata should resolve");

        let mut observed_peers = false;
        let mut observed_pieces = false;
        let mut observed_speed = false;

        for tick in 1..=15 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let snap = manager.snapshot().await;
            if let Some(rec) = snap.torrents.iter().find(|t| t.id == started.id) {
                println!(
                    "[t={tick}s] status={:?} reason={:?} dl={} speed={}B/s peers={}/{} (tcp={}, utp={}, seeders={}, dead={}) pieces={} dht={}",
                    rec.status,
                    rec.diagnostics.status_reason,
                    rec.downloaded_bytes,
                    rec.download_speed_bps,
                    rec.connected_peers,
                    rec.seen_peers,
                    rec.diagnostics.live_tcp_peers,
                    rec.diagnostics.live_utp_peers,
                    rec.diagnostics.seeder_peers,
                    rec.diagnostics.failed_peers,
                    rec.diagnostics.downloaded_pieces,
                    rec.diagnostics.dht_status,
                );
                if rec.connected_peers > 0 {
                    observed_peers = true;
                }
                if rec.downloaded_bytes > 0 || rec.diagnostics.downloaded_pieces > 0 {
                    observed_pieces = true;
                }
                if rec.download_speed_bps > 0 {
                    observed_speed = true;
                }
                if observed_peers && observed_pieces && observed_speed {
                    break;
                }
            }
        }

        assert!(observed_peers, "Should connect to live peers");
        assert!(observed_pieces, "Should receive verified pieces");
        assert!(observed_speed, "Should report non-zero download speed");

        let paused = manager.pause_torrent(started.id).await.unwrap();
        assert_eq!(paused.status, TorrentStatusKind::Paused);
        let resumed = manager.resume_torrent(started.id).await.unwrap();
        assert_ne!(resumed.status, TorrentStatusKind::Paused);

        manager.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    async fn create_torrent_interoperability_and_seeding_lifecycle_test() {
        let base_dir =
            std::env::temp_dir().join(format!("shadowshare_stage5b_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base_dir);
        let src_dir = base_dir.join("bundle_folder");
        let sub_dir = src_dir.join("nested");
        let seed_persist = base_dir.join("seed_persist");
        let seed_dl = base_dir.join("seed_dl");
        let leech_persist = base_dir.join("leech_persist");
        let leech_dl = base_dir.join("leech_dl");
        std::fs::create_dir_all(&sub_dir).unwrap();
        std::fs::create_dir_all(&seed_persist).unwrap();
        std::fs::create_dir_all(&seed_dl).unwrap();
        std::fs::create_dir_all(&leech_persist).unwrap();
        std::fs::create_dir_all(&leech_dl).unwrap();

        let file_a = vec![0x41u8; 40 * 1024];
        let file_b = vec![0x5Au8; 28 * 1024];
        std::fs::write(src_dir.join("readme.bin"), &file_a).unwrap();
        std::fs::write(sub_dir.join("asset.dat"), &file_b).unwrap();

        let seeder_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let leecher_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };

        let seeder = TorrentManager::new_for_test(seed_dl, seed_persist, Some(seeder_port));
        let preview = seeder
            .inspect_create_torrent_source(&src_dir)
            .await
            .expect("Folder source preview should succeed");
        assert!(preview.is_directory);
        assert_eq!(preview.file_count, 2);
        assert_eq!(
            preview.total_size_bytes,
            (file_a.len() + file_b.len()) as u64
        );

        let trackers = vec![
            "udp://tracker.opentrackr.org:1337/announce".to_string(),
            "https://torrent.ubuntu.com/announce".to_string(),
        ];
        let created = seeder
            .create_torrent_package(
                &src_dir,
                Some("ShadowBundle".to_string()),
                Some(16 * 1024),
                trackers.clone(),
            )
            .await
            .expect("create_torrent_package should succeed");
        assert_eq!(created.name, "ShadowBundle");
        assert_eq!(created.piece_length_bytes, 16 * 1024);
        assert_eq!(created.file_count, 2);
        assert!(created.magnet_uri.starts_with("magnet:?xt=urn:btih:"));
        assert!(created.magnet_uri.contains("dn=ShadowBundle"));

        // Save .torrent and verify standard BEP-3/BEP-12 & Magnet interoperability
        let saved_path = seeder
            .save_created_torrent_file(&created.info_hash, &base_dir.join("ShadowBundle"))
            .await
            .expect("Saving .torrent should append .torrent extension and succeed");
        assert!(saved_path.ends_with(".torrent"));
        let saved_bytes = std::fs::read(&saved_path).unwrap();
        let parsed_meta = validate_torrent_bytes(&saved_bytes).unwrap();
        assert_eq!(parsed_meta.info_hash, created.info_hash);
        assert_eq!(parsed_meta.files.len(), 2);
        assert_eq!(parsed_meta.trackers, trackers);

        let (_, parsed_magnet) = validate_magnet_uri(&created.magnet_uri).unwrap();
        assert_eq!(parsed_magnet.info_hash, created.info_hash);
        assert_eq!(parsed_magnet.name, "ShadowBundle");
        assert_eq!(parsed_magnet.trackers, trackers);

        // Auto-seeding is OFF until explicit start_seeding_created_torrent
        let before_share = seeder.snapshot().await;
        assert!(before_share.torrents.is_empty());

        let seed_rec = seeder
            .start_seeding_created_torrent(&created.info_hash)
            .await
            .expect("Starting seeding on created torrent should succeed");
        assert!(matches!(
            seed_rec.status,
            TorrentStatusKind::Initializing
                | TorrentStatusKind::ReadyToShare
                | TorrentStatusKind::Seeding
                | TorrentStatusKind::Completed
        ));

        // Wait for seeder to finish checking existing files and enter ReadyToShare/Seeding
        let mut seeder_ready = false;
        for _ in 0..50 {
            let snap = seeder.snapshot().await;
            if let Some(t) = snap.torrents.iter().find(|t| t.id == seed_rec.id) {
                if matches!(
                    t.status,
                    TorrentStatusKind::ReadyToShare | TorrentStatusKind::Seeding
                ) {
                    seeder_ready = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            seeder_ready,
            "Seeder should transition to ReadyToShare/Seeding"
        );

        // Second independent client downloads from our seeder
        let leecher =
            TorrentManager::new_for_test(leech_dl.clone(), leech_persist, Some(leecher_port));
        let seeder_addr = std::net::SocketAddr::from(([127, 0, 0, 1], seeder_port));
        let leech_rec = leecher
            .start_torrent_bytes_with_peers_for_test(
                saved_bytes,
                leech_dl.clone(),
                Some(vec![seeder_addr]),
                false,
            )
            .await
            .unwrap();

        let mut downloaded_ok = false;
        for _ in 0..80 {
            let snap = leecher.snapshot().await;
            if let Some(t) = snap.torrents.iter().find(|t| t.id == leech_rec.id) {
                if t.downloaded_bytes == created.total_size_bytes
                    && matches!(
                        t.status,
                        TorrentStatusKind::Completed
                            | TorrentStatusKind::Seeding
                            | TorrentStatusKind::ReadyToShare
                    )
                {
                    downloaded_ok = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            downloaded_ok,
            "Second client should download and verify created folder torrent"
        );
        assert_eq!(std::fs::read(leech_dl.join("readme.bin")).unwrap(), file_a);
        assert_eq!(
            std::fs::read(leech_dl.join("nested").join("asset.dat")).unwrap(),
            file_b
        );

        // Verify seeder tracked uploaded bytes and seeding duration, and stop_seeding_torrent pauses cleanly
        let seed_snap = seeder.snapshot().await;
        let active_seed = seed_snap
            .torrents
            .iter()
            .find(|t| t.id == seed_rec.id)
            .unwrap();
        assert!(active_seed.diagnostics.seeding_duration_seconds.is_some());
        assert!(active_seed.uploaded_bytes > 0);

        let stopped = seeder.stop_seeding_torrent(seed_rec.id).await.unwrap();
        assert_eq!(stopped.status, TorrentStatusKind::Completed);
        assert!(!stopped.is_seeding);

        leecher.shutdown().await;
        seeder.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    #[ignore]
    async fn compare_public_torrents_diagnosis_test() {
        let candidates = [
            (
                "Ubuntu_24_04_3",
                std::env::temp_dir().join("ubuntu_compare.torrent"),
                true,
            ),
            (
                "Haiku_2026",
                PathBuf::from(r"C:\Users\sanje\Downloads\Haiku_2026.torrent"),
                false,
            ),
            (
                "Debian_13_8_0",
                std::env::temp_dir().join("debian_compare.torrent"),
                true,
            ),
        ];

        for (label, path, expect_download) in candidates {
            if !path.exists() {
                println!("[{label}] Skipping: {} not found", path.display());
                continue;
            }
            let base_dir = std::env::temp_dir()
                .join(format!("shadowshare_cmp_{label}_{}", std::process::id()));
            let dl_dir = base_dir.join("dl");
            let persist_dir = base_dir.join("persist");
            std::fs::create_dir_all(&dl_dir).unwrap();
            std::fs::create_dir_all(&persist_dir).unwrap();

            let manager = TorrentManager::new();
            manager
                .configure_storage(dl_dir.clone(), persist_dir.clone())
                .await;
            let rec = manager
                .start_torrent_file_download(&path, Some(dl_dir.clone()))
                .await
                .unwrap();

            let mut max_connected = 0u32;
            let mut max_seeders = 0u32;
            let mut max_downloaded = 0u64;
            let mut max_speed = 0u64;

            for tick in 1..=12 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let snap = manager.snapshot().await;
                if let Some(t) = snap.torrents.iter().find(|t| t.id == rec.id) {
                    max_connected = max_connected.max(t.connected_peers);
                    max_seeders = max_seeders.max(t.diagnostics.seeder_peers);
                    max_downloaded = max_downloaded.max(t.downloaded_bytes);
                    max_speed = max_speed.max(t.download_speed_bps);

                    if tick == 4
                        || tick == 8
                        || tick == 12
                        || (expect_download && t.downloaded_bytes > 0 && tick >= 5)
                    {
                        println!(
                            "[{label} t={tick}s] status={:?} dl={} speed={}B/s peers={}/{} (tcp={}, utp={}, seeders={}, dead={}) trackers={} dht={} fb=(att={}, err={}, to={}, ref={}, hs={}, unreach={}) probe={:?}",
                            t.status,
                            t.downloaded_bytes,
                            t.download_speed_bps,
                            t.connected_peers,
                            t.seen_peers,
                            t.diagnostics.live_tcp_peers,
                            t.diagnostics.live_utp_peers,
                            t.diagnostics.seeder_peers,
                            t.diagnostics.failed_peers,
                            t.diagnostics.tracker_status,
                            t.diagnostics.dht_status,
                            t.diagnostics.failure_breakdown.total_attempts,
                            t.diagnostics.failure_breakdown.total_errors,
                            t.diagnostics.failure_breakdown.connection_timeout,
                            t.diagnostics.failure_breakdown.connection_refused,
                            t.diagnostics.failure_breakdown.handshake_or_disconnect,
                            t.diagnostics.failure_breakdown.invalid_or_unreachable,
                            t.diagnostics.failure_breakdown.last_probe_summary,
                        );
                    }
                    if expect_download && t.downloaded_bytes > 0 && tick >= 5 {
                        break;
                    }
                }
            }

            if expect_download {
                assert!(max_connected > 0, "[{label}] should connect to live peers");
                assert!(max_seeders > 0, "[{label}] should find seeders");
                assert!(
                    max_downloaded > 0,
                    "[{label}] should download verified pieces"
                );
                assert!(max_speed > 0, "[{label}] should report download speed");
            }

            manager.shutdown().await;
            let _ = std::fs::remove_dir_all(&base_dir);
        }
    }

    #[tokio::test]
    async fn stage6_upload_limit_pause_resume_all_and_peer_explorer_test() {
        let base_dir =
            std::env::temp_dir().join(format!("shadowshare_stage6_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base_dir);
        let seed_dir = base_dir.join("seed");
        let seed_persist = base_dir.join("seed_persist");
        let leech_dir = base_dir.join("leech");
        let leech_persist = base_dir.join("leech_persist");
        std::fs::create_dir_all(&seed_dir).unwrap();
        std::fs::create_dir_all(&seed_persist).unwrap();
        std::fs::create_dir_all(&leech_dir).unwrap();
        std::fs::create_dir_all(&leech_persist).unwrap();

        let payload = vec![0x7Cu8; 64 * 1024];
        let payload_path = seed_dir.join("stage6_asset.bin");
        std::fs::write(&payload_path, &payload).unwrap();

        let seeder_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let leecher_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };

        let seeder = TorrentManager::new_for_test(seed_dir, seed_persist, Some(seeder_port));
        let created = seeder
            .create_torrent_package(&payload_path, None, Some(16 * 1024), Vec::new())
            .await
            .unwrap();
        let seed_rec = seeder
            .start_seeding_created_torrent(&created.info_hash)
            .await
            .unwrap();

        // Runtime upload limit adjustment
        let limited = seeder.set_upload_limit_bps(Some(512 * 1024)).await.unwrap();
        assert_eq!(limited.upload_limit_bps, Some(512 * 1024));
        assert!(
            !limited.seeding_enabled,
            "Auto-sharing must remain OFF by default"
        );

        let unlimited = seeder.set_upload_limit_bps(Some(0)).await.unwrap();
        assert_eq!(unlimited.upload_limit_bps, None);

        // Wait for seeder to become live
        for _ in 0..40 {
            let snap = seeder.snapshot().await;
            if snap.torrents.iter().any(|t| {
                t.id == seed_rec.id
                    && matches!(
                        t.status,
                        TorrentStatusKind::ReadyToShare | TorrentStatusKind::Seeding
                    )
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Connect leecher so Peer Explorer has a real live peer to inspect
        let leecher =
            TorrentManager::new_for_test(leech_dir.clone(), leech_persist, Some(leecher_port));
        let saved_torrent = seeder
            .save_created_torrent_file(&created.info_hash, &base_dir.join("stage6.torrent"))
            .await
            .unwrap();
        let torrent_bytes = std::fs::read(&saved_torrent).unwrap();
        let seeder_addr = std::net::SocketAddr::from(([127, 0, 0, 1], seeder_port));
        let leech_rec = leecher
            .start_torrent_bytes_with_peers_for_test(
                torrent_bytes,
                leech_dir,
                Some(vec![seeder_addr]),
                false,
            )
            .await
            .unwrap();

        let mut saw_peer = false;
        for _ in 0..60 {
            if let Ok(peers_snap) = leecher.get_torrent_peers(leech_rec.id).await {
                if !peers_snap.peers.is_empty() {
                    for p in &peers_snap.peers {
                        assert!(p.peer_label.starts_with("Peer #"));
                        assert!(p.country.is_none(), "Country must never be fabricated");
                    }
                    saw_peer = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            saw_peer,
            "Peer Explorer should report real connected/discovered peer"
        );

        // Pause All Sharing and Resume Sharing
        let paused_all = seeder.pause_all_seeding().await.unwrap();
        assert!(!paused_all.seeding_enabled);
        assert!(
            paused_all
                .torrents
                .iter()
                .all(|t| t.status == TorrentStatusKind::Completed && !t.is_seeding)
        );

        let resumed_all = seeder.resume_all_seeding().await.unwrap();
        assert!(resumed_all.torrents.iter().any(|t| matches!(
            t.status,
            TorrentStatusKind::ReadyToShare
                | TorrentStatusKind::Seeding
                | TorrentStatusKind::Initializing
        )));

        leecher.shutdown().await;
        seeder.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    async fn stage6_1_tracker_and_trackerless_bencode_serialization_test() {
        let base_dir =
            std::env::temp_dir().join(format!("shadowshare_stage6_1_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base_dir);
        let src_dir = base_dir.join("src");
        let persist_dir = base_dir.join("persist");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&persist_dir).unwrap();

        let payload_path = src_dir.join("interop_sample.bin");
        std::fs::write(&payload_path, vec![0xABu8; 32 * 1024]).unwrap();

        let port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let manager = TorrentManager::new_for_test(src_dir, persist_dir, Some(port));

        // 1. Multi-tracker serialization: must populate `announce` (primary) and `announce-list` tiers
        let trackers = vec![
            "udp://tracker.opentrackr.org:1337/announce".to_string(),
            "https://torrent.ubuntu.com/announce".to_string(),
        ];
        let with_trackers = manager
            .create_torrent_package(&payload_path, None, Some(16 * 1024), trackers.clone())
            .await
            .unwrap();
        let tracked_torrent_path = manager
            .save_created_torrent_file(&with_trackers.info_hash, &base_dir.join("tracked.torrent"))
            .await
            .unwrap();
        let tracked_bytes = std::fs::read(&tracked_torrent_path).unwrap();
        let parsed_tracked = librqbit::torrent_from_bytes(&tracked_bytes).unwrap();
        assert_eq!(
            parsed_tracked
                .announce
                .as_ref()
                .and_then(|b| std::str::from_utf8(b.as_ref()).ok()),
            Some("udp://tracker.opentrackr.org:1337/announce"),
            "Primary tracker must be serialized into `announce`"
        );
        assert_eq!(parsed_tracked.announce_list.len(), 2);
        let preview_tracked = validate_torrent_bytes(&tracked_bytes).unwrap();
        assert_eq!(preview_tracked.trackers, trackers);

        let (_, magnet_tracked) = validate_magnet_uri(&with_trackers.magnet_uri).unwrap();
        assert_eq!(magnet_tracked.info_hash, with_trackers.info_hash);
        assert_eq!(magnet_tracked.trackers, trackers);

        // 2. Trackerless serialization: must omit both `announce` and `announce-list` (no `[[]]`)
        let trackerless = manager
            .create_torrent_package(&payload_path, None, Some(16 * 1024), Vec::new())
            .await
            .unwrap();
        let trackerless_path = manager
            .save_created_torrent_file(
                &trackerless.info_hash,
                &base_dir.join("trackerless.torrent"),
            )
            .await
            .unwrap();
        let trackerless_bytes = std::fs::read(&trackerless_path).unwrap();
        let raw_ascii = String::from_utf8_lossy(&trackerless_bytes);
        assert!(
            !raw_ascii.contains("announce-list"),
            "Trackerless torrent must omit empty announce-list"
        );
        assert!(
            !raw_ascii.contains("8:announce"),
            "Trackerless torrent must omit empty announce"
        );
        let preview_trackerless = validate_torrent_bytes(&trackerless_bytes).unwrap();
        assert!(preview_trackerless.trackers.is_empty());

        let (_, magnet_trackerless) = validate_magnet_uri(&trackerless.magnet_uri).unwrap();
        assert_eq!(magnet_trackerless.info_hash, trackerless.info_hash);
        assert!(magnet_trackerless.trackers.is_empty());

        // 3. NAT diagnostics honest default before external check + real bound listen ports
        let _ = manager.ensure_session().await.unwrap();
        let snap = manager.snapshot().await;
        assert_eq!(
            snap.nat_diagnostics.reachability_status,
            "NAT status unknown"
        );
        assert_eq!(
            snap.nat_diagnostics.port_mapping_status,
            "Port mapping unknown"
        );
        assert_eq!(snap.nat_diagnostics.tcp_listen_port, Some(port));
        assert!(!snap.utp_enabled);
        assert_eq!(snap.nat_diagnostics.udp_listen_port, None);
        assert_eq!(snap.nat_diagnostics.udp_status, "Disabled (TCP-only mode)");

        manager.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn ipv6_globally_routable_filtering() {
        assert!(!crate::torrent::nat::is_globally_routable_ipv6(
            "fe80::1".parse().unwrap()
        ));
        assert!(!crate::torrent::nat::is_globally_routable_ipv6(
            "fd00::1".parse().unwrap()
        ));
        assert!(!crate::torrent::nat::is_globally_routable_ipv6(
            "::1".parse().unwrap()
        ));
        assert!(!crate::torrent::nat::is_globally_routable_ipv6(
            "2001:db8::1".parse().unwrap()
        ));
        assert!(crate::torrent::nat::is_globally_routable_ipv6(
            "2001:4860:4860::8888".parse().unwrap()
        ));
    }

    #[test]
    fn cgnat_and_private_ipv4_detection() {
        assert!(is_cgnat_or_private_ipv4("100.64.0.1".parse().unwrap()));
        assert!(is_cgnat_or_private_ipv4("100.127.255.254".parse().unwrap()));
        assert!(is_cgnat_or_private_ipv4("192.168.1.1".parse().unwrap()));
        assert!(is_cgnat_or_private_ipv4("10.0.0.1".parse().unwrap()));
        assert!(is_cgnat_or_private_ipv4("172.16.0.1".parse().unwrap()));
        assert!(!is_cgnat_or_private_ipv4("120.60.65.197".parse().unwrap()));
        assert!(!is_cgnat_or_private_ipv4("8.8.8.8".parse().unwrap()));
    }

    #[tokio::test]
    async fn manual_peer_add_distinguishes_reachable_vs_refused_and_not_connected() {
        let base_dir = std::env::temp_dir().join(format!(
            "shadowshare-manual-peer-test-{}",
            current_epoch_ms()
        ));
        let source_dir = base_dir.join("src");
        let download_dir = base_dir.join("dl");
        std::fs::create_dir_all(&source_dir).unwrap();
        std::fs::create_dir_all(&download_dir).unwrap();
        let payload_path = source_dir.join("sample.bin");
        std::fs::write(&payload_path, vec![0xABu8; 32 * 1024]).unwrap();

        let port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let manager = TorrentManager::new_for_test(source_dir, download_dir, Some(port));
        let created = manager
            .create_torrent_package(&payload_path, None, Some(16 * 1024), Vec::new())
            .await
            .unwrap();
        let seeded = manager
            .start_seeding_created_torrent(&created.info_hash)
            .await
            .unwrap();

        // Invalid address must fail cleanly
        assert!(
            manager
                .add_manual_peer(seeded.id, "not-an-ip")
                .await
                .is_err()
        );

        // Bind a reachable local TCP listener
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let reachable_addr = listener.local_addr().unwrap();
        let accept_task = tokio::spawn(async move {
            let _ = listener.accept().await;
        });

        let snap1 = manager
            .add_manual_peer(seeded.id, &reachable_addr.to_string())
            .await
            .unwrap();
        assert_eq!(snap1.manual_peers.len(), 1);
        assert_eq!(snap1.manual_peers[0].peer_addr, reachable_addr.to_string());
        assert_eq!(
            snap1.manual_peers[0].probe_status,
            "TCP reachable (manual peer recorded)"
        );
        assert!(!snap1.manual_peers[0].connected);
        let _ = accept_task.await;

        // Find a closed local port for refused probe
        let closed_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let closed_addr = format!("127.0.0.1:{closed_port}");
        let snap2 = manager
            .add_manual_peer(seeded.id, &closed_addr)
            .await
            .unwrap();
        assert_eq!(snap2.manual_peers.len(), 2);
        let closed_entry = snap2
            .manual_peers
            .iter()
            .find(|p| p.peer_addr == closed_addr)
            .unwrap();
        assert!(!closed_entry.connected);
        assert_eq!(closed_entry.probe_status, "TCP connection refused by peer");

        manager.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    async fn sustained_remote_upload_with_rate_limit_and_timeout_config_test() {
        let base_dir = std::env::temp_dir().join(format!(
            "shadowshare_sustained_upload_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&base_dir);
        let seeder_src = base_dir.join("seeder_src");
        let seeder_persist = base_dir.join("seeder_persist");
        let leecher_dl = base_dir.join("leecher_dl");
        let leecher_persist = base_dir.join("leecher_persist");
        std::fs::create_dir_all(&seeder_src).unwrap();
        std::fs::create_dir_all(&seeder_persist).unwrap();
        std::fs::create_dir_all(&leecher_dl).unwrap();
        std::fs::create_dir_all(&leecher_persist).unwrap();

        // 6 MiB payload (> 4.5 MB observed drop point) to verify sustained multi-piece upload
        let payload_size = 6 * 1024 * 1024usize;
        let mut payload = vec![0u8; payload_size];
        for (i, byte) in payload.iter_mut().enumerate() {
            *byte = ((i * 31 + 7) & 0xFF) as u8;
        }
        let payload_path = seeder_src.join("sustained_payload.bin");
        std::fs::write(&payload_path, &payload).unwrap();

        let seeder_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let leecher_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };

        let seeder = TorrentManager::new_for_test(seeder_src, seeder_persist, Some(seeder_port));
        let leecher = TorrentManager::new_for_test(leecher_dl, leecher_persist, Some(leecher_port));

        // Verify sub-chunk upload limit clamps safely to MIN_UPLOAD_LIMIT_BPS (32 KiB/s)
        // instead of crashing task_upload_scheduler, then raise to 4 MiB/s for fast sustained transfer.
        let clamped_snap = seeder.set_upload_limit_bps(Some(1024)).await.unwrap();
        assert_eq!(clamped_snap.upload_limit_bps, Some(MIN_UPLOAD_LIMIT_BPS));
        let _ = seeder
            .set_upload_limit_bps(Some(4 * 1024 * 1024))
            .await
            .unwrap();

        let created = seeder
            .create_torrent_package(&payload_path, None, Some(64 * 1024), Vec::new())
            .await
            .unwrap();
        let torrent_file = base_dir.join("sustained_payload.torrent");
        seeder
            .save_created_torrent_file(&created.info_hash, &torrent_file)
            .await
            .unwrap();
        let seeded = seeder
            .start_seeding_created_torrent(&created.info_hash)
            .await
            .unwrap();

        let seeder_session = seeder.ensure_session().await.unwrap();
        let leecher_session = leecher.ensure_session().await.unwrap();
        let seeder_listen = seeder_session
            .listen_addr()
            .expect("seeder should listen on TCP");
        let peer_addr: std::net::SocketAddr = format!("127.0.0.1:{}", seeder_listen.port())
            .parse()
            .unwrap();

        let torrent_bytes = std::fs::read(&torrent_file).unwrap();
        let add_opts = AddTorrentOptions {
            overwrite: true,
            initial_peers: Some(vec![peer_addr]),
            output_folder: Some(base_dir.join("leecher_dl").to_string_lossy().into_owned()),
            ..Default::default()
        };
        let dl_handle = leecher_session
            .add_torrent(AddTorrent::from_bytes(torrent_bytes), Some(add_opts))
            .await
            .unwrap()
            .into_handle()
            .unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let st = dl_handle.stats();
            if st.finished && st.progress_bytes == payload_size as u64 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "Sustained 6 MiB upload did not complete within 30s (progress={}/{})",
                st.progress_bytes,
                payload_size
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let seeder_snap = seeder.snapshot().await;
        let seeder_rec = seeder_snap
            .torrents
            .iter()
            .find(|t| t.id == seeded.id)
            .unwrap();
        assert!(
            seeder_rec.uploaded_bytes >= payload_size as u64,
            "Seeder should report >= 6 MiB uploaded, got {}",
            seeder_rec.uploaded_bytes
        );
        assert!(matches!(
            seeder_rec.status,
            TorrentStatusKind::ReadyToShare | TorrentStatusKind::Seeding
        ));

        leecher.shutdown().await;
        seeder.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    fn rfc3174_sha1(data: &[u8]) -> [u8; 20] {
        let mut h0: u32 = 0x6745_2301;
        let mut h1: u32 = 0xEFCD_AB89;
        let mut h2: u32 = 0x98BA_DCFE;
        let mut h3: u32 = 0x1032_5476;
        let mut h4: u32 = 0xC3D2_E1F0;

        let bit_len = (data.len() as u64).wrapping_mul(8);
        let mut msg = data.to_vec();
        msg.push(0x80);
        while (msg.len() % 64) != 56 {
            msg.push(0);
        }
        msg.extend_from_slice(&bit_len.to_be_bytes());

        for chunk in msg.chunks_exact(64) {
            let mut w = [0u32; 80];
            for (i, word) in chunk.chunks_exact(4).enumerate() {
                w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
            }
            for i in 16..80 {
                w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
            }
            let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
            for (i, &wi) in w.iter().enumerate() {
                let (f, k) = match i {
                    0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                    20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                    40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDCu32),
                    _ => (b ^ c ^ d, 0xCA62_C1D6u32),
                };
                let temp = a
                    .rotate_left(5)
                    .wrapping_add(f)
                    .wrapping_add(e)
                    .wrapping_add(k)
                    .wrapping_add(wi);
                e = d;
                d = c;
                c = b.rotate_left(30);
                b = a;
                a = temp;
            }
            h0 = h0.wrapping_add(a);
            h1 = h1.wrapping_add(b);
            h2 = h2.wrapping_add(c);
            h3 = h3.wrapping_add(d);
            h4 = h4.wrapping_add(e);
        }

        let mut out = [0u8; 20];
        for (idx, h) in [h0, h1, h2, h3, h4].iter().enumerate() {
            out[idx * 4..idx * 4 + 4].copy_from_slice(&h.to_be_bytes());
        }
        out
    }

    #[derive(Debug, Clone)]
    enum RawBencode {
        Int(i64),
        Bytes(Vec<u8>),
        List(#[allow(dead_code)] Vec<RawBencode>),
        Dict(Vec<(Vec<u8>, RawBencode)>),
    }

    fn parse_raw_bencode(input: &[u8]) -> Result<(RawBencode, &[u8]), String> {
        let first = *input.first().ok_or("unexpected EOF")?;
        match first {
            b'i' => {
                let end = input
                    .iter()
                    .position(|&b| b == b'e')
                    .ok_or("unterminated int")?;
                let num_str =
                    std::str::from_utf8(&input[1..end]).map_err(|_| "invalid int utf8")?;
                let val: i64 = num_str.parse().map_err(|_| "invalid int")?;
                Ok((RawBencode::Int(val), &input[end + 1..]))
            }
            b'l' => {
                let mut rest = &input[1..];
                let mut items = Vec::new();
                while !rest.starts_with(b"e") {
                    let (item, next) = parse_raw_bencode(rest)?;
                    items.push(item);
                    rest = next;
                }
                Ok((RawBencode::List(items), &rest[1..]))
            }
            b'd' => {
                let mut rest = &input[1..];
                let mut entries = Vec::new();
                while !rest.starts_with(b"e") {
                    let (key_val, after_key) = parse_raw_bencode(rest)?;
                    let key = match key_val {
                        RawBencode::Bytes(b) => b,
                        _ => return Err("dict key must be bytes".to_string()),
                    };
                    let (val, next) = parse_raw_bencode(after_key)?;
                    entries.push((key, val));
                    rest = next;
                }
                Ok((RawBencode::Dict(entries), &rest[1..]))
            }
            b'0'..=b'9' => {
                let colon = input
                    .iter()
                    .position(|&b| b == b':')
                    .ok_or("missing colon in byte string")?;
                let len_str =
                    std::str::from_utf8(&input[..colon]).map_err(|_| "invalid len utf8")?;
                let len: usize = len_str.parse().map_err(|_| "invalid len")?;
                let start = colon + 1;
                let end = start + len;
                if input.len() < end {
                    return Err("truncated byte string".to_string());
                }
                Ok((RawBencode::Bytes(input[start..end].to_vec()), &input[end..]))
            }
            other => Err(format!("invalid bencode prefix byte: {other}")),
        }
    }

    fn extract_raw_info_slice(torrent_bytes: &[u8]) -> Result<&[u8], String> {
        // Walk top-level dict to find exact raw bytes of `4:info...` value
        if !torrent_bytes.starts_with(b"d") {
            return Err("top-level torrent is not dict".to_string());
        }
        let mut rest = &torrent_bytes[1..];
        while !rest.starts_with(b"e") {
            let (k, after_k) = parse_raw_bencode(rest)?;
            let val_start_ptr = after_k.as_ptr() as usize;
            let (_, after_v) = parse_raw_bencode(after_k)?;
            let val_end_ptr = after_v.as_ptr() as usize;
            if matches!(k, RawBencode::Bytes(ref kb) if kb.as_slice() == b"info") {
                let offset = val_start_ptr - torrent_bytes.as_ptr() as usize;
                let len = val_end_ptr - val_start_ptr;
                return Ok(&torrent_bytes[offset..offset + len]);
            }
            rest = after_v;
        }
        Err("missing info dict".to_string())
    }

    async fn read_bt_message<R: tokio::io::AsyncRead + Unpin>(
        reader: &mut R,
    ) -> Result<(u8, Vec<u8>), String> {
        use tokio::io::AsyncReadExt;
        let mut len_buf = [0u8; 4];
        reader
            .read_exact(&mut len_buf)
            .await
            .map_err(|e| format!("read len failed: {e}"))?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 {
            return Ok((255, Vec::new())); // KeepAlive sentinel
        }
        let mut payload = vec![0u8; len];
        reader
            .read_exact(&mut payload)
            .await
            .map_err(|e| format!("read msg payload failed (len={len}): {e}"))?;
        let id = payload[0];
        Ok((id, payload[1..].to_vec()))
    }

    #[tokio::test]
    async fn cross_client_bep3_qbittorrent_interop_repro_test() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let base_dir = std::env::temp_dir().join(format!(
            "shadowshare_xclient_repro_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&base_dir);
        let src_dir = base_dir.join("src");
        let persist_dir = base_dir.join("persist");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&persist_dir).unwrap();

        let seeder_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let seeder = TorrentManager::new_for_test(src_dir.clone(), persist_dir, Some(seeder_port));
        let _ = seeder
            .set_upload_limit_bps(Some(4 * 1024 * 1024))
            .await
            .unwrap();

        // First check exact-multiple behavior (6 MiB / 256 KiB = 24 exact pieces):
        let exact_path = src_dir.join("exact_6mb.bin");
        std::fs::write(&exact_path, vec![0xCDu8; 6 * 1024 * 1024]).unwrap();
        let exact_created = seeder
            .create_torrent_package(&exact_path, None, Some(256 * 1024), Vec::new())
            .await
            .unwrap();
        let exact_torrent = base_dir.join("exact_6mb.torrent");
        seeder
            .save_created_torrent_file(&exact_created.info_hash, &exact_torrent)
            .await
            .unwrap();
        let exact_raw = std::fs::read(&exact_torrent).unwrap();
        let (exact_parsed, _) = parse_raw_bencode(&exact_raw).unwrap();
        if let RawBencode::Dict(entries) = exact_parsed {
            if let Some((_, RawBencode::Dict(info_entries))) =
                entries.iter().find(|(k, _)| k.as_slice() == b"info")
            {
                if let Some((_, RawBencode::Bytes(pieces))) =
                    info_entries.iter().find(|(k, _)| k.as_slice() == b"pieces")
                {
                    assert_eq!(
                        pieces.len(),
                        24 * 20,
                        "Exact-multiple 6 MiB / 256 KiB must emit exactly 24 * 20 = 480 piece hash bytes"
                    );
                }
            }
        }

        // Create a 6 MiB + 64 KiB payload (25 pieces, > 4.5 MB observed drop point)
        let payload_size = 6 * 1024 * 1024 + 64 * 1024usize;
        let mut payload = vec![0u8; payload_size];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = ((i.wrapping_mul(131).wrapping_add(17)) & 0xFF) as u8;
        }
        let payload_path = src_dir.join("repro_6mb.bin");
        std::fs::write(&payload_path, &payload).unwrap();

        let trackers = vec![
            "udp://tracker.opentrackr.org:1337/announce".to_string(),
            "https://tracker.tamersunion.org:443/announce".to_string(),
        ];
        let created = seeder
            .create_torrent_package(&payload_path, None, Some(256 * 1024), trackers.clone())
            .await
            .unwrap();
        let torrent_path = base_dir.join("repro_6mb.torrent");
        seeder
            .save_created_torrent_file(&created.info_hash, &torrent_path)
            .await
            .unwrap();

        // Audit 1: Independent raw BEP-3 bencode & SHA-1 info_hash verification
        let raw_bytes = std::fs::read(&torrent_path).unwrap();
        let (parsed_root, trailing) = parse_raw_bencode(&raw_bytes).unwrap();
        assert!(trailing.is_empty(), "Unexpected trailing bytes in .torrent");
        let top_dict = match parsed_root {
            RawBencode::Dict(entries) => entries,
            _ => panic!("Top level must be dict"),
        };
        // Verify dictionary keys are strictly lexicographically sorted per BEP-3
        for w in top_dict.windows(2) {
            assert!(
                w[0].0 < w[1].0,
                "Top-level bencode keys not sorted: {:?} >= {:?}",
                String::from_utf8_lossy(&w[0].0),
                String::from_utf8_lossy(&w[1].0)
            );
        }
        let raw_info = extract_raw_info_slice(&raw_bytes).unwrap();
        let computed_info_hash = rfc3174_sha1(raw_info);
        let computed_hex: String = computed_info_hash
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(computed_hex, created.info_hash);

        let pieces_bytes = match top_dict
            .iter()
            .find(|(k, _)| k.as_slice() == b"info")
            .unwrap()
            .1
        {
            RawBencode::Dict(ref info_entries) => {
                for w in info_entries.windows(2) {
                    assert!(
                        w[0].0 < w[1].0,
                        "Info dict keys not sorted: {:?} >= {:?}",
                        String::from_utf8_lossy(&w[0].0),
                        String::from_utf8_lossy(&w[1].0)
                    );
                }
                match info_entries
                    .iter()
                    .find(|(k, _)| k.as_slice() == b"pieces")
                    .unwrap()
                    .1
                {
                    RawBencode::Bytes(ref b) => b.clone(),
                    _ => panic!("pieces must be bytes"),
                }
            }
            _ => panic!("info must be dict"),
        };
        assert_eq!(pieces_bytes.len(), 25 * 20);

        // Start seeding in SHADOWSHARE
        let seeded = seeder
            .start_seeding_created_torrent(&created.info_hash)
            .await
            .unwrap();
        for _ in 0..50 {
            let snap = seeder.snapshot().await;
            if let Some(t) = snap.torrents.iter().find(|t| t.id == seeded.id) {
                if matches!(
                    t.status,
                    TorrentStatusKind::ReadyToShare | TorrentStatusKind::Seeding
                ) {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Audit 2: Independent qBittorrent-emulating raw TCP BEP-3/BEP-10 peer
        let listen_addr = seeder
            .ensure_session()
            .await
            .unwrap()
            .listen_addr()
            .unwrap();
        let mut stream =
            tokio::net::TcpStream::connect(format!("127.0.0.1:{}", listen_addr.port()))
                .await
                .unwrap();

        // Send qBittorrent-style handshake (BEP-10 ext 0x10 in byte 5 + BEP-5 DHT 0x01 in byte 7)
        let mut hs = Vec::with_capacity(68);
        hs.push(19u8);
        hs.extend_from_slice(b"BitTorrent protocol");
        let mut reserved = [0u8; 8];
        reserved[5] = 0x10; // BEP-10 Extended
        reserved[7] = 0x01; // BEP-5 DHT
        hs.extend_from_slice(&reserved);
        hs.extend_from_slice(&computed_info_hash);
        hs.extend_from_slice(b"-qB5000-0123456789ab");
        stream.write_all(&hs).await.unwrap();

        let mut peer_hs = [0u8; 68];
        stream.read_exact(&mut peer_hs).await.unwrap();
        assert_eq!(&peer_hs[1..20], b"BitTorrent protocol");
        assert_eq!(&peer_hs[28..48], &computed_info_hash);
        assert_ne!(&peer_hs[48..68], b"-qB5000-0123456789ab");

        // Send BEP-10 Extended Handshake
        let ext_hs_bencode =
            b"d1:md11:ut_metadatai2e6:ut_pexi1ee4:reqqi250e1:v17:qBittorrent/5.0.0e";
        let mut ext_pkt = Vec::new();
        ext_pkt.extend_from_slice(&((2 + ext_hs_bencode.len()) as u32).to_be_bytes());
        ext_pkt.push(20u8);
        ext_pkt.push(0u8);
        ext_pkt.extend_from_slice(ext_hs_bencode);
        stream.write_all(&ext_pkt).await.unwrap();

        // Read Extended Handshake, Bitfield (must have all 24 bits set), Unchoke
        let mut got_bitfield = false;
        let mut got_unchoke = false;
        let mut peer_ut_metadata_id: Option<u8> = None;
        for _ in 0..8 {
            let (id, body) = read_bt_message(&mut stream).await.unwrap();
            match id {
                20 if body.first() == Some(&0) => {
                    let (val, _) = parse_raw_bencode(&body[1..]).unwrap();
                    if let RawBencode::Dict(d) = val {
                        if let Some((_, RawBencode::Dict(m))) =
                            d.iter().find(|(k, _)| k.as_slice() == b"m")
                        {
                            if let Some((_, RawBencode::Int(mid))) =
                                m.iter().find(|(k, _)| k.as_slice() == b"ut_metadata")
                            {
                                peer_ut_metadata_id = Some(*mid as u8);
                            }
                        }
                    }
                }
                5 => {
                    assert_eq!(body.len(), 4, "25 pieces -> 4 bitfield bytes");
                    assert_eq!(
                        body,
                        vec![0xFF, 0xFF, 0xFF, 0x80],
                        "Seeder must have all 25 bits set in bitfield"
                    );
                    got_bitfield = true;
                }
                1 => {
                    got_unchoke = true;
                }
                _ => {}
            }
            if got_bitfield && got_unchoke && peer_ut_metadata_id.is_some() {
                break;
            }
        }
        assert!(got_bitfield, "Seeder never sent Bitfield");
        assert!(got_unchoke, "Seeder never sent Unchoke");
        let ut_meta_id = peer_ut_metadata_id.expect("Seeder must advertise ut_metadata");

        // Request ut_metadata piece 0 from SHADOWSHARE seeder (magnet metadata verification)
        let meta_req_bencode = b"d8:msg_typei0e5:piecei0ee";
        let mut meta_req_pkt = Vec::new();
        meta_req_pkt.extend_from_slice(&((2 + meta_req_bencode.len()) as u32).to_be_bytes());
        meta_req_pkt.push(20u8);
        meta_req_pkt.push(ut_meta_id);
        meta_req_pkt.extend_from_slice(meta_req_bencode);
        stream.write_all(&meta_req_pkt).await.unwrap();

        let (mid, mbody) = read_bt_message(&mut stream).await.unwrap();
        assert_eq!(mid, 20, "Expected ut_metadata data extended message");
        assert_eq!(mbody[0], 2, "Expected our advertised ut_metadata id=2");
        let (_, meta_slice) = parse_raw_bencode(&mbody[1..]).unwrap();
        assert_eq!(
            rfc3174_sha1(meta_slice),
            computed_info_hash,
            "ut_metadata returned by seeder must SHA-1 match info_hash"
        );

        // Send Interested and download ALL 25 pieces (6.06 MiB)
        stream.write_all(&[0, 0, 0, 1, 2]).await.unwrap(); // Interested
        let piece_len = 256 * 1024usize;
        let chunk_len = 16 * 1024usize;
        let mut downloaded = vec![0u8; payload_size];

        for piece_idx in 0..25u32 {
            let this_piece_len = if piece_idx == 24 {
                64 * 1024usize
            } else {
                piece_len
            };
            let chunks_in_piece = this_piece_len / chunk_len;
            for chunk_idx in 0..chunks_in_piece {
                let begin = (chunk_idx * chunk_len) as u32;
                let mut req = Vec::with_capacity(17);
                req.extend_from_slice(&13u32.to_be_bytes());
                req.push(6u8); // Request
                req.extend_from_slice(&piece_idx.to_be_bytes());
                req.extend_from_slice(&begin.to_be_bytes());
                req.extend_from_slice(&(chunk_len as u32).to_be_bytes());
                stream.write_all(&req).await.unwrap();
            }

            // Pause 1.5s mid-transfer at piece 18 (~4.5 MB boundary) and send KeepAlive
            if piece_idx == 18 {
                tokio::time::sleep(Duration::from_millis(1500)).await;
                stream.write_all(&[0, 0, 0, 0]).await.unwrap(); // KeepAlive
            }

            let mut received_chunks = 0usize;
            while received_chunks < chunks_in_piece {
                let (id, body) = read_bt_message(&mut stream).await.unwrap();
                if id == 7 {
                    let idx = u32::from_be_bytes([body[0], body[1], body[2], body[3]]) as usize;
                    let begin = u32::from_be_bytes([body[4], body[5], body[6], body[7]]) as usize;
                    let block = &body[8..];
                    assert_eq!(block.len(), chunk_len);
                    let abs_off = idx * piece_len + begin;
                    downloaded[abs_off..abs_off + block.len()].copy_from_slice(block);
                    received_chunks += 1;
                }
            }

            // Independently verify SHA-1 of each piece
            let start_off = piece_idx as usize * piece_len;
            let piece_slice = &downloaded[start_off..start_off + this_piece_len];
            let expected_sha =
                &pieces_bytes[piece_idx as usize * 20..(piece_idx as usize + 1) * 20];
            assert_eq!(
                &rfc3174_sha1(piece_slice),
                expected_sha,
                "Piece {piece_idx} SHA-1 mismatch from SHADOWSHARE seeder!"
            );
        }
        assert_eq!(downloaded, payload, "Full 6 MiB payload mismatch");

        // Audit 3: Test what happens when a peer sends BEP-5 DHT Port (msg_id=9) on the wire
        let mut port_test_stream =
            tokio::net::TcpStream::connect(format!("127.0.0.1:{}", listen_addr.port()))
                .await
                .unwrap();
        let mut hs2 = Vec::with_capacity(68);
        hs2.push(19u8);
        hs2.extend_from_slice(b"BitTorrent protocol");
        hs2.extend_from_slice(&reserved);
        hs2.extend_from_slice(&computed_info_hash);
        hs2.extend_from_slice(b"-qB5000-0123456789ac");
        port_test_stream.write_all(&hs2).await.unwrap();
        let mut peer_hs2 = [0u8; 68];
        port_test_stream.read_exact(&mut peer_hs2).await.unwrap();
        port_test_stream.write_all(&ext_pkt).await.unwrap();
        // Send BEP-5 DHT Port(6881) (msg_id=9, payload=u16 big endian)
        port_test_stream
            .write_all(&[0, 0, 0, 3, 9, 0x1A, 0xE1])
            .await
            .unwrap();
        // Also send a Request right after Port(9) to check if librqbit dropped the connection!
        let mut req0 = Vec::with_capacity(17);
        req0.extend_from_slice(&13u32.to_be_bytes());
        req0.push(6u8);
        req0.extend_from_slice(&0u32.to_be_bytes());
        req0.extend_from_slice(&0u32.to_be_bytes());
        req0.extend_from_slice(&(chunk_len as u32).to_be_bytes());
        let _ = port_test_stream.write_all(&req0).await;
        let port_msg_res = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match read_bt_message(&mut port_test_stream).await {
                    Ok((7, _)) => return Ok::<_, String>("SURVIVED_PORT_MSG"),
                    Ok(_) => continue,
                    Err(e) => return Err(e),
                }
            }
        })
        .await;
        eprintln!(
            "[REPRO-AUDIT] qBittorrent Port(9) compatibility check result: {:?}",
            port_msg_res
        );
        assert!(
            matches!(port_msg_res, Ok(Ok("SURVIVED_PORT_MSG"))),
            "Peer sending BEP-5 Port(9) must remain connected and receive requested pieces, got {:?}",
            port_msg_res
        );

        drop(stream);
        drop(port_test_stream);
        seeder.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    async fn phase1_phase3_create_torrent_edge_cases_and_custom_name_test() {
        let base_dir = std::env::temp_dir().join(format!(
            "shadowshare_phase1_3_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&base_dir);
        let src_dir = base_dir.join("src");
        let persist_dir = base_dir.join("persist");
        let leech_dl = base_dir.join("leech_dl");
        let leech_persist = base_dir.join("leech_persist");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&persist_dir).unwrap();
        std::fs::create_dir_all(&leech_dl).unwrap();
        std::fs::create_dir_all(&leech_persist).unwrap();

        let seeder_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let leecher_port = {
            let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            sock.local_addr().unwrap().port()
        };
        let seeder = TorrentManager::new_for_test(src_dir.clone(), persist_dir, Some(seeder_port));

        // 1. Exact-multiple torrent validates pieces.len() == total_pieces * 20
        let exact_file = src_dir.join("exact_128k.bin");
        std::fs::write(&exact_file, vec![0x33u8; 128 * 1024]).unwrap();
        let exact_created = seeder
            .create_torrent_package(&exact_file, None, Some(16 * 1024), Vec::new())
            .await
            .unwrap();
        let exact_torrent = base_dir.join("exact_128k.torrent");
        seeder
            .save_created_torrent_file(&exact_created.info_hash, &exact_torrent)
            .await
            .unwrap();
        let exact_bytes = std::fs::read(&exact_torrent).unwrap();
        let exact_preview = validate_torrent_bytes(&exact_bytes).unwrap();
        assert_eq!(exact_preview.total_size_bytes, 128 * 1024);

        // Corrupt `pieces` length in validate_torrent_bytes must be rejected:
        // Replace `6:pieces160:<160 bytes>` with `6:pieces180:<180 bytes>`
        let marker = b"6:pieces160:";
        let pos = exact_bytes
            .windows(marker.len())
            .position(|w| w == marker)
            .expect("Expected 6:pieces160: in bencoded exact_128k torrent");
        let mut corrupt_bytes = Vec::with_capacity(exact_bytes.len() + 20);
        corrupt_bytes.extend_from_slice(&exact_bytes[..pos]);
        corrupt_bytes.extend_from_slice(b"6:pieces180:");
        corrupt_bytes.extend_from_slice(&exact_bytes[pos + marker.len()..pos + marker.len() + 160]);
        corrupt_bytes.extend_from_slice(&[0u8; 20]);
        corrupt_bytes.extend_from_slice(&exact_bytes[pos + marker.len() + 160..]);
        assert!(
            validate_torrent_bytes(&corrupt_bytes).is_err(),
            "validate_torrent_bytes must reject mismatched pieces.len()"
        );

        // 2. Multi-file folder ending with a 0-byte file retains final partial piece hash
        let zero_dir = base_dir.join("folder_zero_tail");
        std::fs::create_dir_all(&zero_dir).unwrap();
        let mut non_empty = vec![0x7Au8; 20 * 1024];
        non_empty[16 * 1024..].fill(0x91u8);
        std::fs::write(zero_dir.join("a_data.bin"), &non_empty).unwrap();
        std::fs::write(zero_dir.join("z_empty.txt"), &[]).unwrap();
        let zero_created = seeder
            .create_torrent_package(&zero_dir, None, Some(16 * 1024), Vec::new())
            .await
            .unwrap();
        let zero_torrent = base_dir.join("zero_tail.torrent");
        seeder
            .save_created_torrent_file(&zero_created.info_hash, &zero_torrent)
            .await
            .unwrap();
        let zero_bytes = std::fs::read(&zero_torrent).unwrap();
        let zero_preview = validate_torrent_bytes(&zero_bytes).unwrap();
        assert_eq!(zero_preview.files.len(), 2);
        assert_eq!(zero_preview.total_size_bytes, 20 * 1024);

        // 3. Single-file customName path resolution + sustained transfer + TCP-only uTP toggle
        let orig_file = src_dir.join("source_blob.bin");
        let custom_payload: Vec<u8> = (0..(40 * 1024)).map(|i| (i & 0xFF) as u8).collect();
        std::fs::write(&orig_file, &custom_payload).unwrap();
        let custom_created = seeder
            .create_torrent_package(
                &orig_file,
                Some("Renamed Share Asset.bin".to_string()),
                Some(16 * 1024),
                Vec::new(),
            )
            .await
            .unwrap();
        assert_eq!(custom_created.name, "Renamed Share Asset.bin");
        let custom_torrent = base_dir.join("custom.torrent");
        seeder
            .save_created_torrent_file(&custom_created.info_hash, &custom_torrent)
            .await
            .unwrap();
        let seeded = seeder
            .start_seeding_created_torrent(&custom_created.info_hash)
            .await
            .unwrap();

        let mut verified = false;
        for _ in 0..50 {
            let snap = seeder.snapshot().await;
            if let Some(t) = snap.torrents.iter().find(|t| t.id == seeded.id) {
                if t.downloaded_bytes == custom_payload.len() as u64
                    && matches!(
                        t.status,
                        TorrentStatusKind::ReadyToShare | TorrentStatusKind::Seeding
                    )
                {
                    verified = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            verified,
            "Single-file torrent with customName must resolve original file on disk and verify 100%"
        );

        let leecher =
            TorrentManager::new_for_test(leech_dl.clone(), leech_persist, Some(leecher_port));
        let seeder_addr = std::net::SocketAddr::from(([127, 0, 0, 1], seeder_port));
        let custom_bytes = std::fs::read(&custom_torrent).unwrap();
        let leech_rec = leecher
            .start_torrent_bytes_with_peers_for_test(
                custom_bytes,
                leech_dl.clone(),
                Some(vec![seeder_addr]),
                false,
            )
            .await
            .unwrap();

        let mut downloaded_ok = false;
        for _ in 0..60 {
            let snap = leecher.snapshot().await;
            if let Some(t) = snap.torrents.iter().find(|t| t.id == leech_rec.id) {
                if t.downloaded_bytes == custom_payload.len() as u64 {
                    downloaded_ok = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            downloaded_ok,
            "Leecher must download renamed single-file share"
        );
        assert_eq!(
            std::fs::read(leech_dl.join("Renamed Share Asset.bin")).unwrap(),
            custom_payload
        );

        // Verify TCP-only default + optional uTP toggle preserves TCP port
        let snap_tcp = seeder.snapshot().await;
        assert!(!snap_tcp.utp_enabled);
        assert_eq!(snap_tcp.nat_diagnostics.tcp_listen_port, Some(seeder_port));
        assert_eq!(snap_tcp.nat_diagnostics.udp_listen_port, None);
        let snap_utp = seeder.set_utp_enabled(true).await.unwrap();
        assert!(snap_utp.utp_enabled);
        assert_eq!(snap_utp.nat_diagnostics.tcp_listen_port, Some(seeder_port));
        assert_eq!(snap_utp.nat_diagnostics.udp_listen_port, Some(seeder_port));

        leecher.shutdown().await;
        seeder.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    #[ignore]
    async fn live_created_torrent_tracker_and_dht_probe_test() {
        let base_dir = std::env::temp_dir().join(format!(
            "shadowshare_live_probe_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&base_dir);
        let s1_dl = base_dir.join("s1_dl");
        let s1_p = base_dir.join("s1_p");
        let s2_dl = base_dir.join("s2_dl");
        let s2_p = base_dir.join("s2_p");
        std::fs::create_dir_all(&s1_dl).unwrap();
        std::fs::create_dir_all(&s1_p).unwrap();
        std::fs::create_dir_all(&s2_dl).unwrap();
        std::fs::create_dir_all(&s2_p).unwrap();

        let payload = vec![0x5Au8; 512 * 1024];
        let payload_path = s1_dl.join("live_probe_512k.bin");
        std::fs::write(&payload_path, &payload).unwrap();

        let seeder = TorrentManager::new();
        seeder.configure_storage(s1_dl.clone(), s1_p).await;
        let leecher = TorrentManager::new();
        leecher.configure_storage(s2_dl.clone(), s2_p).await;

        let trackers = vec![
            "udp://tracker.opentrackr.org:1337/announce".to_string(),
            "udp://open.stealth.si:80/announce".to_string(),
            "udp://tracker.torrent.eu.org:451/announce".to_string(),
            "https://tracker.tamersunion.org:443/announce".to_string(),
        ];
        let created = seeder
            .create_torrent_package(&payload_path, None, Some(64 * 1024), trackers)
            .await
            .unwrap();
        let torrent_path = base_dir.join("live_probe.torrent");
        seeder
            .save_created_torrent_file(&created.info_hash, &torrent_path)
            .await
            .unwrap();
        let seeded = seeder
            .start_seeding_created_torrent(&created.info_hash)
            .await
            .unwrap();
        let dl = leecher
            .start_torrent_file_download(&torrent_path, Some(s2_dl))
            .await
            .unwrap();

        for tick in 0..30 {
            let s_snap = seeder.snapshot().await;
            let l_snap = leecher.snapshot().await;
            let st = s_snap.torrents.iter().find(|t| t.id == seeded.id);
            let lt = l_snap.torrents.iter().find(|t| t.id == dl.id);
            if let (Some(st), Some(lt)) = (st, lt) {
                eprintln!(
                    "[LIVE-PROBE t={tick}s] seeder: status={:?} up={}B peers={}/{} dht={} listen={:?} | leecher: status={:?} dl={}/{} peers={}/{} dead={} dht={} tr={}",
                    st.status,
                    st.uploaded_bytes,
                    st.connected_peers,
                    st.seen_peers,
                    s_snap.nat_diagnostics.dht_status,
                    st.diagnostics.listen_addr,
                    lt.status,
                    lt.downloaded_bytes,
                    lt.total_bytes,
                    lt.connected_peers,
                    lt.seen_peers,
                    lt.diagnostics.failed_peers,
                    l_snap.nat_diagnostics.dht_status,
                    lt.diagnostics.tracker_status,
                );
                if lt.downloaded_bytes == lt.total_bytes {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        leecher.shutdown().await;
        seeder.shutdown().await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }
}
