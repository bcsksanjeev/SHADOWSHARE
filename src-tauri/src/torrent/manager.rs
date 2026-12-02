use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use librqbit::api::TorrentIdOrHash;
use librqbit::dht::DhtPersistenceConfig;
use librqbit::limits::LimitsConfig;
use librqbit::{
    AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, ManagedTorrent, Session,
    SessionOptions, SessionPersistenceConfig, TorrentStatsState,
};
use tokio::sync::Mutex;

use crate::torrent::state::{
    TorrentEngineSnapshot, TorrentFileEntry, TorrentMetadataPreview, TorrentRecord,
    TorrentStatusKind,
};
use crate::torrent::validation::{
    validate_destination_folder, validate_magnet_uri, validate_torrent_bytes,
    validate_torrent_relative_path,
};

struct TorrentManagerInner {
    default_download_dir: PathBuf,
    persistence_dir: PathBuf,
    dht_enabled: bool,
    disable_lsd: bool,
    listen_port: Option<u16>,
    seeding_enabled: bool,
    upload_limit_bps: Option<NonZeroU32>,
    user_consented_seed_ids: HashSet<usize>,
    output_folders: HashMap<usize, PathBuf>,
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
            disable_lsd: false,
            listen_port: None,
            seeding_enabled: false,
            upload_limit_bps: NonZeroU32::new(1024 * 1024),
            user_consented_seed_ids: HashSet::new(),
            output_folders: HashMap::new(),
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
                disable_lsd: true,
                listen_port,
                seeding_enabled: false,
                upload_limit_bps: None,
                user_consented_seed_ids: HashSet::new(),
                output_folders: HashMap::new(),
                session: None,
                session_error: None,
            })),
        }
    }

    pub async fn configure_storage(&self, default_download_dir: PathBuf, persistence_dir: PathBuf) {
        let _ = std::fs::create_dir_all(&default_download_dir);
        let _ = std::fs::create_dir_all(&persistence_dir);
        let mut guard = self.inner.lock().await;
        guard.default_download_dir = default_download_dir;
        guard.persistence_dir = persistence_dir;
    }

    pub async fn ensure_session(&self) -> Result<Arc<Session>, String> {
        let (
            existing,
            download_dir,
            persistence_dir,
            dht_enabled,
            disable_lsd,
            listen_port,
            upload_limit_bps,
        ) = {
            let guard = self.inner.lock().await;
            (
                guard.session.clone(),
                guard.default_download_dir.clone(),
                guard.persistence_dir.clone(),
                guard.dht_enabled,
                guard.disable_lsd,
                guard.listen_port,
                guard.upload_limit_bps,
            )
        };

        if let Some(session) = existing {
            return Ok(session);
        }

        validate_destination_folder(&download_dir)?;
        std::fs::create_dir_all(&persistence_dir)
            .map_err(|err| format!("Failed to prepare torrent persistence directory: {err}"))?;

        let dht_cfg = if dht_enabled {
            let mut cfg = librqbit::DhtSessionConfig::default();
            cfg.persistence = Some(DhtPersistenceConfig {
                dump_interval: None,
                config_filename: Some(persistence_dir.join("dht.json")),
            });
            Some(cfg)
        } else {
            None
        };

        let listen = listen_port.map(|port| ListenerOptions {
            mode: ListenerMode::TcpAndUtp,
            listen_addr: std::net::SocketAddr::from(([127, 0, 0, 1], port)),
            enable_upnp_port_forwarding: false,
            ..Default::default()
        });

        let opts = SessionOptions {
            dht: dht_cfg,
            fastresume: true,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(persistence_dir),
            }),
            listen,
            ratelimits: LimitsConfig {
                upload_bps: upload_limit_bps,
                download_bps: None,
            },
            disable_local_service_discovery: disable_lsd,
            client_name_and_version: Some("SHADOWSHARE/0.1.0".to_string()),
            ..Default::default()
        };

        match Session::new_with_opts(download_dir, opts).await {
            Ok(session) => {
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

    pub async fn inspect_torrent_file(&self, file_path: &Path) -> Result<TorrentMetadataPreview, String> {
        let bytes = tokio::fs::read(file_path)
            .await
            .map_err(|err| format!("Failed to read .torrent file: {err}"))?;
        validate_torrent_bytes(&bytes)
    }

    pub async fn start_magnet_download(
        &self,
        magnet_uri: &str,
        output_folder: Option<PathBuf>,
    ) -> Result<TorrentRecord, String> {
        let _ = validate_magnet_uri(magnet_uri)?;
        let session = self.ensure_session().await?;
        let dest = self.resolve_output_folder(output_folder).await?;
        let seeding_enabled = self.inner.lock().await.seeding_enabled;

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
        Ok(build_torrent_record(
            handle.id(),
            &handle,
            &dest,
            seeding_enabled,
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
        let seeding_enabled = self.inner.lock().await.seeding_enabled;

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
        Ok(build_torrent_record(
            handle.id(),
            &handle,
            &dest,
            seeding_enabled,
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
        Ok(build_torrent_record(handle.id(), &handle, &dest, true))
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
        let default_dir = guard.default_download_dir.clone();
        let seeding_enabled = guard.seeding_enabled;
        drop(guard);

        Ok(build_torrent_record(id, &handle, &default_dir, seeding_enabled))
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

        let guard = self.inner.lock().await;
        Ok(build_torrent_record(
            id,
            &handle,
            &guard.default_download_dir,
            guard.seeding_enabled || guard.user_consented_seed_ids.contains(&id),
        ))
    }

    pub async fn remove_torrent(&self, id: usize, delete_files: bool) -> Result<(), String> {
        let session = self.ensure_session().await?;
        session
            .delete(TorrentIdOrHash::Id(id), delete_files)
            .await
            .map_err(|err| format!("Failed to remove torrent: {err}"))?;
        self.inner.lock().await.user_consented_seed_ids.remove(&id);
        Ok(())
    }

    pub async fn set_seeding_enabled(&self, enabled: bool) -> TorrentEngineSnapshot {
        {
            let mut guard = self.inner.lock().await;
            guard.seeding_enabled = enabled;
        }
        self.snapshot().await
    }

    pub async fn snapshot(&self) -> TorrentEngineSnapshot {
        let (
            session,
            default_download_dir,
            persistence_dir,
            dht_enabled,
            seeding_enabled,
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
                guard.seeding_enabled,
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

            for (id, handle) in handles {
                let allow_seed = seeding_enabled || consented_ids.contains(&id);
                let out_dir = output_folders
                    .get(&id)
                    .unwrap_or(&default_download_dir);
                let record = build_torrent_record(id, &handle, out_dir, allow_seed);
                if !allow_seed
                    && matches!(handle.stats().state, TorrentStatsState::Live)
                    && handle.stats().finished
                {
                    to_auto_pause.push(handle);
                }
                torrents.push(record);
            }

            // Enforce no automatic upload/seeding after completion without user consent.
            for handle in to_auto_pause {
                let _ = s.pause(&handle).await;
            }
        }

        torrents.sort_by_key(|t| t.id);

        TorrentEngineSnapshot {
            session_active: session.is_some(),
            default_download_dir: default_download_dir.to_string_lossy().into_owned(),
            persistence_dir: persistence_dir.to_string_lossy().into_owned(),
            dht_enabled,
            seeding_enabled,
            session_error,
            torrents,
        }
    }

    pub async fn shutdown(&self) {
        let session = {
            let mut guard = self.inner.lock().await;
            guard.session.take()
        };
        if let Some(s) = session {
            s.stop().await;
        }
    }

    #[cfg(test)]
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
    let connected_peers = stats
        .live
        .as_ref()
        .map(|l| l.snapshot.peer_stats.live)
        .unwrap_or(0);
    let seen_peers = stats
        .live
        .as_ref()
        .map(|l| l.snapshot.peer_stats.seen)
        .unwrap_or(0);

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
    let is_seeding =
        stats.finished && matches!(stats.state, TorrentStatsState::Live) && allow_seeding && upload_speed_bps > 0;

    let status = match stats.state {
        TorrentStatsState::Error => TorrentStatusKind::Error,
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
            } else {
                TorrentStatusKind::Initializing
            }
        }
        TorrentStatsState::Live => {
            if !metadata_resolved {
                TorrentStatusKind::ResolvingMetadata
            } else if is_seeding {
                TorrentStatusKind::Seeding
            } else if stats.finished {
                TorrentStatusKind::Completed
            } else {
                TorrentStatusKind::Downloading
            }
        }
    };

    let verification_label = if stats.finished {
        "File Verified".to_string()
    } else if matches!(status, TorrentStatusKind::Downloading | TorrentStatusKind::Verifying) {
        "Verifying File".to_string()
    } else {
        "Verification Pending".to_string()
    };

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
        assert!(validate_torrent_relative_path(&["..".to_string(), "evil.exe".to_string()]).is_err());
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
        assert!(completed, "BitTorrent download should complete and verify pieces");

        let downloaded_bytes = std::fs::read(leech_dl_dir.join("shadowshare_swarm_payload.bin"))
            .expect("Downloaded torrent file should exist in destination folder");
        assert_eq!(downloaded_bytes, payload);

        // Test persistence across session restart
        leecher.shutdown().await;
        let leecher_restarted = TorrentManager::new_for_test(
            leech_dl_dir.clone(),
            leech_persist_dir.clone(),
            Some(0),
        );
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
}
