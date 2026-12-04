import { invoke, isTauri } from "@tauri-apps/api/core";
import { open, save } from "@tauri-apps/plugin-dialog";
import type {
  CreatedTorrentInfo,
  CreateTorrentSourcePreview,
  NatConnectivityDiagnostics,
  TorrentEngineSnapshot,
  TorrentMetadataPreview,
  TorrentPeersSnapshot,
  TorrentRecord,
} from "../types/torrent";

function ensureTauriRuntime(): void {
  if (!isTauri()) {
    throw new Error(
      "Browser preview detected (Tauri WebView runtime unavailable). Open the native SHADOWSHARE desktop window via `npm run tauri dev`.",
    );
  }
}

export async function pickTorrentFileNative(): Promise<string | null> {
  ensureTauriRuntime();
  const selection = await open({
    multiple: false,
    directory: false,
    title: "Select a .torrent file",
    filters: [{ name: "BitTorrent Metadata", extensions: ["torrent"] }],
  });
  if (!selection) return null;
  return Array.isArray(selection) ? (selection[0] ?? null) : selection;
}

export async function pickTorrentDestinationFolderNative(): Promise<
  string | null
> {
  ensureTauriRuntime();
  const selection = await open({
    multiple: false,
    directory: true,
    title: "Choose torrent download folder",
  });
  if (!selection) return null;
  return Array.isArray(selection) ? (selection[0] ?? null) : selection;
}

export async function getTorrentsState(): Promise<TorrentEngineSnapshot> {
  ensureTauriRuntime();
  return invoke<TorrentEngineSnapshot>("get_torrents_state");
}

export async function inspectMagnetLink(
  magnetUri: string,
): Promise<TorrentMetadataPreview> {
  ensureTauriRuntime();
  return invoke<TorrentMetadataPreview>("inspect_magnet_link", { magnetUri });
}

export async function inspectTorrentFile(
  filePath: string,
): Promise<TorrentMetadataPreview> {
  ensureTauriRuntime();
  return invoke<TorrentMetadataPreview>("inspect_torrent_file", { filePath });
}

export async function startMagnetDownload(
  magnetUri: string,
  outputFolder?: string | null,
): Promise<TorrentRecord> {
  ensureTauriRuntime();
  return invoke<TorrentRecord>("start_magnet_download", {
    magnetUri,
    outputFolder: outputFolder ?? null,
  });
}

export async function startTorrentFileDownload(
  filePath: string,
  outputFolder?: string | null,
): Promise<TorrentRecord> {
  ensureTauriRuntime();
  return invoke<TorrentRecord>("start_torrent_file_download", {
    filePath,
    outputFolder: outputFolder ?? null,
  });
}

export async function pauseTorrent(id: number): Promise<TorrentRecord> {
  ensureTauriRuntime();
  return invoke<TorrentRecord>("pause_torrent", { id });
}

export async function resumeTorrent(id: number): Promise<TorrentRecord> {
  ensureTauriRuntime();
  return invoke<TorrentRecord>("resume_torrent", { id });
}

export async function removeTorrent(
  id: number,
  deleteFiles: boolean,
): Promise<void> {
  ensureTauriRuntime();
  return invoke<void>("remove_torrent", { id, deleteFiles });
}

export async function setTorrentSeedingEnabled(
  enabled: boolean,
): Promise<TorrentEngineSnapshot> {
  ensureTauriRuntime();
  return invoke<TorrentEngineSnapshot>("set_torrent_seeding_enabled", {
    enabled,
  });
}

export async function startSeedingTorrent(id: number): Promise<TorrentRecord> {
  ensureTauriRuntime();
  return invoke<TorrentRecord>("start_seeding_torrent", { id });
}

export async function stopSeedingTorrent(id: number): Promise<TorrentRecord> {
  ensureTauriRuntime();
  return invoke<TorrentRecord>("stop_seeding_torrent", { id });
}

export async function pickCreateTorrentSourceNative(
  directory: boolean,
): Promise<string | null> {
  ensureTauriRuntime();
  const selection = await open({
    multiple: false,
    directory,
    title: directory ? "Select folder to share" : "Select file to share",
  });
  if (!selection) return null;
  return Array.isArray(selection) ? (selection[0] ?? null) : selection;
}

export async function pickSaveTorrentPathNative(
  defaultFileName: string,
): Promise<string | null> {
  ensureTauriRuntime();
  const safeDefault = defaultFileName.endsWith(".torrent")
    ? defaultFileName
    : `${defaultFileName}.torrent`;
  const target = await save({
    title: "Save Torrent File",
    defaultPath: safeDefault,
    filters: [{ name: "BitTorrent Metadata", extensions: ["torrent"] }],
  });
  return target ?? null;
}

export async function inspectCreateTorrentSource(
  sourcePath: string,
): Promise<CreateTorrentSourcePreview> {
  ensureTauriRuntime();
  return invoke<CreateTorrentSourcePreview>("inspect_create_torrent_source", {
    sourcePath,
  });
}

export async function createTorrentPackage(params: {
  sourcePath: string;
  customName?: string | null;
  pieceLengthBytes?: number | null;
  trackers: string[];
}): Promise<CreatedTorrentInfo> {
  ensureTauriRuntime();
  return invoke<CreatedTorrentInfo>("create_torrent_package", {
    sourcePath: params.sourcePath,
    customName: params.customName ?? null,
    pieceLengthBytes: params.pieceLengthBytes ?? null,
    trackers: params.trackers,
  });
}

export async function saveCreatedTorrentFile(
  infoHash: string,
  destinationPath: string,
): Promise<string> {
  ensureTauriRuntime();
  return invoke<string>("save_created_torrent_file", {
    infoHash,
    destinationPath,
  });
}

export async function startSeedingCreatedTorrent(
  infoHash: string,
): Promise<TorrentRecord> {
  ensureTauriRuntime();
  return invoke<TorrentRecord>("start_seeding_created_torrent", { infoHash });
}

export async function refreshTorrentPeers(id: number): Promise<TorrentRecord> {
  ensureTauriRuntime();
  return invoke<TorrentRecord>("refresh_torrent_peers", { id });
}

export async function getTorrentPeers(
  id: number,
): Promise<TorrentPeersSnapshot> {
  ensureTauriRuntime();
  return invoke<TorrentPeersSnapshot>("get_torrent_peers", { id });
}

export async function setTorrentUploadLimit(
  limitBps: number | null,
): Promise<TorrentEngineSnapshot> {
  ensureTauriRuntime();
  return invoke<TorrentEngineSnapshot>("set_torrent_upload_limit", {
    limitBps,
  });
}

export async function pauseAllTorrentSeeding(): Promise<TorrentEngineSnapshot> {
  ensureTauriRuntime();
  return invoke<TorrentEngineSnapshot>("pause_all_torrent_seeding");
}

export async function resumeAllTorrentSeeding(): Promise<TorrentEngineSnapshot> {
  ensureTauriRuntime();
  return invoke<TorrentEngineSnapshot>("resume_all_torrent_seeding");
}

export async function checkTorrentConnectivity(): Promise<NatConnectivityDiagnostics> {
  ensureTauriRuntime();
  return invoke<NatConnectivityDiagnostics>("check_torrent_connectivity");
}

export async function addManualTorrentPeer(
  id: number,
  peerAddr: string,
): Promise<TorrentPeersSnapshot> {
  ensureTauriRuntime();
  return invoke<TorrentPeersSnapshot>("add_manual_torrent_peer", {
    id,
    peerAddr,
  });
}

export async function setTorrentUtpEnabled(
  enabled: boolean,
): Promise<TorrentEngineSnapshot> {
  ensureTauriRuntime();
  return invoke<TorrentEngineSnapshot>("set_torrent_utp_enabled", { enabled });
}
