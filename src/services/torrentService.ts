import { invoke, isTauri } from "@tauri-apps/api/core";
import { open } from "@tauri-apps/plugin-dialog";
import type {
  TorrentEngineSnapshot,
  TorrentMetadataPreview,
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
