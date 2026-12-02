import { invoke, isTauri } from "@tauri-apps/api/core";
import { open } from "@tauri-apps/plugin-dialog";
import type {
  LocalFileInfo,
  TransferRecord,
  TransfersSnapshot,
} from "../types/transfer";

function ensureTauriRuntime(): void {
  if (!isTauri()) {
    throw new Error(
      "Browser preview detected (Tauri WebView runtime unavailable). Open the native SHADOWSHARE desktop window via `npm run tauri dev`.",
    );
  }
}

export async function pickFilesNative(): Promise<string[]> {
  ensureTauriRuntime();
  const selection = await open({
    multiple: true,
    directory: false,
    title: "Select files to share over SHADOWSHARE",
  });
  if (!selection) return [];
  return Array.isArray(selection) ? selection : [selection];
}

export async function inspectLocalFiles(
  paths: string[],
): Promise<LocalFileInfo[]> {
  ensureTauriRuntime();
  return invoke<LocalFileInfo[]>("inspect_local_files", { paths });
}

export async function sendFileToPeer(
  peerId: string,
  filePath: string,
): Promise<TransferRecord> {
  ensureTauriRuntime();
  return invoke<TransferRecord>("send_file_to_peer", { peerId, filePath });
}

export async function acceptFileTransfer(
  transferId: string,
): Promise<TransferRecord> {
  ensureTauriRuntime();
  return invoke<TransferRecord>("accept_file_transfer", { transferId });
}

export async function rejectFileTransfer(
  transferId: string,
): Promise<TransferRecord> {
  ensureTauriRuntime();
  return invoke<TransferRecord>("reject_file_transfer", { transferId });
}

export async function cancelFileTransfer(
  transferId: string,
): Promise<TransferRecord> {
  ensureTauriRuntime();
  return invoke<TransferRecord>("cancel_file_transfer", { transferId });
}

export type HistoryCleanupScope = "today" | "last7Days" | "last30Days" | "all";

export async function getTransfersState(): Promise<TransfersSnapshot> {
  ensureTauriRuntime();
  return invoke<TransfersSnapshot>("get_transfers_state");
}

export async function clearTransferHistory(
  scope: HistoryCleanupScope,
  cutoffMs?: number | null,
): Promise<number> {
  ensureTauriRuntime();
  return invoke<number>("clear_transfer_history", {
    scope,
    cutoffMs: cutoffMs ?? null,
  });
}
