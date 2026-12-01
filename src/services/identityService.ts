import { invoke, isTauri } from "@tauri-apps/api/core";
import type { PublicIdentityInfo } from "../types/identity";

function ensureTauriRuntime(): void {
  if (!isTauri()) {
    throw new Error(
      "Browser preview detected (Tauri WebView runtime unavailable). Open the native SHADOWSHARE desktop window via `npm run tauri dev`.",
    );
  }
}

/**
 * Reads the existing local cryptographic identity without creating one.
 */
export async function getLocalIdentity(): Promise<PublicIdentityInfo> {
  ensureTauriRuntime();
  return invoke<PublicIdentityInfo>("get_local_identity");
}

/**
 * Generates and persists a new Ed25519 identity in Windows Credential Manager
 * only if no identity already exists.
 */
export async function createLocalIdentity(): Promise<PublicIdentityInfo> {
  ensureTauriRuntime();
  return invoke<PublicIdentityInfo>("create_local_identity");
}
