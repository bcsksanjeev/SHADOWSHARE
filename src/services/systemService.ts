import { invoke, isTauri } from "@tauri-apps/api/core";
import type { AppRuntimeInfo } from "../types/system";

/**
 * Fetches real runtime and subsystem status from the Rust backend.
 * Throws a descriptive error if called outside the Tauri 2 desktop WebView.
 */
export async function fetchAppRuntimeInfo(): Promise<AppRuntimeInfo> {
  if (!isTauri()) {
    throw new Error(
      "Browser preview detected (Tauri WebView runtime unavailable). Open the native SHADOWSHARE desktop window via `npm run tauri dev`.",
    );
  }

  return invoke<AppRuntimeInfo>("get_app_runtime_info");
}
