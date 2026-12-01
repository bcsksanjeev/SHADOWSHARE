import { invoke, isTauri } from "@tauri-apps/api/core";
import type {
  DiscoveredPeersSnapshot,
  NetworkNodeStatus,
} from "../types/network";

function ensureTauriRuntime(): void {
  if (!isTauri()) {
    throw new Error(
      "Browser preview detected (Tauri WebView runtime unavailable). Open the native SHADOWSHARE desktop window via `npm run tauri dev`.",
    );
  }
}

export async function getNetworkNodeStatus(): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("get_network_node_status");
}

export async function startNetworkNode(): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("start_network_node");
}

export async function stopNetworkNode(): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("stop_network_node");
}

export async function startLocalNetworkDiscovery(): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("start_local_network_discovery");
}

export async function stopLocalNetworkDiscovery(): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("stop_local_network_discovery");
}

export async function getDiscoveredPeers(): Promise<DiscoveredPeersSnapshot> {
  ensureTauriRuntime();
  return invoke<DiscoveredPeersSnapshot>("get_discovered_peers");
}
