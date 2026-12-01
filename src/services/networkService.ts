import { invoke, isTauri } from "@tauri-apps/api/core";
import type {
  ConnectedPeersSnapshot,
  DiscoveredPeersSnapshot,
  NetworkNodeStatus,
  PendingRequestsSnapshot,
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

export async function connectToPeer(
  peerId: string,
): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("connect_to_peer", { peerId });
}

export async function disconnectFromPeer(
  peerId: string,
): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("disconnect_from_peer", { peerId });
}

export async function getConnectedPeers(): Promise<ConnectedPeersSnapshot> {
  ensureTauriRuntime();
  return invoke<ConnectedPeersSnapshot>("get_connected_peers");
}

export async function getPendingConnectionRequests(): Promise<PendingRequestsSnapshot> {
  ensureTauriRuntime();
  return invoke<PendingRequestsSnapshot>("get_pending_connection_requests");
}

export async function acceptConnectionRequest(
  requestId: string,
): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("accept_connection_request", { requestId });
}

export async function rejectConnectionRequest(
  requestId: string,
): Promise<NetworkNodeStatus> {
  ensureTauriRuntime();
  return invoke<NetworkNodeStatus>("reject_connection_request", { requestId });
}
