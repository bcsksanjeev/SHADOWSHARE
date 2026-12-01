export type NodeLifecycleState = "Stopped" | "Running" | "Error";
export type ListenMode = "Loopback" | "LocalNetwork";
export type DiscoveryState = "Inactive" | "Active" | "Error";

export interface DiscoveredPeerInfo {
  peerId: string;
  addresses: string[];
  firstDiscoveredAtMs: number;
  lastDiscoveredAtMs: number;
  isConnected: boolean;
}

export interface DiscoveredPeersSnapshot {
  localPeerId: string | null;
  discoveryState: DiscoveryState;
  discoveredPeers: DiscoveredPeerInfo[];
  discoveryError: string | null;
}

export interface NetworkNodeStatus {
  state: NodeLifecycleState;
  listenMode: ListenMode | null;
  localPeerId: string | null;
  listeningAddresses: string[];
  isListening: boolean;
  discoveryState: DiscoveryState;
  discoveryError: string | null;
  discoveredPeers: DiscoveredPeerInfo[];
  connectedPeers: number;
  transport: string;
  security: string;
  multiplexer: string;
  identifyStatus: string;
  pingStatus: string;
  uptimeSeconds: number | null;
  lastError: string | null;
}
