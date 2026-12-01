export type NodeLifecycleState = "Stopped" | "Running" | "Error";
export type ListenMode = "Loopback" | "LocalNetwork";
export type DiscoveryState = "Inactive" | "Active" | "Error";
export type PeerConnectionState =
  | "Disconnected"
  | "Connecting"
  | "PendingApproval"
  | "Connected"
  | "Rejected"
  | "Failed";

export type PeerDiscoverySource =
  | "LanMdns"
  | "InternetDht"
  | "Manual"
  | "RelayDirectory";

export type InternetReachability =
  | "Unknown"
  | "Public"
  | "BehindNat"
  | "RestrictiveNat";

export type ConnectionRouteType = "Direct" | "Relayed" | "UpgradedDirect";

export type NatTraversalState =
  | "None"
  | "AttemptingHolePunch"
  | "DirectEstablished"
  | "HolePunchFailedFallbackRelay";

export type InfrastructureStatus =
  | "Configured"
  | "Connecting"
  | "Connected"
  | "Reserved"
  | "Failed";

export interface InfrastructurePeerStatus {
  address: string;
  peerId: string;
  status: InfrastructureStatus;
  reservedCircuitAddr: string | null;
  lastError: string | null;
}

export interface InternetConnectivitySnapshot {
  enabled: boolean;
  reachability: InternetReachability;
  reachabilityConfidence: number;
  autonatDiagnostics: string | null;
  publicAddresses: string[];
  shareablePeerAddresses: string[];
  dhtStatus: string;
  natTraversalSummary: string;
  configuredBootstrapAddrs: string[];
  configuredRelayAddrs: string[];
  bootstrapPeers: InfrastructurePeerStatus[];
  relayPeers: InfrastructurePeerStatus[];
  lastLookupError: string | null;
}

export interface DiscoveredPeerInfo {
  peerId: string;
  addresses: string[];
  firstDiscoveredAtMs: number;
  lastDiscoveredAtMs: number;
  isConnected: boolean;
  discoverySource?: PeerDiscoverySource;
  hasDirectAddress?: boolean;
  hasRelayedAddress?: boolean;
  expiresAtMs?: number | null;
}

export interface ConnectedPeerInfo {
  peerId: string;
  address: string;
  connectionIds: string[];
  connectedAtMs: number;
  durationSeconds: number;
  state: PeerConnectionState;
  routeType?: ConnectionRouteType;
  natTraversalState?: NatTraversalState;
  natDiagnostics?: string | null;
}

export interface PeerConnectionAttemptInfo {
  peerId: string;
  address: string | null;
  state: PeerConnectionState;
  lastError: string | null;
  updatedAtMs: number;
}

export interface PendingConnectionRequest {
  requestId: string;
  peerId: string;
  connectionId: string;
  remoteAddress: string;
  authenticationStatus: string;
  receivedAtMs: number;
  expiresAtMs: number;
  remainingSeconds: number;
}

export interface ConnectionLifecycleLog {
  timestampMs: number;
  localPeerId: string;
  remotePeerId: string | null;
  connectionId: string | null;
  remoteAddress?: string | null;
  discoveryGeneration?: number | null;
  eventType: string;
  connectionState: string;
  requestId: string | null;
  approvalDeadlineMs: number | null;
  reason: string | null;
  initiator: string | null;
}

export interface DiscoveredPeersSnapshot {
  localPeerId: string | null;
  discoveryState: DiscoveryState;
  discoveryGeneration: number;
  statusVersion: number;
  discoveredPeers: DiscoveredPeerInfo[];
  discoveryError: string | null;
}

export interface ConnectedPeersSnapshot {
  localPeerId: string | null;
  connectedPeers: ConnectedPeerInfo[];
  connectionStates: PeerConnectionAttemptInfo[];
}

export interface PendingRequestsSnapshot {
  localPeerId: string | null;
  pendingRequests: PendingConnectionRequest[];
}

export interface NetworkNodeStatus {
  state: NodeLifecycleState;
  listenMode: ListenMode | null;
  localPeerId: string | null;
  listeningAddresses: string[];
  isListening: boolean;
  discoveryState: DiscoveryState;
  discoveryGeneration: number;
  statusVersion: number;
  discoveryError: string | null;
  discoveredPeers: DiscoveredPeerInfo[];
  connectedPeers: number;
  connectedPeerDetails: ConnectedPeerInfo[];
  peerConnectionStates: PeerConnectionAttemptInfo[];
  pendingConnectionRequests: PendingConnectionRequest[];
  recentLifecycleEvents: ConnectionLifecycleLog[];
  transport: string;
  security: string;
  multiplexer: string;
  identifyStatus: string;
  pingStatus: string;
  uptimeSeconds: number | null;
  lastError: string | null;
  internetStatus?: InternetConnectivitySnapshot;
}
