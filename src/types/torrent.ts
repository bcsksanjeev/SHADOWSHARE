export interface TorrentFileEntry {
  index: number;
  relativePath: string;
  sizeBytes: number;
}

export interface TorrentMetadataPreview {
  sourceKind: "magnet" | "torrentFile" | string;
  name: string;
  infoHash: string;
  totalSizeBytes: number;
  pieceLengthBytes: number | null;
  files: TorrentFileEntry[];
  trackers: string[];
  metadataResolved: boolean;
}

export type TorrentStatusKind =
  | "Initializing"
  | "ResolvingMetadata"
  | "FindingPeers"
  | "ConnectingToPeers"
  | "Downloading"
  | "WaitingForAvailablePieces"
  | "NoSeedersFound"
  | "Stalled"
  | "Verifying"
  | "ReadyToShare"
  | "Seeding"
  | "Completed"
  | "Paused"
  | "Error";

export interface PeerFailureBreakdown {
  connectionTimeout: number;
  connectionRefused: number;
  handshakeOrDisconnect: number;
  invalidOrUnreachable: number;
  natOrFirewall: number;
  totalAttempts: number;
  totalErrors: number;
  lastProbeSummary: string | null;
}

export interface TorrentDiagnostics {
  statusReason: string | null;
  dhtStatus: string;
  dhtRoutingTableSize: number;
  trackerStatus: string;
  trackerCount: number;
  trackers: string[];
  discoveredPeers: number;
  queuedPeers: number;
  connectingPeers: number;
  connectedPeers: number;
  liveTcpPeers: number;
  liveUtpPeers: number;
  seederPeers: number;
  connectedDownloaders: number;
  failedPeers: number;
  notNeededPeers: number;
  downloadedPieces: number;
  fetchedBytes: number;
  lastPieceAtMs: number | null;
  secondsSinceLastProgress: number | null;
  seedingDurationSeconds: number | null;
  listenAddr: string | null;
  failureBreakdown?: PeerFailureBreakdown;
}

export interface TorrentRecord {
  id: number;
  infoHash: string;
  name: string;
  outputFolder: string;
  totalBytes: number;
  downloadedBytes: number;
  uploadedBytes: number;
  progressPercent: number;
  downloadSpeedBps: number;
  uploadSpeedBps: number;
  etaSeconds: number | null;
  connectedPeers: number;
  seenPeers: number;
  status: TorrentStatusKind;
  verificationLabel: string;
  isSeeding: boolean;
  files: TorrentFileEntry[];
  error: string | null;
  diagnostics?: TorrentDiagnostics;
}

export interface PortMappingRecord {
  protocol: string;
  transport: string;
  internalPort: number;
  externalPort: number;
  gateway: string;
  expiresAtMs: number;
}

export interface NatConnectivityDiagnostics {
  overallStatus: string;
  statuses: string[];
  reachabilityStatus: string;
  tcpStatus: string;
  udpStatus: string;
  portMappingStatus: string;
  portMappingProtocol: string | null;
  cgnatSuspected: boolean;
  restrictedNatDetected: boolean;
  ipv6Available: boolean;
  ipv6GlobalAddress: string | null;
  tcpListenPort: number | null;
  udpListenPort: number | null;
  dhtStatus: string;
  dhtNodes: number;
  externalIp: string | null;
  activeMappings: PortMappingRecord[];
  lastCheckedAtMs: number | null;
}

export interface TorrentEngineSnapshot {
  sessionActive: boolean;
  defaultDownloadDir: string;
  persistenceDir: string;
  dhtEnabled: boolean;
  utpEnabled: boolean;
  seedingEnabled: boolean;
  uploadLimitBps: number | null;
  sessionError: string | null;
  natDiagnostics?: NatConnectivityDiagnostics;
  torrents: TorrentRecord[];
}

export interface CreateTorrentSourcePreview {
  sourcePath: string;
  name: string;
  isDirectory: boolean;
  fileCount: number;
  totalSizeBytes: number;
  recommendedPieceLengthBytes: number;
}

export interface CreatedTorrentInfo {
  infoHash: string;
  name: string;
  sourcePath: string;
  outputFolder: string;
  totalSizeBytes: number;
  fileCount: number;
  pieceLengthBytes: number;
  trackers: string[];
  magnetUri: string;
}

export interface GlobalPeerInfo {
  peerLabel: string;
  state: string;
  connectionType: string | null;
  clientName: string | null;
  country: string | null;
  downloadedBytes: number;
  uploadedBytes: number;
  downloadSpeedBps: number;
  uploadSpeedBps: number;
  verifiedPieces: number;
  connectionAttempts: number;
  errors: number;
}

export interface ManualPeerInfo {
  peerAddr: string;
  probeStatus: string;
  connected: boolean;
  addedAtMs: number;
}

export interface TorrentPeersSnapshot {
  torrentId: number;
  torrentName: string;
  connectedPeers: number;
  discoveredPeers: number;
  connectingPeers: number;
  failedPeers: number;
  connectedSeeders: number;
  connectedDownloaders: number;
  liveTcpPeers: number;
  liveUtpPeers: number;
  downloadSpeedBps: number;
  uploadSpeedBps: number;
  peers: GlobalPeerInfo[];
  manualPeers: ManualPeerInfo[];
}
