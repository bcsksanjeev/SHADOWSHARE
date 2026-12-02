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
  | "Downloading"
  | "Verifying"
  | "Seeding"
  | "Completed"
  | "Paused"
  | "Error";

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
}

export interface TorrentEngineSnapshot {
  sessionActive: boolean;
  defaultDownloadDir: string;
  persistenceDir: string;
  dhtEnabled: boolean;
  seedingEnabled: boolean;
  sessionError: string | null;
  torrents: TorrentRecord[];
}
