import { isTauri } from "@tauri-apps/api/core";
import { getCurrentWebview } from "@tauri-apps/api/webview";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ShadowGhostEmblem } from "../components/brand/ShadowGhostEmblem";
import { EmptyState } from "../components/common/EmptyState";
import {
  DownloadsIcon,
  ExploreIcon,
  NetworkIcon,
  SendIcon,
  UserIdentityIcon,
} from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import { GlobalPeerExplorerModal } from "../components/downloads/GlobalPeerExplorerModal";
import { CreateTorrentModal } from "../components/explore/CreateTorrentModal";
import { inspectLocalFiles } from "../services/transferService";
import type { NavSectionId } from "../types/navigation";
import type { NetworkNodeStatus, PeerDiscoverySource } from "../types/network";
import type {
  TorrentEngineSnapshot,
  TorrentMetadataPreview,
} from "../types/torrent";
import type {
  LocalFileInfo,
  TransferRecord,
  TransfersSnapshot,
} from "../types/transfer";
import {
  formatBytes,
  formatEpochTime,
  formatEta,
  formatTransferSpeed,
  shortPeerId,
} from "../utils/format";
import { translateConnectionStage } from "../utils/networkLabels";
import {
  formatRejectionSummary,
  formatTransferStatusLabel,
  isTransferVisiblyCompleted,
} from "../utils/transferUi";

interface SendFilesPageProps {
  nodeStatus: NetworkNodeStatus | null;
  transfersState: TransfersSnapshot | null;
  torrentsState: TorrentEngineSnapshot | null;
  networkActionBusy: boolean;
  torrentActionBusy: boolean;
  connectingPeerIds: Record<string, boolean>;
  networkError: string | null;
  transferError: string | null;
  torrentError: string | null;
  onStartDiscovery: () => void;
  onStopDiscovery: () => void;
  onConnectPeer: (peerId: string) => void;
  onDisconnectPeer: (peerId: string) => void;
  onPickFiles: () => Promise<LocalFileInfo[]>;
  onSendFile: (peerId: string, filePath: string) => Promise<void>;
  onCancelTransfer: (transferId: string) => Promise<void>;
  onInspectMagnet: (magnetUri: string) => Promise<TorrentMetadataPreview>;
  onPickTorrentFile: () => Promise<string | null>;
  onInspectTorrentFile: (filePath: string) => Promise<TorrentMetadataPreview>;
  onPickTorrentDestination: () => Promise<string | null>;
  onStartMagnetDownload: (
    magnetUri: string,
    outputFolder?: string | null,
  ) => Promise<void>;
  onStartTorrentFileDownload: (
    filePath: string,
    outputFolder?: string | null,
  ) => Promise<void>;
  onNavigate: (section: NavSectionId) => void;
}

type ExploreViewMode = "overview" | "local";

const GLOBAL_SWARM_CAPABILITIES = [
  "Worldwide peer-to-peer sharing",
  "Magnet links",
  "Torrent files",
  "Downloading from multiple peers",
  "File verification",
  "Sharing",
];

const LOCAL_SHARING_HIGHLIGHTS = [
  "Discover nearby devices",
  "Connect with mutual approval",
  "Send files directly",
  "Multiple-file transfers",
  "Live transfer progress",
  "Secure direct connections",
];

function outboundStatusTone(
  status: TransferRecord["status"],
): "neutral" | "gold" | "purple" {
  switch (status) {
    case "Completed":
    case "Transferring":
    case "Verifying":
      return "purple";
    case "PendingApproval":
    case "Rejected":
    case "Failed":
      return "gold";
    default:
      return "neutral";
  }
}

function describeDeviceOrigin(source?: PeerDiscoverySource): string {
  switch (source) {
    case "InternetDht":
      return "Remote network · Direct P2P";
    case "Manual":
      return "Direct address";
    default:
      return "Local network device";
  }
}

export function SendFilesPage({
  nodeStatus,
  transfersState,
  torrentsState,
  networkActionBusy,
  torrentActionBusy,
  connectingPeerIds,
  networkError,
  transferError,
  torrentError,
  onStartDiscovery,
  onStopDiscovery,
  onConnectPeer,
  onDisconnectPeer,
  onPickFiles,
  onSendFile,
  onCancelTransfer,
  onInspectMagnet,
  onPickTorrentFile,
  onInspectTorrentFile,
  onPickTorrentDestination,
  onStartMagnetDownload,
  onStartTorrentFileDownload,
  onNavigate,
}: SendFilesPageProps) {
  const [viewMode, setViewMode] = useState<ExploreViewMode>("overview");
  const [showLocalModal, setShowLocalModal] = useState(false);

  // Stage 5A Global BitTorrent modals & metadata preview state
  const [showMagnetModal, setShowMagnetModal] = useState(false);
  const [showCreateTorrentModal, setShowCreateTorrentModal] = useState(false);
  const [showGlobalPeerExplorer, setShowGlobalPeerExplorer] = useState(false);
  const [magnetInput, setMagnetInput] = useState("");
  const [magnetPreview, setMagnetPreview] =
    useState<TorrentMetadataPreview | null>(null);
  const [torrentFilePath, setTorrentFilePath] = useState<string | null>(null);
  const [torrentFilePreview, setTorrentFilePreview] =
    useState<TorrentMetadataPreview | null>(null);
  const [torrentDestFolder, setTorrentDestFolder] = useState<string | null>(
    null,
  );
  const [torrentModalError, setTorrentModalError] = useState<string | null>(
    null,
  );
  const [inspectingTorrent, setInspectingTorrent] = useState(false);

  const connectedPeers = useMemo(
    () => nodeStatus?.connectedPeerDetails ?? [],
    [nodeStatus?.connectedPeerDetails],
  );
  const discoveredPeers = useMemo(
    () => nodeStatus?.discoveredPeers ?? [],
    [nodeStatus?.discoveredPeers],
  );
  const connectionStates = useMemo(
    () => nodeStatus?.peerConnectionStates ?? [],
    [nodeStatus?.peerConnectionStates],
  );

  const [selectedPeerId, setSelectedPeerId] = useState<string>("");
  const [stagedFiles, setStagedFiles] = useState<LocalFileInfo[]>([]);
  const [pickingFiles, setPickingFiles] = useState(false);
  const [isDragOver, setIsDragOver] = useState(false);
  const [sendingPaths, setSendingPaths] = useState<Record<string, boolean>>({});
  const [localError, setLocalError] = useState<string | null>(null);
  const sendWorkspaceRef = useRef<HTMLElement | null>(null);

  const discoveryActive = nodeStatus?.discoveryState === "Active";
  const tauriRuntime = isTauri();

  const mergeStagedFiles = useCallback((incoming: LocalFileInfo[]) => {
    if (incoming.length === 0) return;
    setStagedFiles((prev) => {
      const existing = new Set(prev.map((f) => f.path));
      const merged = [...prev];
      for (const item of incoming) {
        if (!existing.has(item.path)) {
          merged.push(item);
        }
      }
      return merged;
    });
  }, []);

  // Subscribe to native Tauri file drag-and-drop events so dropped files inspect real paths.
  useEffect(() => {
    if (!tauriRuntime || viewMode !== "local") return;
    let active = true;
    let unlisten: (() => void) | null = null;

    getCurrentWebview()
      .onDragDropEvent((event) => {
        if (!active) return;
        const payload = event.payload;
        if (payload.type === "enter" || payload.type === "over") {
          setIsDragOver(true);
        } else if (payload.type === "leave") {
          setIsDragOver(false);
        } else if (payload.type === "drop") {
          setIsDragOver(false);
          if (payload.paths.length > 0) {
            setLocalError(null);
            inspectLocalFiles(payload.paths)
              .then((inspected) => {
                if (active) {
                  mergeStagedFiles(inspected);
                }
              })
              .catch((err) => {
                if (active) {
                  setLocalError(
                    err instanceof Error ? err.message : String(err),
                  );
                }
              });
          }
        }
      })
      .then((fn) => {
        if (active) {
          unlisten = fn;
        } else {
          fn();
        }
      })
      .catch(() => {
        // Ignore if webview drag-drop listener is unavailable
      });

    return () => {
      active = false;
      if (unlisten) {
        unlisten();
      }
    };
  }, [tauriRuntime, viewMode, mergeStagedFiles]);

  useEffect(() => {
    if (connectedPeers.length === 0) {
      setSelectedPeerId("");
      return;
    }
    const stillConnected = connectedPeers.some(
      (p) => p.peerId === selectedPeerId,
    );
    if (!stillConnected) {
      setSelectedPeerId(connectedPeers[0].peerId);
    }
  }, [connectedPeers, selectedPeerId]);

  const availableDiscoveredPeers = useMemo(() => {
    const connectedSet = new Set(connectedPeers.map((p) => p.peerId));
    return discoveredPeers.filter((p) => !connectedSet.has(p.peerId));
  }, [connectedPeers, discoveredPeers]);

  const activeOutbound = useMemo(
    () =>
      (transfersState?.activeTransfers ?? []).filter(
        (t) => t.direction === "Outbound",
      ),
    [transfersState?.activeTransfers],
  );

  const recentOutbound = useMemo(
    () =>
      (transfersState?.completedTransfers ?? [])
        .filter((t) => t.direction === "Outbound")
        .slice(0, 6),
    [transfersState?.completedTransfers],
  );

  const handleSelectFiles = async () => {
    setPickingFiles(true);
    setLocalError(null);
    try {
      const picked = await onPickFiles();
      mergeStagedFiles(picked);
    } catch (err) {
      setLocalError(err instanceof Error ? err.message : String(err));
    } finally {
      setPickingFiles(false);
    }
  };

  const handleRemoveStaged = (path: string) => {
    setStagedFiles((prev) => prev.filter((f) => f.path !== path));
  };

  const handleFocusSendForPeer = (peerId: string) => {
    setSelectedPeerId(peerId);
    sendWorkspaceRef.current?.scrollIntoView({
      behavior: "smooth",
      block: "nearest",
    });
  };

  const handleSendAll = async () => {
    if (!selectedPeerId) {
      setLocalError("Connect and select a recipient device first.");
      return;
    }
    if (stagedFiles.length === 0) {
      setLocalError("Select at least one file to send.");
      return;
    }
    setLocalError(null);
    for (const file of stagedFiles) {
      setSendingPaths((prev) => ({ ...prev, [file.path]: true }));
      try {
        await onSendFile(selectedPeerId, file.path);
      } catch (err) {
        setLocalError(err instanceof Error ? err.message : String(err));
      } finally {
        setSendingPaths((prev) => {
          const next = { ...prev };
          delete next[file.path];
          return next;
        });
      }
    }
  };

  const totalStagedBytes = useMemo(
    () => stagedFiles.reduce((acc, file) => acc + file.fileSize, 0),
    [stagedFiles],
  );

  const anySending = Object.keys(sendingPaths).length > 0;
  const displayedError =
    localError ?? transferError ?? networkError ?? torrentError;

  const activeTorrentCount = torrentsState?.torrents.length ?? 0;

  const handleOpenMagnetModal = () => {
    setMagnetInput("");
    setMagnetPreview(null);
    setTorrentDestFolder(null);
    setTorrentModalError(null);
    setShowMagnetModal(true);
  };

  const handleValidateMagnet = async () => {
    setInspectingTorrent(true);
    setTorrentModalError(null);
    try {
      const preview = await onInspectMagnet(magnetInput);
      setMagnetPreview(preview);
    } catch (err) {
      setMagnetPreview(null);
      setTorrentModalError(err instanceof Error ? err.message : String(err));
    } finally {
      setInspectingTorrent(false);
    }
  };

  const handleConfirmMagnetDownload = async () => {
    setTorrentModalError(null);
    try {
      await onStartMagnetDownload(magnetInput, torrentDestFolder);
      setShowMagnetModal(false);
    } catch (err) {
      setTorrentModalError(err instanceof Error ? err.message : String(err));
    }
  };

  const handleOpenTorrentFile = async () => {
    setTorrentModalError(null);
    setLocalError(null);
    try {
      const picked = await onPickTorrentFile();
      if (!picked) return;
      setInspectingTorrent(true);
      const preview = await onInspectTorrentFile(picked);
      setTorrentFilePath(picked);
      setTorrentFilePreview(preview);
      setTorrentDestFolder(null);
    } catch (err) {
      setLocalError(err instanceof Error ? err.message : String(err));
    } finally {
      setInspectingTorrent(false);
    }
  };

  const handleConfirmTorrentFileDownload = async () => {
    if (!torrentFilePath) return;
    setTorrentModalError(null);
    try {
      await onStartTorrentFileDownload(torrentFilePath, torrentDestFolder);
      setTorrentFilePreview(null);
      setTorrentFilePath(null);
    } catch (err) {
      setTorrentModalError(err instanceof Error ? err.message : String(err));
    }
  };

  const handleChooseTorrentDestination = async () => {
    try {
      const picked = await onPickTorrentDestination();
      if (picked) {
        setTorrentDestFolder(picked);
      }
    } catch (err) {
      setTorrentModalError(err instanceof Error ? err.message : String(err));
    }
  };

  const enterLocalWorkspace = () => {
    setShowLocalModal(false);
    setViewMode("local");
  };

  const localStatusSummary =
    connectedPeers.length > 0
      ? `${connectedPeers.length} connected · ${availableDiscoveredPeers.length} nearby`
      : discoveryActive
        ? availableDiscoveredPeers.length > 0
          ? `${availableDiscoveredPeers.length} nearby device${availableDiscoveredPeers.length === 1 ? "" : "s"}`
          : "Discovering nearby devices"
        : "Ready for nearby transfers";

  return (
    <div className="stack-lg">
      {viewMode === "overview" ? (
        <>
          {/* 1. Global P2P Sharing — Primary Hero Feature */}
          <section
            className="explore-global-hero"
            aria-label="Global P2P Sharing"
          >
            <div className="explore-global-hero-top">
              <div>
                <StatusBadge
                  label={
                    activeTorrentCount > 0
                      ? `Global P2P Active · ${activeTorrentCount} Download${activeTorrentCount === 1 ? "" : "s"}`
                      : "Global P2P Ready"
                  }
                  tone="purple"
                />
                <h2 className="explore-global-title">Global P2P Sharing</h2>
                <p className="explore-global-subtitle">
                  Share and download across a worldwide decentralized network
                  using magnet links, torrent files, automatic file
                  verification, and direct peer sharing.
                </p>
              </div>

              <div className="explore-global-visual" aria-hidden="true">
                <ShadowGhostEmblem size={52} />
                <svg viewBox="0 0 210 56" width="100%" height="56">
                  <g fill="rgba(148, 119, 212, 0.45)">
                    <circle cx="24" cy="28" r="2.5" />
                    <circle cx="56" cy="14" r="2.5" />
                    <circle cx="96" cy="34" r="2.5" />
                    <circle cx="132" cy="16" r="2.5" />
                    <circle cx="168" cy="30" r="2.5" />
                    <circle cx="192" cy="18" r="2.5" />
                  </g>
                  <path
                    d="M24 28 Q 62 6 96 34 T 168 30 L 192 18"
                    fill="none"
                    stroke="rgba(194, 160, 90, 0.55)"
                    strokeWidth="1.35"
                    strokeDasharray="3 3"
                  />
                </svg>
                <span
                  style={{
                    fontSize: 11,
                    color: "var(--gold-main)",
                    letterSpacing: "0.06em",
                    textTransform: "uppercase",
                  }}
                >
                  Decentralized Global Swarm
                </span>
              </div>
            </div>

            <div className="explore-capability-pills">
              {GLOBAL_SWARM_CAPABILITIES.map((cap) => (
                <div key={cap} className="explore-capability-item">
                  <span className="explore-capability-dot" aria-hidden="true" />
                  <span>{cap}</span>
                </div>
              ))}
            </div>

            <div className="explore-swarm-actions">
              <button
                type="button"
                className="home-action-tile is-gold"
                onClick={handleOpenMagnetModal}
              >
                <div className="home-action-head">
                  <span className="home-action-icon" aria-hidden="true">
                    <ExploreIcon />
                  </span>
                  <span className="home-action-tag">Ready</span>
                </div>
                <div>
                  <div className="home-action-title">Add Magnet Link</div>
                  <div className="home-action-desc">
                    Download from multiple peers using a magnet link.
                  </div>
                </div>
              </button>

              <button
                type="button"
                className="home-action-tile"
                disabled={inspectingTorrent}
                onClick={() => void handleOpenTorrentFile()}
              >
                <div className="home-action-head">
                  <span className="home-action-icon" aria-hidden="true">
                    <DownloadsIcon />
                  </span>
                  <span className="home-action-tag">
                    {inspectingTorrent ? "Reading..." : "Ready"}
                  </span>
                </div>
                <div>
                  <div className="home-action-title">Open Torrent File</div>
                  <div className="home-action-desc">
                    Select a torrent file and verify downloaded files
                    automatically.
                  </div>
                </div>
              </button>

              <button
                type="button"
                className="home-action-tile"
                onClick={() => setShowCreateTorrentModal(true)}
              >
                <div className="home-action-head">
                  <span className="home-action-icon" aria-hidden="true">
                    <SendIcon />
                  </span>
                  <span className="home-action-tag">Ready</span>
                </div>
                <div>
                  <div className="home-action-title">Create Torrent</div>
                  <div className="home-action-desc">
                    Package files or folders and share directly with peers
                    worldwide.
                  </div>
                </div>
              </button>

              <button
                type="button"
                className="home-action-tile"
                onClick={() => setShowGlobalPeerExplorer(true)}
              >
                <div className="home-action-head">
                  <span className="home-action-icon" aria-hidden="true">
                    <NetworkIcon />
                  </span>
                  <span className="home-action-tag">
                    {torrentsState?.torrents.length
                      ? `${torrentsState.torrents.length} Active`
                      : "Inspector"}
                  </span>
                </div>
                <div>
                  <div className="home-action-title">Global Peer Explorer</div>
                  <div className="home-action-desc">
                    Inspect connected peers, seeders, and live swarm activity.
                  </div>
                </div>
              </button>
            </div>
          </section>

          {/* 2. Local Network Sharing — Compact Secondary Feature */}
          <button
            type="button"
            className="explore-local-card"
            onClick={() => setShowLocalModal(true)}
          >
            <div style={{ display: "flex", alignItems: "center", gap: 14 }}>
              <span className="explore-device-avatar" aria-hidden="true">
                <NetworkIcon />
              </span>
              <div>
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    gap: 10,
                    flexWrap: "wrap",
                  }}
                >
                  <span
                    style={{
                      fontSize: 15,
                      fontWeight: 600,
                      color: "var(--text-ivory)",
                    }}
                  >
                    Local Network Sharing
                  </span>
                  <StatusBadge
                    label={localStatusSummary}
                    tone={connectedPeers.length > 0 ? "purple" : "neutral"}
                  />
                </div>
                <p
                  style={{
                    fontSize: 12.5,
                    color: "var(--text-secondary)",
                    marginTop: 3,
                  }}
                >
                  Discover nearby devices on your Wi-Fi or LAN and send files
                  directly with mutual approval.
                </p>
              </div>
            </div>

            <span
              className="btn btn-secondary"
              style={{ flexShrink: 0, pointerEvents: "none" }}
            >
              Open Local Sharing →
            </span>
          </button>

          {/* Active Outbound Transfers summary if any transfer is currently running */}
          {activeOutbound.length > 0 ? (
            <section className="card">
              <div className="card-header">
                <div>
                  <h2 className="card-title">
                    Active Outbound Transfers ({activeOutbound.length})
                  </h2>
                  <p className="card-description">
                    Real-time device-to-device sending progress.
                  </p>
                </div>
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={() => setViewMode("local")}
                >
                  Manage in Local Workspace
                </button>
              </div>
              <div className="info-list">
                {activeOutbound.map((tx) => {
                  const pct =
                    tx.fileSize > 0
                      ? Math.min(
                          100,
                          Math.round((tx.bytesTransferred / tx.fileSize) * 100),
                        )
                      : 0;
                  return (
                    <div key={tx.transferId} className="home-transfer-row">
                      <div
                        style={{
                          display: "flex",
                          alignItems: "center",
                          justifyContent: "space-between",
                          gap: 10,
                        }}
                      >
                        <span
                          style={{
                            fontSize: 13,
                            fontWeight: 600,
                            color: "var(--text-ivory)",
                          }}
                        >
                          {tx.fileName}
                        </span>
                        <button
                          type="button"
                          className="btn btn-secondary"
                          style={{ padding: "4px 10px", fontSize: 11.5 }}
                          onClick={() => void onCancelTransfer(tx.transferId)}
                        >
                          Cancel
                        </button>
                      </div>
                      <div className="home-progress-track">
                        <div
                          className="home-progress-fill"
                          style={{ width: `${pct}%` }}
                        />
                      </div>
                      <div
                        style={{
                          display: "flex",
                          justifyContent: "space-between",
                          fontSize: 11.5,
                          color: "var(--text-secondary)",
                        }}
                      >
                        <span>
                          {formatBytes(tx.bytesTransferred)} /{" "}
                          {formatBytes(tx.fileSize)} ({pct}%)
                        </span>
                        <span>
                          {formatTransferSpeed(tx.speedBytesPerSec)} ·{" "}
                          {formatEta(tx.etaSeconds)}
                        </span>
                      </div>
                    </div>
                  );
                })}
              </div>
            </section>
          ) : null}
        </>
      ) : (
        /* Local Sharing Workspace — Full Existing Functionality Preserved */
        <>
          <section className="explore-header-card">
            <div>
              <div
                style={{
                  display: "flex",
                  alignItems: "center",
                  gap: 10,
                  marginBottom: 4,
                }}
              >
                <button
                  type="button"
                  className="home-link-btn"
                  style={{ padding: "2px 6px" }}
                  onClick={() => setViewMode("overview")}
                >
                  ← Back to Explore &amp; Share
                </button>
                <StatusBadge
                  label={discoveryActive ? "Discovering" : "Ready"}
                  tone={discoveryActive ? "purple" : "neutral"}
                />
              </div>
              <h2 className="explore-header-title">Local Network Sharing</h2>
              <p className="explore-header-sub">
                Discover nearby devices, connect with mutual approval, and send
                files directly.
              </p>
            </div>

            <div
              style={{
                display: "flex",
                flexWrap: "wrap",
                alignItems: "center",
                gap: 10,
              }}
            >
              <button
                type="button"
                className="home-link-btn"
                onClick={() => onNavigate("diagnostics")}
              >
                Diagnostics →
              </button>
              <button
                type="button"
                className={
                  discoveryActive ? "btn btn-secondary" : "btn btn-primary"
                }
                disabled={networkActionBusy}
                onClick={discoveryActive ? onStopDiscovery : onStartDiscovery}
              >
                {networkActionBusy
                  ? "Updating..."
                  : discoveryActive
                    ? "Pause Discovery"
                    : "Find Nearby Devices"}
              </button>
            </div>
          </section>

          {displayedError ? (
            <div
              style={{
                padding: "11px 14px",
                borderRadius: "var(--radius-sm)",
                border: "1px solid var(--gold-border)",
                backgroundColor: "var(--gold-wash)",
                color: "var(--gold-main)",
                fontSize: 12.5,
              }}
            >
              {displayedError}
            </div>
          ) : null}

          {/* Nearby & Connected Devices */}
          <section className="card">
            <div className="card-header">
              <div>
                <h2 className="card-title">Nearby &amp; Connected Devices</h2>
                <p className="card-description">
                  Connect to available devices with explicit approval before
                  sending files.
                </p>
              </div>
              <StatusBadge
                label={`${connectedPeers.length} Connected · ${availableDiscoveredPeers.length} Nearby`}
                tone={connectedPeers.length > 0 ? "purple" : "neutral"}
              />
            </div>

            {connectedPeers.length === 0 &&
            availableDiscoveredPeers.length === 0 ? (
              <EmptyState
                icon={<NetworkIcon />}
                title={
                  discoveryActive
                    ? "Searching for nearby devices..."
                    : "No devices discovered yet"
                }
                description={
                  discoveryActive
                    ? "Keep SHADOWSHARE open and discovering on your other device on the same network."
                    : "Start local discovery to find nearby devices ready to receive files."
                }
                action={
                  !discoveryActive ? (
                    <button
                      type="button"
                      className="btn btn-primary"
                      disabled={networkActionBusy}
                      onClick={onStartDiscovery}
                    >
                      Find Nearby Devices
                    </button>
                  ) : undefined
                }
              />
            ) : (
              <div className="explore-devices-grid">
                {connectedPeers.map((peer) => {
                  const isSelected = peer.peerId === selectedPeerId;
                  const stageInfo = translateConnectionStage(
                    peer.stage,
                    "Connected",
                  );
                  const matchingDiscovery = discoveredPeers.find(
                    (d) => d.peerId === peer.peerId,
                  );
                  return (
                    <article
                      key={`connected-${peer.peerId}`}
                      className={`explore-device-card is-connected ${
                        isSelected ? "is-selected" : ""
                      }`}
                    >
                      <div className="explore-device-top">
                        <div style={{ display: "flex", gap: 10, minWidth: 0 }}>
                          <span
                            className="explore-device-avatar"
                            aria-hidden="true"
                          >
                            <UserIdentityIcon />
                          </span>
                          <div style={{ minWidth: 0 }}>
                            <div
                              style={{
                                fontSize: 13.5,
                                fontWeight: 600,
                                color: isSelected
                                  ? "var(--gold-main)"
                                  : "var(--text-ivory)",
                              }}
                            >
                              Device · {shortPeerId(peer.peerId)}
                            </div>
                            <div
                              style={{
                                fontSize: 11.5,
                                color: "var(--text-secondary)",
                                marginTop: 2,
                              }}
                            >
                              {describeDeviceOrigin(
                                matchingDiscovery?.discoverySource,
                              )}
                            </div>
                          </div>
                        </div>

                        <StatusBadge
                          label={stageInfo.label}
                          tone={stageInfo.tone}
                        />
                      </div>

                      <div className="explore-device-actions">
                        <button
                          type="button"
                          className="btn btn-primary"
                          style={{ flex: 1, padding: "7px 12px", fontSize: 12 }}
                          onClick={() => handleFocusSendForPeer(peer.peerId)}
                        >
                          {isSelected ? "Selected to Send" : "Send Files"}
                        </button>
                        <button
                          type="button"
                          className="btn btn-secondary"
                          style={{ padding: "7px 12px", fontSize: 12 }}
                          onClick={() => onDisconnectPeer(peer.peerId)}
                        >
                          Disconnect
                        </button>
                      </div>
                    </article>
                  );
                })}

                {availableDiscoveredPeers.map((peer) => {
                  const attempt = connectionStates.find(
                    (s) => s.peerId === peer.peerId,
                  );
                  const stageInfo = translateConnectionStage(
                    attempt?.stage,
                    attempt?.state,
                  );
                  const isBusy =
                    Boolean(connectingPeerIds[peer.peerId]) ||
                    attempt?.state === "Connecting" ||
                    attempt?.state === "PendingApproval";

                  return (
                    <article
                      key={`nearby-${peer.peerId}`}
                      className="explore-device-card"
                    >
                      <div className="explore-device-top">
                        <div style={{ display: "flex", gap: 10, minWidth: 0 }}>
                          <span
                            className="explore-device-avatar"
                            aria-hidden="true"
                          >
                            <UserIdentityIcon />
                          </span>
                          <div style={{ minWidth: 0 }}>
                            <div
                              style={{
                                fontSize: 13.5,
                                fontWeight: 600,
                                color: "var(--text-ivory)",
                              }}
                            >
                              Device · {shortPeerId(peer.peerId)}
                            </div>
                            <div
                              style={{
                                fontSize: 11.5,
                                color: "var(--text-secondary)",
                                marginTop: 2,
                              }}
                            >
                              {describeDeviceOrigin(peer.discoverySource)}
                            </div>
                          </div>
                        </div>

                        <StatusBadge
                          label={stageInfo.label}
                          tone={stageInfo.tone}
                        />
                      </div>

                      <div className="explore-device-actions">
                        <button
                          type="button"
                          className="btn btn-primary"
                          style={{
                            width: "100%",
                            padding: "7px 12px",
                            fontSize: 12,
                          }}
                          disabled={isBusy}
                          onClick={() => onConnectPeer(peer.peerId)}
                        >
                          {isBusy ? "Connecting..." : "Connect"}
                        </button>
                      </div>
                    </article>
                  );
                })}
              </div>
            )}
          </section>

          {/* Send Files Directly */}
          <section
            ref={sendWorkspaceRef}
            className="card"
            aria-label="Send Files Directly"
          >
            <div className="card-header">
              <div>
                <h2 className="card-title">Send Files Directly</h2>
                <p className="card-description">
                  {selectedPeerId
                    ? `Recipient: Device · ${shortPeerId(selectedPeerId)}`
                    : "Select a connected device above to enable sending."}
                </p>
              </div>
              <button
                type="button"
                className="btn btn-secondary"
                disabled={pickingFiles}
                onClick={() => void handleSelectFiles()}
              >
                {pickingFiles ? "Opening..." : "Select Files"}
              </button>
            </div>

            <div
              className={`explore-dropzone ${isDragOver ? "is-drag-over" : ""}`}
            >
              <span className="empty-state-icon" aria-hidden="true">
                <SendIcon />
              </span>
              <div
                style={{
                  fontSize: 14,
                  fontWeight: 600,
                  color: "var(--text-ivory)",
                }}
              >
                {tauriRuntime
                  ? "Drop files here or browse from your computer"
                  : "Select files from your computer"}
              </div>
              <div style={{ fontSize: 12, color: "var(--text-secondary)" }}>
                {tauriRuntime
                  ? "Drag-and-drop and native multi-file selection are supported. Receiver approval is always required."
                  : "Run inside the desktop app to enable native drag-and-drop and file selection."}
              </div>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ marginTop: 4 }}
                disabled={pickingFiles}
                onClick={() => void handleSelectFiles()}
              >
                {pickingFiles ? "Opening..." : "Select Files"}
              </button>
            </div>

            {stagedFiles.length > 0 ? (
              <div style={{ marginTop: 16 }}>
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "space-between",
                    marginBottom: 10,
                  }}
                >
                  <span
                    style={{ fontSize: 12.5, color: "var(--text-secondary)" }}
                  >
                    {stagedFiles.length}{" "}
                    {stagedFiles.length === 1 ? "file" : "files"} staged (
                    {formatBytes(totalStagedBytes)})
                  </span>
                  <button
                    type="button"
                    className="btn btn-primary"
                    disabled={!selectedPeerId || anySending}
                    onClick={() => void handleSendAll()}
                  >
                    {anySending
                      ? "Sending..."
                      : `Send ${stagedFiles.length === 1 ? "File" : "Files"}`}
                  </button>
                </div>

                <div className="info-list">
                  {stagedFiles.map((file) => (
                    <div
                      key={file.path}
                      style={{
                        padding: "10px 12px",
                        borderRadius: "var(--radius-sm)",
                        border: "1px solid var(--border-subtle)",
                        backgroundColor: "var(--bg-elevated)",
                        display: "flex",
                        alignItems: "center",
                        justifyContent: "space-between",
                        gap: 10,
                      }}
                    >
                      <div style={{ minWidth: 0 }}>
                        <div
                          style={{
                            fontSize: 13,
                            fontWeight: 600,
                            color: "var(--text-ivory)",
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                            whiteSpace: "nowrap",
                          }}
                        >
                          {file.fileName}
                        </div>
                        <div
                          style={{
                            fontSize: 11.5,
                            color: "var(--text-secondary)",
                            marginTop: 2,
                          }}
                        >
                          {formatBytes(file.fileSize)} · {file.fileType}
                        </div>
                      </div>

                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{
                          padding: "5px 10px",
                          fontSize: 11.5,
                          flexShrink: 0,
                        }}
                        disabled={Boolean(sendingPaths[file.path])}
                        onClick={() => handleRemoveStaged(file.path)}
                      >
                        Remove
                      </button>
                    </div>
                  ))}
                </div>
              </div>
            ) : null}

            {activeOutbound.length > 0 ? (
              <div
                style={{
                  marginTop: 18,
                  paddingTop: 14,
                  borderTop: "1px solid var(--border-subtle)",
                }}
              >
                <div
                  style={{
                    fontSize: 12,
                    fontWeight: 600,
                    color: "var(--text-ivory)",
                    marginBottom: 10,
                  }}
                >
                  Active Outbound Transfers ({activeOutbound.length})
                </div>
                <div className="info-list">
                  {activeOutbound.map((tx) => {
                    const pct =
                      tx.fileSize > 0
                        ? Math.min(
                            100,
                            Math.round(
                              (tx.bytesTransferred / tx.fileSize) * 100,
                            ),
                          )
                        : 0;
                    return (
                      <div key={tx.transferId} className="home-transfer-row">
                        <div
                          style={{
                            display: "flex",
                            alignItems: "center",
                            justifyContent: "space-between",
                            gap: 10,
                          }}
                        >
                          <div style={{ minWidth: 0 }}>
                            <div
                              style={{
                                fontSize: 13,
                                fontWeight: 600,
                                color: "var(--text-ivory)",
                              }}
                            >
                              {tx.fileName}
                            </div>
                            <div
                              style={{
                                fontSize: 11.5,
                                color: "var(--text-secondary)",
                              }}
                            >
                              To Device · {shortPeerId(tx.peerId)} ·{" "}
                              {formatBytes(tx.bytesTransferred)} /{" "}
                              {formatBytes(tx.fileSize)} ({pct}%)
                            </div>
                          </div>
                          <div
                            style={{
                              display: "flex",
                              alignItems: "center",
                              gap: 8,
                              flexShrink: 0,
                            }}
                          >
                            <StatusBadge
                              label={formatTransferStatusLabel(tx)}
                              tone={outboundStatusTone(tx.status)}
                            />
                            <button
                              type="button"
                              className="btn btn-secondary"
                              style={{ padding: "5px 10px", fontSize: 11.5 }}
                              onClick={() =>
                                void onCancelTransfer(tx.transferId)
                              }
                            >
                              Cancel
                            </button>
                          </div>
                        </div>
                        <div className="home-progress-track">
                          <div
                            className="home-progress-fill"
                            style={{ width: `${pct}%` }}
                          />
                        </div>
                        <div
                          style={{
                            display: "flex",
                            justifyContent: "space-between",
                            fontSize: 11.5,
                            color: "var(--text-secondary)",
                          }}
                        >
                          <span>
                            Speed: {formatTransferSpeed(tx.speedBytesPerSec)}
                          </span>
                          <span>ETA: {formatEta(tx.etaSeconds)}</span>
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>
            ) : null}
          </section>
        </>
      )}

      {/* Recent Transfers (always visible for real outbound records) */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Recent Transfers</h2>
            <p className="card-description">
              Recent outgoing file transfers sent from this device.
            </p>
          </div>
          <button
            type="button"
            className="btn btn-secondary"
            onClick={() => onNavigate("downloads")}
          >
            View Downloads
          </button>
        </div>

        {recentOutbound.length === 0 ? (
          <div
            style={{
              padding: "18px 14px",
              borderRadius: "var(--radius-sm)",
              border: "1px dashed var(--border-default)",
              textAlign: "center",
              fontSize: 12.5,
              color: "var(--text-secondary)",
            }}
          >
            No outgoing transfers recorded yet. Sent files will appear here with
            their delivery status.
          </div>
        ) : (
          <div className="info-list">
            {recentOutbound.map((tx) => {
              const rejectionSummary = formatRejectionSummary(tx);
              const badgeTone =
                tx.status === "Completed" && !isTransferVisiblyCompleted(tx)
                  ? "gold"
                  : outboundStatusTone(tx.status);
              return (
                <div key={tx.transferId} className="info-row">
                  <div style={{ minWidth: 0 }}>
                    <div
                      style={{
                        fontSize: 13.5,
                        fontWeight: 600,
                        color: "var(--text-ivory)",
                        wordBreak: "break-all",
                      }}
                    >
                      {tx.fileName}
                    </div>
                    <div
                      style={{
                        fontSize: 12,
                        color: "var(--text-secondary)",
                        marginTop: 2,
                      }}
                    >
                      {formatBytes(tx.fileSize)} · To Device ·{" "}
                      {shortPeerId(tx.peerId)} ·{" "}
                      {formatEpochTime(tx.completedAtMs ?? tx.createdAtMs)}
                      {rejectionSummary ? ` · ${rejectionSummary}` : ""}
                    </div>
                  </div>
                  <StatusBadge
                    label={formatTransferStatusLabel(tx)}
                    tone={badgeTone}
                  />
                </div>
              );
            })}
          </div>
        )}
      </section>

      {/* LOCAL NETWORK SHARING Modal Overlay */}
      {showLocalModal ? (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="local-sharing-modal-title"
          style={{
            position: "fixed",
            inset: 0,
            zIndex: 990,
            backgroundColor: "rgba(6, 6, 10, 0.78)",
            backdropFilter: "blur(6px)",
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            padding: 24,
          }}
        >
          <div
            className="card"
            style={{
              width: "100%",
              maxWidth: 520,
              borderColor: "var(--gold-border)",
              background:
                "linear-gradient(160deg, rgba(24, 24, 34, 0.98) 0%, rgba(15, 15, 22, 0.99) 100%)",
              boxShadow: "0 20px 60px rgba(0, 0, 0, 0.68)",
            }}
          >
            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "space-between",
                gap: 14,
                paddingBottom: 14,
                borderBottom: "1px solid var(--border-subtle)",
                marginBottom: 16,
              }}
            >
              <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
                <ShadowGhostEmblem size={40} />
                <div>
                  <h2
                    id="local-sharing-modal-title"
                    className="card-title"
                    style={{
                      fontFamily: "var(--font-serif)",
                      letterSpacing: "0.08em",
                      color: "var(--text-ivory)",
                    }}
                  >
                    LOCAL NETWORK SHARING
                  </h2>
                  <p className="card-description">
                    Fast, encrypted peer-to-peer transfers across your local
                    network.
                  </p>
                </div>
              </div>
              <StatusBadge label={localStatusSummary} tone="purple" />
            </div>

            <div className="info-list" style={{ marginBottom: 18 }}>
              {LOCAL_SHARING_HIGHLIGHTS.map((item) => (
                <div key={item} className="info-row">
                  <span className="info-key" style={{ color: "var(--text-ivory)" }}>
                    {item}
                  </span>
                  <span
                    className="explore-capability-dot"
                    aria-hidden="true"
                  />
                </div>
              ))}
            </div>

            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "flex-end",
                gap: 10,
              }}
            >
              <button
                type="button"
                className="btn btn-secondary"
                onClick={() => setShowLocalModal(false)}
              >
                Close
              </button>
              <button
                type="button"
                className="btn btn-primary"
                onClick={enterLocalWorkspace}
              >
                Open Local Sharing Workspace
              </button>
            </div>
          </div>
        </div>
      ) : null}

      {/* Add Magnet Link Modal */}
      {showMagnetModal ? (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="magnet-modal-title"
          style={{
            position: "fixed",
            inset: 0,
            zIndex: 995,
            backgroundColor: "rgba(6, 6, 10, 0.78)",
            backdropFilter: "blur(6px)",
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            padding: 24,
          }}
        >
          <div
            className="card"
            style={{
              width: "100%",
              maxWidth: 560,
              borderColor: "var(--gold-border)",
              background:
                "linear-gradient(160deg, rgba(24, 24, 34, 0.98) 0%, rgba(15, 15, 22, 0.99) 100%)",
              boxShadow: "0 20px 60px rgba(0, 0, 0, 0.68)",
            }}
          >
            <div className="card-header">
              <div>
                <h2
                  id="magnet-modal-title"
                  className="card-title"
                  style={{
                    fontFamily: "var(--font-serif)",
                    letterSpacing: "0.04em",
                    color: "var(--text-ivory)",
                  }}
                >
                  Add Magnet Link
                </h2>
                <p className="card-description">
                  Paste a magnet link, choose your download folder, and start
                  downloading from peers.
                </p>
              </div>
              <StatusBadge label="Global P2P" tone="purple" />
            </div>

            {torrentModalError ? (
              <div
                style={{
                  marginBottom: 12,
                  padding: "9px 12px",
                  borderRadius: "var(--radius-sm)",
                  border: "1px solid var(--gold-border)",
                  backgroundColor: "var(--gold-wash)",
                  color: "var(--gold-main)",
                  fontSize: 12.5,
                }}
              >
                {torrentModalError}
              </div>
            ) : null}

            <div style={{ display: "flex", gap: 8, marginBottom: 14 }}>
              <input
                type="text"
                aria-label="Magnet URI"
                placeholder="magnet:?xt=urn:btih:..."
                value={magnetInput}
                onChange={(e) => {
                  setMagnetInput(e.target.value);
                  setMagnetPreview(null);
                }}
                style={{
                  flex: 1,
                  padding: "9px 12px",
                  borderRadius: "var(--radius-sm)",
                  border: "1px solid var(--border-default)",
                  backgroundColor: "var(--bg-elevated)",
                  color: "var(--text-primary)",
                  fontFamily: "var(--font-mono)",
                  fontSize: 12,
                  outline: "none",
                }}
              />
              <button
                type="button"
                className="btn btn-secondary"
                disabled={inspectingTorrent || !magnetInput.trim()}
                onClick={() => void handleValidateMagnet()}
              >
                {inspectingTorrent ? "Checking..." : "Preview"}
              </button>
            </div>

            {magnetPreview ? (
              <div className="info-list" style={{ marginBottom: 14 }}>
                <div className="info-row">
                  <span className="info-key">Download Name</span>
                  <span
                    className="info-value"
                    style={{ color: "var(--text-ivory)" }}
                  >
                    {magnetPreview.name}
                  </span>
                </div>
                <div className="info-row">
                  <span className="info-key">File Details</span>
                  <StatusBadge
                    label="Fetches automatically from peers"
                    tone="neutral"
                  />
                </div>
              </div>
            ) : null}

            <div
              className="info-row"
              style={{
                marginBottom: 16,
                paddingTop: 10,
                borderTop: "1px solid var(--border-subtle)",
              }}
            >
              <div style={{ minWidth: 0 }}>
                <div className="info-key">Save Location</div>
                <div
                  style={{
                    fontSize: 12,
                    color: "var(--text-ivory)",
                    wordBreak: "break-all",
                    marginTop: 2,
                  }}
                >
                  {torrentDestFolder ??
                    torrentsState?.defaultDownloadDir ??
                    "Default Downloads\\ShadowShare\\Torrents"}
                </div>
              </div>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ padding: "6px 10px", fontSize: 12, flexShrink: 0 }}
                onClick={() => void handleChooseTorrentDestination()}
              >
                Change Folder
              </button>
            </div>

            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "flex-end",
                gap: 10,
              }}
            >
              <button
                type="button"
                className="btn btn-secondary"
                onClick={() => setShowMagnetModal(false)}
              >
                Cancel
              </button>
              <button
                type="button"
                className="btn btn-primary"
                disabled={torrentActionBusy || !magnetInput.trim()}
                onClick={() => void handleConfirmMagnetDownload()}
              >
                {torrentActionBusy ? "Starting..." : "Start Download"}
              </button>
            </div>
          </div>
        </div>
      ) : null}

      {/* Open .torrent File Preview Modal */}
      {torrentFilePreview ? (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="torrent-file-modal-title"
          style={{
            position: "fixed",
            inset: 0,
            zIndex: 995,
            backgroundColor: "rgba(6, 6, 10, 0.78)",
            backdropFilter: "blur(6px)",
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            padding: 24,
          }}
        >
          <div
            className="card"
            style={{
              width: "100%",
              maxWidth: 580,
              borderColor: "var(--gold-border)",
              background:
                "linear-gradient(160deg, rgba(24, 24, 34, 0.98) 0%, rgba(15, 15, 22, 0.99) 100%)",
              boxShadow: "0 20px 60px rgba(0, 0, 0, 0.68)",
            }}
          >
            <div className="card-header">
              <div>
                <h2
                  id="torrent-file-modal-title"
                  className="card-title"
                  style={{
                    fontFamily: "var(--font-serif)",
                    letterSpacing: "0.04em",
                    color: "var(--text-ivory)",
                  }}
                >
                  Confirm Torrent Download
                </h2>
                <p className="card-description">
                  Review verified .torrent metadata and select a destination
                  folder.
                </p>
              </div>
              <StatusBadge
                label={formatBytes(torrentFilePreview.totalSizeBytes)}
                tone="purple"
              />
            </div>

            {torrentModalError ? (
              <div
                style={{
                  marginBottom: 12,
                  padding: "9px 12px",
                  borderRadius: "var(--radius-sm)",
                  border: "1px solid var(--gold-border)",
                  backgroundColor: "var(--gold-wash)",
                  color: "var(--gold-main)",
                  fontSize: 12.5,
                }}
              >
                {torrentModalError}
              </div>
            ) : null}

            <div className="info-list" style={{ marginBottom: 14 }}>
              <div className="info-row">
                <span className="info-key">Name</span>
                <span
                  className="info-value"
                  style={{ color: "var(--gold-main)", fontWeight: 600 }}
                >
                  {torrentFilePreview.name}
                </span>
              </div>
              <div className="info-row">
                <span className="info-key">Info Hash</span>
                <span className="info-value" style={{ userSelect: "text" }}>
                  {torrentFilePreview.infoHash}
                </span>
              </div>
              <div className="info-row">
                <span className="info-key">Files</span>
                <span className="info-value">
                  {torrentFilePreview.files.length} item(s) ·{" "}
                  {formatBytes(torrentFilePreview.totalSizeBytes)}
                </span>
              </div>
            </div>

            <div
              style={{
                maxHeight: 150,
                overflowY: "auto",
                padding: 10,
                borderRadius: "var(--radius-sm)",
                backgroundColor: "rgba(12, 12, 18, 0.72)",
                border: "1px solid var(--border-subtle)",
                marginBottom: 14,
              }}
            >
              {torrentFilePreview.files.map((f) => (
                <div
                  key={f.index}
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    gap: 10,
                    fontSize: 12,
                    padding: "4px 0",
                    color: "var(--text-secondary)",
                  }}
                >
                  <span
                    style={{
                      overflow: "hidden",
                      textOverflow: "ellipsis",
                      whiteSpace: "nowrap",
                    }}
                  >
                    {f.relativePath}
                  </span>
                  <span style={{ flexShrink: 0 }}>
                    {formatBytes(f.sizeBytes)}
                  </span>
                </div>
              ))}
            </div>

            <div
              className="info-row"
              style={{
                marginBottom: 16,
                paddingTop: 10,
                borderTop: "1px solid var(--border-subtle)",
              }}
            >
              <div style={{ minWidth: 0 }}>
                <div className="info-key">Save Location</div>
                <div
                  style={{
                    fontSize: 12,
                    color: "var(--text-ivory)",
                    wordBreak: "break-all",
                    marginTop: 2,
                  }}
                >
                  {torrentDestFolder ??
                    torrentsState?.defaultDownloadDir ??
                    "Default Downloads\\ShadowShare\\Torrents"}
                </div>
              </div>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ padding: "6px 10px", fontSize: 12, flexShrink: 0 }}
                onClick={() => void handleChooseTorrentDestination()}
              >
                Change Folder
              </button>
            </div>

            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "flex-end",
                gap: 10,
              }}
            >
              <button
                type="button"
                className="btn btn-secondary"
                onClick={() => {
                  setTorrentFilePreview(null);
                  setTorrentFilePath(null);
                }}
              >
                Cancel
              </button>
              <button
                type="button"
                className="btn btn-primary"
                disabled={torrentActionBusy}
                onClick={() => void handleConfirmTorrentFileDownload()}
              >
                {torrentActionBusy ? "Starting..." : "Start Download"}
              </button>
            </div>
          </div>
        </div>
      ) : null}

      <CreateTorrentModal
        open={showCreateTorrentModal}
        onClose={() => setShowCreateTorrentModal(false)}
        onSharedStarted={() => {}}
        onNavigateDownloads={() => onNavigate("downloads")}
      />

      <GlobalPeerExplorerModal
        open={showGlobalPeerExplorer}
        torrents={torrentsState?.torrents ?? []}
        onClose={() => setShowGlobalPeerExplorer(false)}
      />
    </div>
  );
}
