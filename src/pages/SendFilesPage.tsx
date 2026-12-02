import { isTauri } from "@tauri-apps/api/core";
import { getCurrentWebview } from "@tauri-apps/api/webview";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import {
  DownloadsIcon,
  ExploreIcon,
  NetworkIcon,
  SendIcon,
  UserIdentityIcon,
} from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import { inspectLocalFiles } from "../services/transferService";
import type { NavSectionId } from "../types/navigation";
import type { NetworkNodeStatus, PeerDiscoverySource } from "../types/network";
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
  networkActionBusy: boolean;
  connectingPeerIds: Record<string, boolean>;
  networkError: string | null;
  transferError: string | null;
  onStartDiscovery: () => void;
  onStopDiscovery: () => void;
  onConnectPeer: (peerId: string) => void;
  onDisconnectPeer: (peerId: string) => void;
  onPickFiles: () => Promise<LocalFileInfo[]>;
  onSendFile: (peerId: string, filePath: string) => Promise<void>;
  onCancelTransfer: (transferId: string) => Promise<void>;
  onNavigate: (section: NavSectionId) => void;
}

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
  networkActionBusy,
  connectingPeerIds,
  networkError,
  transferError,
  onStartDiscovery,
  onStopDiscovery,
  onConnectPeer,
  onDisconnectPeer,
  onPickFiles,
  onSendFile,
  onCancelTransfer,
  onNavigate,
}: SendFilesPageProps) {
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
    if (!tauriRuntime) return;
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
  }, [tauriRuntime, mergeStagedFiles]);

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
  const displayedError = localError ?? transferError ?? networkError;

  return (
    <div className="stack-lg">
      {/* 1. Header with Local vs Global P2P Sharing distinction */}
      <section className="explore-header-card">
        <div>
          <h2 className="explore-header-title">Explore &amp; Share</h2>
          <p className="explore-header-sub">
            Discover devices and share files across your network.
          </p>
        </div>

        <div className="explore-scope-pills">
          <div className="explore-scope-pill is-local">
            <NetworkIcon width={15} height={15} />
            <span>
              <strong>Local Sharing</strong> ·{" "}
              {discoveryActive ? "Discovering" : "Ready"}
            </span>
          </div>
          <div className="explore-scope-pill">
            <ExploreIcon width={15} height={15} />
            <span>
              <strong>Global P2P Sharing</strong> · Engine Pending
            </span>
          </div>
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

      {/* 2. Nearby & Connected Devices (Main Prominent Section) */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Nearby &amp; Connected Devices</h2>
            <p className="card-description">
              Connect to available devices with explicit mutual approval, then
              send files directly.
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
            <StatusBadge
              label={`${connectedPeers.length} Connected · ${availableDiscoveredPeers.length} Nearby`}
              tone={connectedPeers.length > 0 ? "purple" : "neutral"}
            />
            <button
              type="button"
              className="home-link-btn"
              onClick={() => onNavigate("diagnostics")}
            >
              Diagnostics →
            </button>
            <button
              type="button"
              className={discoveryActive ? "btn btn-secondary" : "btn btn-primary"}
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
        </div>

        {connectedPeers.length === 0 && availableDiscoveredPeers.length === 0 ? (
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
              const stageInfo = translateConnectionStage(peer.stage, "Connected");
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
                      <span className="explore-device-avatar" aria-hidden="true">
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
                          {describeDeviceOrigin(matchingDiscovery?.discoverySource)}
                        </div>
                      </div>
                    </div>

                    <StatusBadge label={stageInfo.label} tone={stageInfo.tone} />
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
                      <span className="explore-device-avatar" aria-hidden="true">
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

                    <StatusBadge label={stageInfo.label} tone={stageInfo.tone} />
                  </div>

                  <div className="explore-device-actions">
                    <button
                      type="button"
                      className="btn btn-primary"
                      style={{ width: "100%", padding: "7px 12px", fontSize: 12 }}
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

      {/* 3. Send Files Directly + 4. Global P2P Swarm */}
      <div className="explore-workspace-grid">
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
                <span style={{ fontSize: 12.5, color: "var(--text-secondary)" }}>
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
                      style={{ padding: "5px 10px", fontSize: 11.5, flexShrink: 0 }}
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
                            onClick={() => void onCancelTransfer(tx.transferId)}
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

        {/* Global P2P Swarm */}
        <section className="card explore-swarm-card" aria-label="Global P2P Swarm">
          <div className="card-header">
            <div>
              <h2 className="card-title">Global P2P Swarm</h2>
              <p className="card-description">
                Magnet links, .torrent files, and swarm seeding.
              </p>
            </div>
            <StatusBadge label="Engine Pending" tone="neutral" />
          </div>

          <div className="explore-swarm-list">
            <button
              type="button"
              className="home-action-tile is-unavailable"
              disabled
            >
              <div className="home-action-head">
                <span className="home-action-icon" aria-hidden="true">
                  <ExploreIcon />
                </span>
                <span className="home-action-tag">Engine Pending</span>
              </div>
              <div>
                <div className="home-action-title">Add Magnet Link</div>
                <div className="home-action-desc">
                  Paste a magnet link once the BitTorrent engine is enabled.
                </div>
              </div>
            </button>

            <button
              type="button"
              className="home-action-tile is-unavailable"
              disabled
            >
              <div className="home-action-head">
                <span className="home-action-icon" aria-hidden="true">
                  <DownloadsIcon />
                </span>
                <span className="home-action-tag">Engine Pending</span>
              </div>
              <div>
                <div className="home-action-title">Open .torrent File</div>
                <div className="home-action-desc">
                  Load a torrent file once the BitTorrent engine is enabled.
                </div>
              </div>
            </button>

            <button
              type="button"
              className="home-action-tile is-unavailable"
              disabled
            >
              <div className="home-action-head">
                <span className="home-action-icon" aria-hidden="true">
                  <SendIcon />
                </span>
                <span className="home-action-tag">Engine Pending</span>
              </div>
              <div>
                <div className="home-action-title">Create Torrent</div>
                <div className="home-action-desc">
                  Package local files for global swarm sharing in a future
                  release.
                </div>
              </div>
            </button>
          </div>
        </section>
      </div>

      {/* 5. Recent Transfers */}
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
    </div>
  );
}
