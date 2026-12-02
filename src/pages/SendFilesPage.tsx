import { useEffect, useMemo, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import {
  DownloadsIcon,
  ExploreIcon,
  NetworkIcon,
  SendIcon,
} from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";
import type { NetworkNodeStatus } from "../types/network";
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
  const [sendingPaths, setSendingPaths] = useState<Record<string, boolean>>({});
  const [localError, setLocalError] = useState<string | null>(null);

  const discoveryActive = nodeStatus?.discoveryState === "Active";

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
        .slice(0, 5),
    [transfersState?.completedTransfers],
  );

  const handleSelectFiles = async () => {
    setPickingFiles(true);
    setLocalError(null);
    try {
      const picked = await onPickFiles();
      if (picked.length > 0) {
        setStagedFiles((prev) => {
          const existing = new Set(prev.map((f) => f.path));
          const merged = [...prev];
          for (const item of picked) {
            if (!existing.has(item.path)) {
              merged.push(item);
            }
          }
          return merged;
        });
      }
    } catch (err) {
      setLocalError(err instanceof Error ? err.message : String(err));
    } finally {
      setPickingFiles(false);
    }
  };

  const handleRemoveStaged = (path: string) => {
    setStagedFiles((prev) => prev.filter((f) => f.path !== path));
  };

  const handleSendSingle = async (file: LocalFileInfo) => {
    if (!selectedPeerId) {
      setLocalError("Connect and select a device first.");
      return;
    }
    setSendingPaths((prev) => ({ ...prev, [file.path]: true }));
    setLocalError(null);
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
  };

  const handleSendAll = async () => {
    if (!selectedPeerId || stagedFiles.length === 0) return;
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

  const displayedError = localError ?? transferError ?? networkError;

  return (
    <div className="stack-lg">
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

      {/* Local Network & Direct Device Sharing */}
      <div className="two-col-grid">
        {/* Devices Discovery & Connection */}
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Nearby &amp; Connected Devices</h2>
              <p className="card-description">
                Find devices on your network and connect with mutual consent.
              </p>
            </div>
            <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
              <button
                type="button"
                className={discoveryActive ? "btn btn-secondary" : "btn btn-primary"}
                style={{ padding: "6px 12px", fontSize: 12 }}
                disabled={networkActionBusy}
                onClick={discoveryActive ? onStopDiscovery : onStartDiscovery}
              >
                {networkActionBusy
                  ? "Updating..."
                  : discoveryActive
                    ? "Pause Discovery"
                    : "Find Nearby"}
              </button>
            </div>
          </div>

          {/* Connected Devices */}
          {connectedPeers.length > 0 ? (
            <div style={{ marginBottom: 14 }}>
              <div
                style={{
                  fontSize: 11,
                  fontWeight: 600,
                  textTransform: "uppercase",
                  letterSpacing: "0.08em",
                  color: "var(--text-muted)",
                  marginBottom: 8,
                }}
              >
                Connected Devices ({connectedPeers.length})
              </div>
              <div className="info-list">
                {connectedPeers.map((peer) => {
                  const isSelected = peer.peerId === selectedPeerId;
                  const stageInfo = translateConnectionStage(
                    peer.stage,
                    "Connected",
                  );
                  return (
                    <div
                      key={peer.peerId}
                      style={{
                        padding: "11px 12px",
                        borderRadius: "var(--radius-sm)",
                        border: `1px solid ${
                          isSelected
                            ? "var(--gold-border)"
                            : "var(--border-subtle)"
                        }`,
                        backgroundColor: isSelected
                          ? "var(--gold-wash)"
                          : "var(--bg-elevated)",
                        display: "flex",
                        alignItems: "center",
                        justifyContent: "space-between",
                        gap: 10,
                      }}
                    >
                      <button
                        type="button"
                        onClick={() => setSelectedPeerId(peer.peerId)}
                        style={{
                          textAlign: "left",
                          flex: 1,
                          minWidth: 0,
                        }}
                      >
                        <div
                          style={{
                            fontSize: 13,
                            fontWeight: 600,
                            color: isSelected
                              ? "var(--gold-main)"
                              : "var(--text-ivory)",
                          }}
                        >
                          {shortPeerId(peer.peerId)}
                        </div>
                        <div
                          style={{
                            fontSize: 11.5,
                            color: "var(--text-secondary)",
                            marginTop: 2,
                          }}
                        >
                          {isSelected
                            ? "Selected recipient · Direct link"
                            : "Click to select for file sharing"}
                        </div>
                      </button>

                      <div
                        style={{
                          display: "flex",
                          alignItems: "center",
                          gap: 8,
                          flexShrink: 0,
                        }}
                      >
                        <StatusBadge
                          label={stageInfo.label}
                          tone={stageInfo.tone}
                        />
                        <button
                          type="button"
                          className="btn btn-secondary"
                          style={{ padding: "5px 10px", fontSize: 11.5 }}
                          onClick={() => onDisconnectPeer(peer.peerId)}
                        >
                          Disconnect
                        </button>
                      </div>
                    </div>
                  );
                })}
              </div>
            </div>
          ) : null}

          {/* Discovered Available Devices */}
          <div>
            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "space-between",
                marginBottom: 8,
              }}
            >
              <span
                style={{
                  fontSize: 11,
                  fontWeight: 600,
                  textTransform: "uppercase",
                  letterSpacing: "0.08em",
                  color: "var(--text-muted)",
                }}
              >
                Available Nearby ({availableDiscoveredPeers.length})
              </span>
              <button
                type="button"
                className="home-link-btn"
                style={{ fontSize: 11.5 }}
                onClick={() => onNavigate("diagnostics")}
              >
                Remote lookup &amp; diagnostics →
              </button>
            </div>

            {availableDiscoveredPeers.length === 0 ? (
              <EmptyState
                icon={<NetworkIcon />}
                title={
                  discoveryActive
                    ? "Looking for nearby devices..."
                    : connectedPeers.length > 0
                      ? "No other nearby devices"
                      : "Nearby discovery is paused"
                }
                description={
                  discoveryActive
                    ? "Make sure SHADOWSHARE is open and discovering on the other device on your Wi-Fi or LAN."
                    : "Turn on Find Nearby to automatically spot devices on your local network."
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
              <div className="info-list">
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
                    <div
                      key={peer.peerId}
                      style={{
                        padding: "11px 12px",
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
                          }}
                        >
                          {shortPeerId(peer.peerId)}
                        </div>
                        <div
                          style={{
                            fontSize: 11.5,
                            color: "var(--text-secondary)",
                            marginTop: 2,
                          }}
                        >
                          {peer.discoverySource === "InternetDht"
                            ? "Remote device"
                            : "Nearby on local network"}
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
                          label={stageInfo.label}
                          tone={stageInfo.tone}
                        />
                        <button
                          type="button"
                          className="btn btn-primary"
                          style={{ padding: "6px 12px", fontSize: 12 }}
                          disabled={isBusy}
                          onClick={() => onConnectPeer(peer.peerId)}
                        >
                          {isBusy ? "Connecting..." : "Connect"}
                        </button>
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </section>

        {/* Direct File Staging & Dispatch */}
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Send Files Directly</h2>
              <p className="card-description">
                {selectedPeerId
                  ? `Sending to ${shortPeerId(selectedPeerId)} · Receiver approval required`
                  : "Select or connect a device on the left to send files."}
              </p>
            </div>
            <div style={{ display: "flex", gap: 8 }}>
              <button
                type="button"
                className="btn btn-secondary"
                disabled={pickingFiles}
                onClick={() => void handleSelectFiles()}
              >
                {pickingFiles ? "Opening..." : "Select Files"}
              </button>
              {stagedFiles.length > 1 && selectedPeerId ? (
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={() => void handleSendAll()}
                >
                  Send All ({stagedFiles.length})
                </button>
              ) : null}
            </div>
          </div>

          {stagedFiles.length === 0 ? (
            <EmptyState
              icon={<SendIcon />}
              title="No files selected yet"
              description="Choose one or more files from your computer to send directly over an encrypted connection."
              action={
                <button
                  type="button"
                  className="btn btn-primary"
                  disabled={pickingFiles}
                  onClick={() => void handleSelectFiles()}
                >
                  Choose Files to Send
                </button>
              }
            />
          ) : (
            <div className="info-list">
              {stagedFiles.map((file) => {
                const isSending = Boolean(sendingPaths[file.path]);
                return (
                  <div
                    key={file.path}
                    style={{
                      padding: "11px 12px",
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

                    <div style={{ display: "flex", gap: 8, flexShrink: 0 }}>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "5px 10px", fontSize: 12 }}
                        onClick={() => handleRemoveStaged(file.path)}
                      >
                        Remove
                      </button>
                      <button
                        type="button"
                        className="btn btn-primary"
                        style={{ padding: "5px 12px", fontSize: 12 }}
                        disabled={!selectedPeerId || isSending}
                        onClick={() => void handleSendSingle(file)}
                      >
                        {isSending ? "Sending..." : "Send"}
                      </button>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </section>
      </div>

      {/* Live Outbound Progress */}
      {activeOutbound.length > 0 ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">
                Sending Now ({activeOutbound.length})
              </h2>
              <p className="card-description">
                Real-time upload progress and integrity verification.
              </p>
            </div>
            <StatusBadge label="Active" tone="purple" />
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
                          fontSize: 13.5,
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
                        To {shortPeerId(tx.peerId)} ·{" "}
                        {formatBytes(tx.bytesTransferred)} /{" "}
                        {formatBytes(tx.fileSize)} ({pct}%)
                      </div>
                    </div>

                    <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                      <StatusBadge
                        label={formatTransferStatusLabel(tx)}
                        tone={outboundStatusTone(tx.status)}
                      />
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "5px 10px", fontSize: 12 }}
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
                    <span>Speed: {formatTransferSpeed(tx.speedBytesPerSec)}</span>
                    <span>ETA: {formatEta(tx.etaSeconds)}</span>
                  </div>
                </div>
              );
            })}
          </div>
        </section>
      ) : null}

      {/* Global P2P Swarm (Honest Future Backend Placeholder) */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Global P2P Swarm (Magnets &amp; Torrents)</h2>
            <p className="card-description">
              Decentralized magnet links, .torrent files, and swarm seeding will
              activate once the BitTorrent engine is integrated.
            </p>
          </div>
          <StatusBadge label="Engine Pending" tone="neutral" />
        </div>

        <div
          style={{
            display: "grid",
            gridTemplateColumns: "repeat(auto-fit, minmax(220px, 1fr))",
            gap: 12,
          }}
        >
          <button
            type="button"
            className="home-action-tile is-unavailable"
            disabled
          >
            <div className="home-action-head">
              <span className="home-action-icon" aria-hidden="true">
                <ExploreIcon />
              </span>
              <span className="home-action-tag">Unavailable</span>
            </div>
            <div>
              <div className="home-action-title">Add Magnet Link</div>
              <div className="home-action-desc">
                Paste magnet URI once swarm engine is enabled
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
              <span className="home-action-tag">Unavailable</span>
            </div>
            <div>
              <div className="home-action-title">Open .torrent File</div>
              <div className="home-action-desc">
                Select a torrent file once swarm engine is enabled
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
              <span className="home-action-tag">Unavailable</span>
            </div>
            <div>
              <div className="home-action-title">Create Torrent</div>
              <div className="home-action-desc">
                Package files for swarm seeding in a future release
              </div>
            </div>
          </button>
        </div>
      </section>

      {/* Recent Outbound Results */}
      {recentOutbound.length > 0 ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Recent Outbound Transfers</h2>
              <p className="card-description">
                Completed, declined, and verified file dispatches.
              </p>
            </div>
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() => onNavigate("downloads")}
            >
              Open Downloads
            </button>
          </div>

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
                      {formatBytes(tx.fileSize)} · To {shortPeerId(tx.peerId)} ·{" "}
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
        </section>
      ) : null}
    </div>
  );
}
