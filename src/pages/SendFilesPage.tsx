import { useEffect, useMemo, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { NetworkIcon, SendIcon } from "../components/common/Icons";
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
import {
  formatRejectionSummary,
  formatTransferStatusLabel,
  isTransferVisiblyCompleted,
} from "../utils/transferUi";

interface SendFilesPageProps {
  nodeStatus: NetworkNodeStatus | null;
  transfersState: TransfersSnapshot | null;
  transferError: string | null;
  onPickFiles: () => Promise<LocalFileInfo[]>;
  onSendFile: (peerId: string, filePath: string) => Promise<void>;
  onCancelTransfer: (transferId: string) => Promise<void>;
  onNavigate: (section: NavSectionId) => void;
}

function outboundStatusTone(status: TransferRecord["status"]): "neutral" | "gold" | "purple" {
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
  transferError,
  onPickFiles,
  onSendFile,
  onCancelTransfer,
  onNavigate,
}: SendFilesPageProps) {
  const connectedPeers = useMemo(
    () => nodeStatus?.connectedPeerDetails ?? [],
    [nodeStatus?.connectedPeerDetails],
  );
  const [selectedPeerId, setSelectedPeerId] = useState<string>("");
  const [stagedFiles, setStagedFiles] = useState<LocalFileInfo[]>([]);
  const [pickingFiles, setPickingFiles] = useState(false);
  const [sendingPaths, setSendingPaths] = useState<Record<string, boolean>>({});
  const [localError, setLocalError] = useState<string | null>(null);

  useEffect(() => {
    if (connectedPeers.length === 0) {
      setSelectedPeerId("");
      return;
    }
    const stillConnected = connectedPeers.some((p) => p.peerId === selectedPeerId);
    if (!stillConnected) {
      setSelectedPeerId(connectedPeers[0].peerId);
    }
  }, [connectedPeers, selectedPeerId]);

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
      setLocalError("Select an authenticated connected peer first.");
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

  const displayedError = localError ?? transferError;
  const nodeRunning = nodeStatus?.state === "Running";

  return (
    <div className="stack-lg">
      <div className="two-col-grid">
        {/* Recipient Peer Selection */}
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Authenticated Recipient Peer</h2>
              <p className="card-description">
                Transfers strictly require an approved Noise + Yamux session.
              </p>
            </div>
            <StatusBadge
              label={`${connectedPeers.length} Connected`}
              tone={connectedPeers.length > 0 ? "purple" : "neutral"}
            />
          </div>

          {!nodeRunning || connectedPeers.length === 0 ? (
            <EmptyState
              icon={<NetworkIcon />}
              title={
                nodeRunning
                  ? "No Approved Connected Peers"
                  : "P2P Node Is Stopped"
              }
              description={
                nodeRunning
                  ? "Connect to a discovered LAN peer and complete mutual approval in Network Explorer before sending files."
                  : "Start the libp2p node and connect to a peer in Network Explorer first."
              }
              action={
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={() => onNavigate("network")}
                >
                  Open Network Explorer
                </button>
              }
            />
          ) : (
            <div className="info-list">
              {connectedPeers.map((peer) => {
                const isSelected = peer.peerId === selectedPeerId;
                return (
                  <button
                    key={peer.peerId}
                    type="button"
                    onClick={() => setSelectedPeerId(peer.peerId)}
                    style={{
                      width: "100%",
                      textAlign: "left",
                      padding: "12px 14px",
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
                      gap: 12,
                    }}
                  >
                    <div style={{ minWidth: 0 }}>
                      <div
                        style={{
                          fontFamily: "var(--font-mono)",
                          fontSize: 12.5,
                          color: isSelected
                            ? "var(--gold-main)"
                            : "var(--text-primary)",
                          wordBreak: "break-all",
                        }}
                      >
                        {peer.peerId}
                      </div>
                      <div
                        style={{
                          fontSize: 11.5,
                          color: "var(--text-secondary)",
                          marginTop: 4,
                        }}
                      >
                        {peer.address}
                      </div>
                    </div>
                    <StatusBadge
                      label={isSelected ? "Selected" : "Connected"}
                      tone={isSelected ? "gold" : "purple"}
                    />
                  </button>
                );
              })}
            </div>
          )}
        </section>

        {/* Native File Picker & Queue */}
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Select Local Files</h2>
              <p className="card-description">
                Streams directly from disk in 64 KB verified chunks (no IPC buffering).
              </p>
            </div>
            <div style={{ display: "flex", gap: 8 }}>
              <button
                type="button"
                className="btn btn-secondary"
                onClick={handleSelectFiles}
                disabled={pickingFiles}
              >
                {pickingFiles ? "Opening Picker..." : "Choose Files"}
              </button>
              {stagedFiles.length > 1 && selectedPeerId ? (
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={handleSendAll}
                  disabled={Object.keys(sendingPaths).length > 0}
                >
                  Send All ({stagedFiles.length})
                </button>
              ) : null}
            </div>
          </div>

          {displayedError ? (
            <div
              style={{
                marginBottom: 14,
                padding: "10px 12px",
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

          {stagedFiles.length === 0 ? (
            <EmptyState
              icon={<SendIcon />}
              title="No Files Staged"
              description="Use Choose Files to pick one or more files from this computer via the native OS dialog."
              action={
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={handleSelectFiles}
                  disabled={pickingFiles}
                >
                  Choose Files
                </button>
              }
            />
          ) : (
            <div className="info-list">
              {stagedFiles.map((file) => {
                const busy = Boolean(sendingPaths[file.path]);
                return (
                  <div
                    key={file.path}
                    style={{
                      padding: "12px 14px",
                      borderRadius: "var(--radius-sm)",
                      border: "1px solid var(--border-subtle)",
                      backgroundColor: "var(--bg-elevated)",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "space-between",
                      gap: 12,
                    }}
                  >
                    <div style={{ minWidth: 0 }}>
                      <div
                        style={{
                          fontSize: 13.5,
                          fontWeight: 600,
                          color: "var(--text-primary)",
                          wordBreak: "break-all",
                        }}
                      >
                        {file.fileName}
                      </div>
                      <div
                        style={{
                          fontSize: 12,
                          color: "var(--text-secondary)",
                          marginTop: 2,
                        }}
                      >
                        {formatBytes(file.fileSize)} • {file.fileType}
                      </div>
                      <div
                        style={{
                          fontFamily: "var(--font-mono)",
                          fontSize: 11,
                          color: "var(--text-muted)",
                          marginTop: 3,
                          wordBreak: "break-all",
                        }}
                      >
                        {file.path}
                      </div>
                    </div>

                    <div style={{ display: "flex", gap: 8, flexShrink: 0 }}>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        onClick={() => handleRemoveStaged(file.path)}
                        disabled={busy}
                      >
                        Remove
                      </button>
                      <button
                        type="button"
                        className="btn btn-primary"
                        onClick={() => handleSendSingle(file)}
                        disabled={!selectedPeerId || busy}
                      >
                        {busy ? "Requesting..." : "Send File"}
                      </button>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </section>
      </div>

      {/* Active Outbound Transfers */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Active Outbound Transfers</h2>
            <p className="card-description">
              Live Yamux stream progress, throughput, SHA-256 computation, and receiver consent status.
            </p>
          </div>
          <StatusBadge
            label={`${activeOutbound.length} Active`}
            tone={activeOutbound.length > 0 ? "purple" : "neutral"}
          />
        </div>

        {activeOutbound.length === 0 ? (
          <p style={{ margin: 0, fontSize: 12.5, color: "var(--text-muted)" }}>
            No outbound file transfers currently awaiting approval or streaming.
          </p>
        ) : (
          <div className="info-list">
            {activeOutbound.map((tx) => {
              const pct =
                tx.fileSize > 0
                  ? Math.min(100, Math.round((tx.bytesTransferred / tx.fileSize) * 100))
                  : 100;
              return (
                <div
                  key={tx.transferId}
                  style={{
                    padding: "12px 14px",
                    borderRadius: "var(--radius-sm)",
                    border: "1px solid var(--border-subtle)",
                    backgroundColor: "var(--bg-elevated)",
                  }}
                >
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "space-between",
                      gap: 12,
                      marginBottom: 8,
                    }}
                  >
                    <div style={{ minWidth: 0 }}>
                      <div
                        style={{
                          fontSize: 13.5,
                          fontWeight: 600,
                          color: "var(--text-primary)",
                          wordBreak: "break-all",
                        }}
                      >
                        {tx.fileName}
                      </div>
                      <div
                        style={{
                          fontSize: 11.5,
                          color: "var(--text-secondary)",
                          fontFamily: "var(--font-mono)",
                          marginTop: 2,
                        }}
                      >
                        To {shortPeerId(tx.peerId)} • {tx.transferId}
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
                        onClick={() => onCancelTransfer(tx.transferId)}
                      >
                        Cancel
                      </button>
                    </div>
                  </div>

                  <div
                    style={{
                      height: 6,
                      borderRadius: 999,
                      backgroundColor: "var(--bg-base)",
                      overflow: "hidden",
                      marginBottom: 6,
                    }}
                  >
                    <div
                      style={{
                        width: `${pct}%`,
                        height: "100%",
                        background:
                          "linear-gradient(90deg, var(--purple-main), var(--gold-main))",
                        transition: "width 180ms ease",
                      }}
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
                      {formatBytes(tx.bytesTransferred)} / {formatBytes(tx.fileSize)} ({pct}%)
                    </span>
                    <span>
                      {formatTransferSpeed(tx.speedBytesPerSec)} • ETA {formatEta(tx.etaSeconds)}
                    </span>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </section>

      {/* Recent Outbound History */}
      {recentOutbound.length > 0 ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Recent Outbound Results</h2>
              <p className="card-description">
                Completed, rejected, cancelled, and verified outgoing transfers.
              </p>
            </div>
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() => onNavigate("downloads")}
            >
              View Full Transfer History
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
                    <div style={{ fontSize: 13, fontWeight: 500, wordBreak: "break-all" }}>
                      {tx.fileName}
                    </div>
                    <div
                      style={{
                        fontSize: 11.5,
                        color: "var(--text-muted)",
                        fontFamily: "var(--font-mono)",
                      }}
                    >
                      To {shortPeerId(tx.peerId)} • {formatBytes(tx.fileSize)} •{" "}
                      {formatEpochTime(tx.completedAtMs ?? tx.createdAtMs)}
                    </div>
                    {rejectionSummary ? (
                      <div style={{ fontSize: 11.5, color: "var(--gold-main)", marginTop: 2 }}>
                        {rejectionSummary}
                      </div>
                    ) : tx.errorReason ? (
                      <div style={{ fontSize: 11.5, color: "var(--gold-main)", marginTop: 2 }}>
                        {tx.errorReason}
                      </div>
                    ) : null}
                  </div>
                  <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                    <StatusBadge
                      label={`SHA-256: ${tx.verificationStatus}`}
                      tone={tx.verificationStatus === "Verified" ? "purple" : "neutral"}
                    />
                    <StatusBadge label={formatTransferStatusLabel(tx)} tone={badgeTone} />
                  </div>
                </div>
              );
            })}
          </div>
        </section>
      ) : null}
    </div>
  );
}
