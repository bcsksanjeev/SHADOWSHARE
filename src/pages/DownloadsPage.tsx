import { EmptyState } from "../components/common/EmptyState";
import { DownloadsIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { NavSectionId } from "../types/navigation";
import type { TransferRecord, TransfersSnapshot } from "../types/transfer";
import {
  formatBytes,
  formatEpochTime,
  formatEta,
  formatTransferSpeed,
  shortPeerId,
} from "../utils/format";

interface DownloadsPageProps {
  transfersState: TransfersSnapshot | null;
  transferActionBusy: boolean;
  transferError: string | null;
  onAcceptIncoming: (transferId: string) => Promise<void>;
  onRejectIncoming: (transferId: string) => Promise<void>;
  onCancelTransfer: (transferId: string) => Promise<void>;
  onNavigate: (section: NavSectionId) => void;
}

function statusTone(status: TransferRecord["status"]): "neutral" | "gold" | "purple" {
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

function verificationTone(
  status: TransferRecord["verificationStatus"],
): "neutral" | "gold" | "purple" {
  switch (status) {
    case "Verified":
      return "purple";
    case "Failed":
      return "gold";
    default:
      return "neutral";
  }
}

export function DownloadsPage({
  transfersState,
  transferActionBusy,
  transferError,
  onAcceptIncoming,
  onRejectIncoming,
  onCancelTransfer,
  onNavigate,
}: DownloadsPageProps) {
  const pendingIncoming = transfersState?.pendingIncoming ?? [];
  const activeTransfers = transfersState?.activeTransfers ?? [];
  const completedTransfers = transfersState?.completedTransfers ?? [];
  const downloadDir = transfersState?.downloadDir ?? "Not configured";
  const dbStatus = transfersState?.historyDbStatus ?? "Initializing...";

  return (
    <div className="stack-lg">
      {/* Storage & Security Summary */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Verified Transfer Storage &amp; History Ledger</h2>
            <p className="card-description">
              Received files are written cleanly as .sspart temps, SHA-256 verified before final commit, and never auto-executed or overwritten.
            </p>
          </div>
          <StatusBadge label={`History DB: ${dbStatus}`} tone="purple" />
        </div>

        <div className="info-list">
          <div className="info-row">
            <span className="info-key">Downloads Directory</span>
            <span
              className="info-value"
              style={{ userSelect: "text", wordBreak: "break-all", textAlign: "right" }}
            >
              {downloadDir}
            </span>
          </div>
        </div>

        {transferError ? (
          <div
            style={{
              marginTop: 12,
              padding: "10px 12px",
              borderRadius: "var(--radius-sm)",
              border: "1px solid var(--gold-border)",
              backgroundColor: "var(--gold-wash)",
              color: "var(--gold-main)",
              fontSize: 12.5,
            }}
          >
            {transferError}
          </div>
        ) : null}
      </section>

      {/* Pending Incoming Requests */}
      {pendingIncoming.length > 0 ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Pending Incoming Transfer Requests</h2>
              <p className="card-description">
                Explicit approval is required before any disk write begins.
              </p>
            </div>
            <StatusBadge
              label={`${pendingIncoming.length} Awaiting Consent`}
              tone="gold"
            />
          </div>

          <div className="info-list">
            {pendingIncoming.map((req) => (
              <div
                key={req.transferId}
                style={{
                  padding: "12px 14px",
                  borderRadius: "var(--radius-sm)",
                  border: "1px solid var(--gold-border)",
                  backgroundColor: "var(--gold-wash)",
                  display: "flex",
                  alignItems: "center",
                  justifyContent: "space-between",
                  gap: 12,
                }}
              >
                <div style={{ minWidth: 0 }}>
                  <div style={{ fontSize: 13.5, fontWeight: 600, wordBreak: "break-all" }}>
                    {req.fileName}
                  </div>
                  <div
                    style={{
                      fontSize: 12,
                      color: "var(--text-secondary)",
                      marginTop: 3,
                    }}
                  >
                    {formatBytes(req.fileSize)} • {req.fileType} • Expires in {req.remainingSeconds}s
                  </div>
                  <div
                    style={{
                      fontFamily: "var(--font-mono)",
                      fontSize: 11.5,
                      color: "var(--text-muted)",
                      marginTop: 2,
                    }}
                  >
                    From {shortPeerId(req.peerId)} • {req.transferId}
                  </div>
                </div>

                <div style={{ display: "flex", gap: 8, flexShrink: 0 }}>
                  <button
                    type="button"
                    className="btn btn-secondary"
                    disabled={transferActionBusy}
                    onClick={() => onRejectIncoming(req.transferId)}
                  >
                    Reject
                  </button>
                  <button
                    type="button"
                    className="btn btn-primary"
                    disabled={transferActionBusy}
                    onClick={() => onAcceptIncoming(req.transferId)}
                  >
                    Accept
                  </button>
                </div>
              </div>
            ))}
          </div>
        </section>
      ) : null}

      {/* Active Transfers */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Active Transfers</h2>
            <p className="card-description">
              Real-time chunk progress, stream throughput, ETA, and SHA-256 verification.
            </p>
          </div>
          <StatusBadge
            label={`${activeTransfers.length} Active`}
            tone={activeTransfers.length > 0 ? "purple" : "neutral"}
          />
        </div>

        {activeTransfers.length === 0 ? (
          <p style={{ margin: 0, fontSize: 12.5, color: "var(--text-muted)" }}>
            No transfers are currently streaming.
          </p>
        ) : (
          <div className="info-list">
            {activeTransfers.map((tx) => {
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
                      <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                        <StatusBadge
                          label={tx.direction}
                          tone={tx.direction === "Inbound" ? "gold" : "purple"}
                        />
                        <span
                          style={{
                            fontSize: 13.5,
                            fontWeight: 600,
                            wordBreak: "break-all",
                          }}
                        >
                          {tx.fileName}
                        </span>
                      </div>
                      <div
                        style={{
                          fontFamily: "var(--font-mono)",
                          fontSize: 11.5,
                          color: "var(--text-secondary)",
                          marginTop: 4,
                        }}
                      >
                        Peer {shortPeerId(tx.peerId)} • {tx.transferId}
                      </div>
                    </div>

                    <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                      <StatusBadge label={tx.status} tone={statusTone(tx.status)} />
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

      {/* Persisted Transfer History */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Transfer History</h2>
            <p className="card-description">
              Persisted SQLite audit log of completed, rejected, cancelled, and failed transfers.
            </p>
          </div>
          <StatusBadge
            label={`${completedTransfers.length} Recorded`}
            tone="neutral"
          />
        </div>

        {completedTransfers.length === 0 ? (
          <EmptyState
            icon={<DownloadsIcon />}
            title="No Transfer History Yet"
            description="Completed, rejected, cancelled, and SHA-256 verified file transfers between authenticated peers will appear here."
            action={
              <button
                type="button"
                className="btn btn-primary"
                onClick={() => onNavigate("send")}
              >
                Send a File
              </button>
            }
          />
        ) : (
          <div className="info-list">
            {completedTransfers.map((tx) => (
              <div
                key={tx.transferId}
                style={{
                  padding: "12px 14px",
                  borderRadius: "var(--radius-sm)",
                  border: "1px solid var(--border-subtle)",
                  backgroundColor: "var(--bg-elevated)",
                  display: "flex",
                  flexDirection: "column",
                  gap: 6,
                }}
              >
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "space-between",
                    gap: 12,
                  }}
                >
                  <div style={{ display: "flex", alignItems: "center", gap: 8, minWidth: 0 }}>
                    <StatusBadge
                      label={tx.direction}
                      tone={tx.direction === "Inbound" ? "gold" : "purple"}
                    />
                    <span
                      style={{
                        fontSize: 13.5,
                        fontWeight: 600,
                        color: "var(--text-primary)",
                        wordBreak: "break-all",
                      }}
                    >
                      {tx.fileName}
                    </span>
                  </div>

                  <div style={{ display: "flex", alignItems: "center", gap: 8, flexShrink: 0 }}>
                    <StatusBadge
                      label={`SHA-256: ${tx.verificationStatus}`}
                      tone={verificationTone(tx.verificationStatus)}
                    />
                    <StatusBadge label={tx.status} tone={statusTone(tx.status)} />
                  </div>
                </div>

                <div
                  style={{
                    display: "flex",
                    flexWrap: "wrap",
                    gap: 14,
                    fontSize: 12,
                    color: "var(--text-secondary)",
                  }}
                >
                  <span>Size: {formatBytes(tx.fileSize)}</span>
                  <span>Transferred: {formatBytes(tx.bytesTransferred)}</span>
                  <span>
                    Peer:{" "}
                    <code style={{ fontFamily: "var(--font-mono)" }}>
                      {shortPeerId(tx.peerId)}
                    </code>
                  </span>
                  <span>
                    Time: {formatEpochTime(tx.completedAtMs ?? tx.createdAtMs)}
                  </span>
                </div>

                {tx.sha256 ? (
                  <div
                    style={{
                      fontFamily: "var(--font-mono)",
                      fontSize: 11,
                      color: "var(--text-muted)",
                      userSelect: "text",
                      wordBreak: "break-all",
                    }}
                  >
                    SHA-256: {tx.sha256}
                  </div>
                ) : null}

                {tx.destinationPath ? (
                  <div
                    style={{
                      fontFamily: "var(--font-mono)",
                      fontSize: 11,
                      color: "var(--text-secondary)",
                      userSelect: "text",
                      wordBreak: "break-all",
                    }}
                  >
                    Saved: {tx.destinationPath}
                  </div>
                ) : null}

                {tx.errorReason ? (
                  <div style={{ fontSize: 12, color: "var(--gold-main)" }}>
                    {tx.errorReason}
                  </div>
                ) : null}
              </div>
            ))}
          </div>
        )}
      </section>
    </div>
  );
}
