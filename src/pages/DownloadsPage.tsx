import { useMemo, useState } from "react";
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
import {
  formatRejectionSummary,
  formatTransferStatusLabel,
  isTransferVisiblyCompleted,
  summarizeTransferCounts,
} from "../utils/transferUi";

type HistoryFilter = "All" | "Completed" | "Rejected" | "Cancelled" | "Failed";

interface DownloadsPageProps {
  transfersState: TransfersSnapshot | null;
  highlightedTransferId?: string | null;
  transferActionBusy: boolean;
  transferError: string | null;
  onAcceptIncoming: (transferId: string) => Promise<void>;
  onRejectIncoming: (transferId: string) => Promise<void>;
  onCancelTransfer: (transferId: string) => Promise<void>;
  onNavigate: (section: NavSectionId) => void;
}

function statusTone(tx: TransferRecord): "neutral" | "gold" | "purple" {
  if (isTransferVisiblyCompleted(tx)) return "purple";
  switch (tx.status) {
    case "Transferring":
    case "Verifying":
      return "purple";
    case "PendingApproval":
    case "Rejected":
    case "Failed":
    case "Completed":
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
  highlightedTransferId = null,
  transferActionBusy,
  transferError,
  onAcceptIncoming,
  onRejectIncoming,
  onCancelTransfer,
  onNavigate,
}: DownloadsPageProps) {
  const [historyFilter, setHistoryFilter] = useState<HistoryFilter>("All");

  const pendingIncoming = transfersState?.pendingIncoming ?? [];
  const activeTransfers = transfersState?.activeTransfers ?? [];
  const completedTransfers = transfersState?.completedTransfers ?? [];
  const downloadDir = transfersState?.downloadDir ?? "Not configured";
  const dbStatus = transfersState?.historyDbStatus ?? "Initializing...";

  const counts = useMemo(
    () =>
      summarizeTransferCounts({
        pendingIncoming,
        activeTransfers,
        completedTransfers,
      }),
    [pendingIncoming, activeTransfers, completedTransfers],
  );

  const filteredHistory = useMemo(() => {
    if (historyFilter === "All") return completedTransfers;
    return completedTransfers.filter((tx) => {
      if (historyFilter === "Completed") return isTransferVisiblyCompleted(tx);
      return tx.status === historyFilter;
    });
  }, [completedTransfers, historyFilter]);

  return (
    <div className="stack-lg">
      {/* Storage & Real Status Summary */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Verified Transfer Storage &amp; History Ledger</h2>
            <p className="card-description">
              Received files stream into .sspart temps, verify SHA-256 integrity before commit, and never auto-execute or overwrite.
            </p>
          </div>
          <StatusBadge label={`History DB: ${dbStatus}`} tone="purple" />
        </div>

        <div
          style={{
            display: "flex",
            flexWrap: "wrap",
            gap: 8,
            marginBottom: 14,
          }}
        >
          <StatusBadge
            label={`${counts.pending} Pending Consent`}
            tone={counts.pending > 0 ? "gold" : "neutral"}
          />
          <StatusBadge
            label={`${counts.active} Active`}
            tone={counts.active > 0 ? "purple" : "neutral"}
          />
          <StatusBadge
            label={`${counts.completed} Completed`}
            tone={counts.completed > 0 ? "purple" : "neutral"}
          />
          <StatusBadge
            label={`${counts.rejected} Rejected`}
            tone={counts.rejected > 0 ? "gold" : "neutral"}
          />
          <StatusBadge label={`${counts.cancelled} Cancelled`} tone="neutral" />
          <StatusBadge
            label={`${counts.failed} Failed`}
            tone={counts.failed > 0 ? "gold" : "neutral"}
          />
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
              Real-time chunk progress, stream throughput, ETA, and SHA-256 verification status.
            </p>
          </div>
          <StatusBadge
            label={`${activeTransfers.length} Active`}
            tone={activeTransfers.length > 0 ? "purple" : "neutral"}
          />
        </div>

        {activeTransfers.length === 0 ? (
          <p style={{ margin: 0, fontSize: 12.5, color: "var(--text-muted)" }}>
            No transfers are currently streaming or awaiting receiver approval.
          </p>
        ) : (
          <div className="info-list">
            {activeTransfers.map((tx) => {
              const isHighlighted = highlightedTransferId === tx.transferId;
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
                    border: `1px solid ${
                      isHighlighted ? "var(--gold-border)" : "var(--border-subtle)"
                    }`,
                    backgroundColor: isHighlighted
                      ? "var(--gold-wash)"
                      : "var(--bg-elevated)",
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
                      <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                        <StatusBadge
                          label={tx.direction}
                          tone={tx.direction === "Inbound" ? "gold" : "purple"}
                        />
                        {isHighlighted ? (
                          <StatusBadge label="Recent Decision" tone="gold" />
                        ) : null}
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

                    <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                      <StatusBadge
                        label={`SHA-256: ${tx.verificationStatus}`}
                        tone={verificationTone(tx.verificationStatus)}
                      />
                      <StatusBadge
                        label={formatTransferStatusLabel(tx)}
                        tone={statusTone(tx)}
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

      {/* Persisted Transfer History */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Transfer History</h2>
            <p className="card-description">
              Persisted SQLite audit log of completed, rejected, cancelled, and failed transfers.
            </p>
          </div>
          <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
            {(["All", "Completed", "Rejected", "Cancelled", "Failed"] as HistoryFilter[]).map(
              (tab) => {
                const active = historyFilter === tab;
                return (
                  <button
                    key={tab}
                    type="button"
                    className={active ? "btn btn-primary" : "btn btn-secondary"}
                    style={{ padding: "5px 10px", fontSize: 12 }}
                    onClick={() => setHistoryFilter(tab)}
                  >
                    {tab}
                  </button>
                );
              },
            )}
          </div>
        </div>

        {filteredHistory.length === 0 ? (
          <EmptyState
            icon={<DownloadsIcon />}
            title={
              completedTransfers.length === 0
                ? "No Transfer History Yet"
                : `No ${historyFilter} Transfers`
            }
            description={
              completedTransfers.length === 0
                ? "Completed, rejected, cancelled, and SHA-256 verified file transfers between authenticated peers will appear here."
                : `No recorded transfers currently match the ${historyFilter} filter.`
            }
            action={
              completedTransfers.length === 0 ? (
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={() => onNavigate("send")}
                >
                  Send a File
                </button>
              ) : (
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={() => setHistoryFilter("All")}
                >
                  Show All Records
                </button>
              )
            }
          />
        ) : (
          <div className="info-list">
            {filteredHistory.map((tx) => {
              const isHighlighted = highlightedTransferId === tx.transferId;
              const rejectionSummary = formatRejectionSummary(tx);
              return (
                <div
                  key={tx.transferId}
                  style={{
                    padding: "12px 14px",
                    borderRadius: "var(--radius-sm)",
                    border: `1px solid ${
                      isHighlighted ? "var(--gold-border)" : "var(--border-subtle)"
                    }`,
                    backgroundColor: isHighlighted
                      ? "var(--gold-wash)"
                      : "var(--bg-elevated)",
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
                    <div style={{ display: "flex", alignItems: "center", gap: 8, minWidth: 0, flexWrap: "wrap" }}>
                      <StatusBadge
                        label={tx.direction}
                        tone={tx.direction === "Inbound" ? "gold" : "purple"}
                      />
                      {isHighlighted ? (
                        <StatusBadge label="Recent Decision" tone="gold" />
                      ) : null}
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

                    <div style={{ display: "flex", alignItems: "center", gap: 8, flexShrink: 0, flexWrap: "wrap" }}>
                      <StatusBadge
                        label={`SHA-256: ${tx.verificationStatus}`}
                        tone={verificationTone(tx.verificationStatus)}
                      />
                      <StatusBadge
                        label={formatTransferStatusLabel(tx)}
                        tone={statusTone(tx)}
                      />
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

                  {tx.destinationPath && isTransferVisiblyCompleted(tx) ? (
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

                  {rejectionSummary ? (
                    <div style={{ fontSize: 12, color: "var(--gold-main)", fontWeight: 500 }}>
                      {rejectionSummary}
                    </div>
                  ) : tx.errorReason ? (
                    <div style={{ fontSize: 12, color: "var(--gold-main)" }}>
                      {tx.errorReason}
                    </div>
                  ) : null}
                </div>
              );
            })}
          </div>
        )}
      </section>
    </div>
  );
}
