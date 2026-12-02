import { useMemo, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { DownloadsIcon, SearchIcon } from "../components/common/Icons";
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

type DownloadFilter =
  | "All"
  | "Downloading"
  | "Completed"
  | "Seeding"
  | "Paused"
  | "Failed";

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

function verificationLabel(status: TransferRecord["verificationStatus"]): string {
  switch (status) {
    case "Verified":
      return "Verified (SHA-256)";
    case "Failed":
      return "Verification Failed";
    case "Pending":
      return "Verifying...";
    default:
      return "Not Applicable";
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
  const [filter, setFilter] = useState<DownloadFilter>("All");
  const [searchQuery, setSearchQuery] = useState("");

  const pendingIncoming = transfersState?.pendingIncoming ?? [];
  const activeTransfers = transfersState?.activeTransfers ?? [];
  const completedTransfers = transfersState?.completedTransfers ?? [];
  const downloadDir = transfersState?.downloadDir ?? "Default Downloads folder";

  const counts = useMemo(
    () =>
      summarizeTransferCounts({
        pendingIncoming,
        activeTransfers,
        completedTransfers,
      }),
    [pendingIncoming, activeTransfers, completedTransfers],
  );

  const failedCount = counts.failed + counts.rejected + counts.cancelled;
  const normalizedQuery = searchQuery.trim().toLowerCase();

  const matchesSearch = (fileName: string, peerId: string) => {
    if (!normalizedQuery) return true;
    return (
      fileName.toLowerCase().includes(normalizedQuery) ||
      peerId.toLowerCase().includes(normalizedQuery)
    );
  };

  const visiblePending = useMemo(() => {
    if (filter !== "All" && filter !== "Downloading") return [];
    return pendingIncoming.filter((req) =>
      matchesSearch(req.fileName, req.peerId),
    );
  }, [pendingIncoming, filter, normalizedQuery]);

  const visibleActive = useMemo(() => {
    if (filter !== "All" && filter !== "Downloading") return [];
    return activeTransfers.filter((tx) =>
      matchesSearch(tx.fileName, tx.peerId),
    );
  }, [activeTransfers, filter, normalizedQuery]);

  const visibleHistory = useMemo(() => {
    if (filter === "Downloading" || filter === "Seeding" || filter === "Paused") {
      return [];
    }
    return completedTransfers.filter((tx) => {
      if (!matchesSearch(tx.fileName, tx.peerId)) return false;
      if (filter === "Completed") return isTransferVisiblyCompleted(tx);
      if (filter === "Failed") return !isTransferVisiblyCompleted(tx);
      return true;
    });
  }, [completedTransfers, filter, normalizedQuery]);

  const filterTabs: Array<{ id: DownloadFilter; label: string; count: number }> = [
    {
      id: "All",
      label: "All",
      count: pendingIncoming.length + activeTransfers.length + completedTransfers.length,
    },
    {
      id: "Downloading",
      label: "Downloading",
      count: pendingIncoming.length + activeTransfers.length,
    },
    { id: "Completed", label: "Completed", count: counts.completed },
    { id: "Seeding", label: "Seeding", count: 0 },
    { id: "Paused", label: "Paused", count: 0 },
    { id: "Failed", label: "Failed", count: failedCount },
  ];

  const hasAnyVisible =
    visiblePending.length > 0 ||
    visibleActive.length > 0 ||
    visibleHistory.length > 0;

  return (
    <div className="stack-lg">
      {/* Header Summary + Filter Tabs + Search */}
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Download Manager</h2>
            <p className="card-description">
              Saving verified files to{" "}
              <span style={{ color: "var(--text-ivory)", userSelect: "text" }}>
                {downloadDir}
              </span>
            </p>
          </div>
          <button
            type="button"
            className="btn btn-primary"
            onClick={() => onNavigate("explore")}
          >
            Share a File
          </button>
        </div>

        <div
          style={{
            display: "flex",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 12,
          }}
        >
          <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
            {filterTabs.map((tab) => {
              const active = filter === tab.id;
              return (
                <button
                  key={tab.id}
                  type="button"
                  onClick={() => setFilter(tab.id)}
                  className={active ? "btn btn-primary" : "btn btn-secondary"}
                  style={{ padding: "6px 12px", fontSize: 12 }}
                >
                  <span>{tab.label}</span>
                  <span style={{ opacity: 0.78 }}>({tab.count})</span>
                </button>
              );
            })}
          </div>

          <div className="topbar-search-input-box" style={{ width: 250 }}>
            <SearchIcon aria-hidden="true" />
            <input
              type="search"
              className="topbar-search-input"
              aria-label="Filter downloads"
              placeholder="Filter by file or device..."
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
            />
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

      {/* Pending Incoming Transfers */}
      {visiblePending.length > 0 ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">Waiting for Approval</h3>
              <p className="card-description">
                Review and approve incoming files before they are saved.
              </p>
            </div>
            <StatusBadge
              label={`${visiblePending.length} Pending`}
              tone="gold"
            />
          </div>

          <div className="info-list">
            {visiblePending.map((req) => (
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
                  <div
                    style={{
                      fontSize: 13.5,
                      fontWeight: 600,
                      color: "var(--text-ivory)",
                      wordBreak: "break-all",
                    }}
                  >
                    {req.fileName}
                  </div>
                  <div
                    style={{
                      fontSize: 12,
                      color: "var(--text-secondary)",
                      marginTop: 3,
                    }}
                  >
                    {formatBytes(req.fileSize)} · From {shortPeerId(req.peerId)} ·
                    Expires in {req.remainingSeconds}s
                  </div>
                </div>

                <div style={{ display: "flex", gap: 8, flexShrink: 0 }}>
                  <button
                    type="button"
                    className="btn btn-secondary"
                    disabled={transferActionBusy}
                    onClick={() => void onRejectIncoming(req.transferId)}
                  >
                    Reject
                  </button>
                  <button
                    type="button"
                    className="btn btn-primary"
                    disabled={transferActionBusy}
                    onClick={() => void onAcceptIncoming(req.transferId)}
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
      {visibleActive.length > 0 ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">
                Active Transfers ({visibleActive.length})
              </h3>
              <p className="card-description">
                Live progress, speed, and estimated time remaining.
              </p>
            </div>
            <StatusBadge label="In Progress" tone="purple" />
          </div>

          <div className="info-list">
            {visibleActive.map((tx) => {
              const pct =
                tx.fileSize > 0
                  ? Math.min(
                      100,
                      Math.round((tx.bytesTransferred / tx.fileSize) * 100),
                    )
                  : 0;
              const isHighlighted = tx.transferId === highlightedTransferId;
              return (
                <div
                  key={tx.transferId}
                  className="home-transfer-row"
                  style={
                    isHighlighted
                      ? { borderColor: "var(--gold-border)" }
                      : undefined
                  }
                >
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
                          fontSize: 12,
                          color: "var(--text-secondary)",
                        }}
                      >
                        {tx.direction === "Inbound" ? "From" : "To"}{" "}
                        {shortPeerId(tx.peerId)} ·{" "}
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
                        tone={statusTone(tx)}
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

      {/* Completed / History Transfers */}
      {visibleHistory.length > 0 ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">
                Transfer History ({visibleHistory.length})
              </h3>
              <p className="card-description">
                Completed saves, verification status, and declined transfers.
              </p>
            </div>
          </div>

          <div className="info-list">
            {visibleHistory.map((tx) => {
              const rejectionSummary = formatRejectionSummary(tx);
              const isHighlighted = tx.transferId === highlightedTransferId;
              return (
                <div
                  key={tx.transferId}
                  className="info-row"
                  style={
                    isHighlighted
                      ? {
                          padding: "10px 12px",
                          borderRadius: "var(--radius-sm)",
                          backgroundColor: "var(--gold-wash)",
                          border: "1px solid var(--gold-border)",
                        }
                      : undefined
                  }
                >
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
                      {formatBytes(tx.fileSize)} ·{" "}
                      {tx.direction === "Inbound" ? "Received from" : "Sent to"}{" "}
                      {shortPeerId(tx.peerId)} ·{" "}
                      {formatEpochTime(tx.completedAtMs ?? tx.createdAtMs)}
                      {rejectionSummary ? ` · ${rejectionSummary}` : ""}
                      {tx.errorReason && !rejectionSummary
                        ? ` · ${tx.errorReason}`
                        : ""}
                    </div>
                    {tx.destinationPath ? (
                      <div
                        style={{
                          fontSize: 11,
                          color: "var(--text-muted)",
                          marginTop: 2,
                          userSelect: "text",
                          wordBreak: "break-all",
                        }}
                      >
                        Saved to: {tx.destinationPath}
                      </div>
                    ) : null}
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
                      label={verificationLabel(tx.verificationStatus)}
                      tone={verificationTone(tx.verificationStatus)}
                    />
                    <StatusBadge
                      label={formatTransferStatusLabel(tx)}
                      tone={statusTone(tx)}
                    />
                  </div>
                </div>
              );
            })}
          </div>
        </section>
      ) : null}

      {/* Empty States (including honest Seeding / Paused states) */}
      {!hasAnyVisible ? (
        <section className="card">
          <EmptyState
            icon={<DownloadsIcon />}
            title={
              filter === "Seeding"
                ? "Swarm seeding is not yet active"
                : filter === "Paused"
                  ? "Pause & resume is not yet active"
                  : normalizedQuery
                    ? "No transfers match your search"
                    : `No ${filter === "All" ? "" : `${filter.toLowerCase()} `}transfers yet`
            }
            description={
              filter === "Seeding" || filter === "Paused"
                ? "Torrent seeding and pause/resume controls will become available once the BitTorrent swarm backend is implemented."
                : normalizedQuery
                  ? "Try clearing your search filter to view all transfers."
                  : "Send or receive a file from Explore & Share to see live progress and verified downloads here."
            }
            action={
              filter === "All" && !normalizedQuery ? (
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={() => onNavigate("explore")}
                >
                  Open Explore &amp; Share
                </button>
              ) : (
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={() => {
                    setFilter("All");
                    setSearchQuery("");
                  }}
                >
                  Show All Transfers
                </button>
              )
            }
          />
        </section>
      ) : null}
    </div>
  );
}
