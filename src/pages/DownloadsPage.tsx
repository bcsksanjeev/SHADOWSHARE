import { useEffect, useMemo, useState } from "react";
import { EmptyState } from "../components/common/EmptyState";
import { DownloadsIcon, SearchIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import {
  GlobalDownloadCard,
  type SpeedSample,
} from "../components/downloads/GlobalDownloadCard";
import { GlobalPeerExplorerModal } from "../components/downloads/GlobalPeerExplorerModal";
import {
  checkTorrentConnectivity,
  pauseAllTorrentSeeding,
  resumeAllTorrentSeeding,
  setTorrentUploadLimit,
  setTorrentUtpEnabled,
} from "../services/torrentService";
import type { HistoryCleanupScope } from "../services/transferService";
import type { NavSectionId } from "../types/navigation";
import type {
  NatConnectivityDiagnostics,
  TorrentEngineSnapshot,
} from "../types/torrent";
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
  | "Sharing"
  | "Paused"
  | "Failed";

interface DownloadsPageProps {
  transfersState: TransfersSnapshot | null;
  torrentsState: TorrentEngineSnapshot | null;
  highlightedTransferId?: string | null;
  transferActionBusy: boolean;
  torrentActionBusy: boolean;
  transferError: string | null;
  torrentError: string | null;
  onAcceptIncoming: (transferId: string) => Promise<void>;
  onRejectIncoming: (transferId: string) => Promise<void>;
  onCancelTransfer: (transferId: string) => Promise<void>;
  onPauseTorrent: (id: number) => Promise<void>;
  onResumeTorrent: (id: number) => Promise<void>;
  onRemoveTorrent: (id: number, deleteFiles: boolean) => Promise<void>;
  onSetTorrentSeeding: (enabled: boolean) => Promise<void>;
  onClearHistory: (
    scope: HistoryCleanupScope,
    cutoffMs?: number | null,
  ) => Promise<void>;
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
      return "File Verified (SHA-256)";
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

function computeCutoffMs(scope: HistoryCleanupScope): number | null {
  const now = new Date();
  switch (scope) {
    case "today": {
      const startOfToday = new Date(
        now.getFullYear(),
        now.getMonth(),
        now.getDate(),
      );
      return startOfToday.getTime();
    }
    case "last7Days":
      return Date.now() - 7 * 86_400_000;
    case "last30Days":
      return Date.now() - 30 * 86_400_000;
    case "all":
      return null;
  }
}

function scopeDisplayTitle(scope: HistoryCleanupScope): string {
  switch (scope) {
    case "today":
      return "Clear Today's History";
    case "last7Days":
      return "Clear Last 7 Days";
    case "last30Days":
      return "Clear Last 30 Days";
    case "all":
      return "Clear All History";
  }
}

export function DownloadsPage({
  transfersState,
  torrentsState,
  highlightedTransferId = null,
  transferActionBusy,
  torrentActionBusy,
  transferError,
  torrentError,
  onAcceptIncoming,
  onRejectIncoming,
  onCancelTransfer,
  onPauseTorrent,
  onResumeTorrent,
  onRemoveTorrent,
  onSetTorrentSeeding,
  onClearHistory,
  onNavigate,
}: DownloadsPageProps) {
  const [filter, setFilter] = useState<DownloadFilter>("All");
  const [searchQuery, setSearchQuery] = useState("");
  const [showHistoryMenu, setShowHistoryMenu] = useState(false);
  const [pendingClearScope, setPendingClearScope] =
    useState<HistoryCleanupScope | null>(null);
  const [clearAllConfirmed, setClearAllConfirmed] = useState(false);
  const [expandedTorrentIds, setExpandedTorrentIds] = useState<
    Record<string, boolean>
  >({});
  const [showPeerExplorer, setShowPeerExplorer] = useState(false);
  const [peerExplorerTorrentId, setPeerExplorerTorrentId] = useState<
    number | null
  >(null);
  const [sharingControlBusy, setSharingControlBusy] = useState(false);
  const [sharingControlError, setSharingControlError] = useState<string | null>(
    null,
  );
  const [showNatDiagnostics, setShowNatDiagnostics] = useState(false);
  const [natCheckBusy, setNatCheckBusy] = useState(false);
  const [natOverride, setNatOverride] =
    useState<NatConnectivityDiagnostics | null>(null);
  const [speedHistoryByKey, setSpeedHistoryByKey] = useState<
    Record<string, SpeedSample[]>
  >({});

  const pendingIncoming = transfersState?.pendingIncoming ?? [];
  const activeTransfers = transfersState?.activeTransfers ?? [];
  const completedTransfers = transfersState?.completedTransfers ?? [];
  const allTorrents = torrentsState?.torrents ?? [];
  const seedingEnabled = Boolean(torrentsState?.seedingEnabled);
  const downloadDir = transfersState?.downloadDir ?? "Default Downloads folder";

  // Keep live speed history recording continuously even while cards are collapsed
  useEffect(() => {
    if (allTorrents.length === 0) return;
    setSpeedHistoryByKey((prev) => {
      const next: Record<string, SpeedSample[]> = {};
      for (const t of allTorrents) {
        const key = `${t.id}-${t.infoHash}`;
        const existing = prev[key] ?? [];
        const updated = [
          ...existing,
          { downBps: t.downloadSpeedBps, upBps: t.uploadSpeedBps },
        ].slice(-36);
        next[key] = updated;
      }
      return next;
    });
  }, [allTorrents]);

  const toggleTorrentExpanded = (key: string) => {
    setExpandedTorrentIds((prev) => ({
      ...prev,
      [key]: !prev[key],
    }));
  };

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

  const matchesSearch = (fileName: string, identifier: string) => {
    if (!normalizedQuery) return true;
    return (
      fileName.toLowerCase().includes(normalizedQuery) ||
      identifier.toLowerCase().includes(normalizedQuery)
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
    if (filter === "Downloading" || filter === "Sharing" || filter === "Paused") {
      return [];
    }
    return completedTransfers.filter((tx) => {
      if (!matchesSearch(tx.fileName, tx.peerId)) return false;
      if (filter === "Completed") return isTransferVisiblyCompleted(tx);
      if (filter === "Failed") return !isTransferVisiblyCompleted(tx);
      return true;
    });
  }, [completedTransfers, filter, normalizedQuery]);

  const visibleTorrents = useMemo(() => {
    return allTorrents.filter((t) => {
      if (!matchesSearch(t.name, t.outputFolder)) return false;
      switch (filter) {
        case "Downloading":
          return (
            t.status === "Initializing" ||
            t.status === "ResolvingMetadata" ||
            t.status === "FindingPeers" ||
            t.status === "ConnectingToPeers" ||
            t.status === "Downloading" ||
            t.status === "WaitingForAvailablePieces" ||
            t.status === "NoSeedersFound" ||
            t.status === "Stalled" ||
            t.status === "Verifying"
          );
        case "Completed":
          return (
            t.status === "Completed" ||
            t.status === "ReadyToShare" ||
            t.isSeeding
          );
        case "Sharing":
          return t.isSeeding || t.status === "ReadyToShare";
        case "Paused":
          return t.status === "Paused";
        case "Failed":
          return t.status === "Error";
        default:
          return true;
      }
    });
  }, [allTorrents, filter, normalizedQuery]);

  const torrentDownloadingCount = allTorrents.filter(
    (t) =>
      t.status === "Initializing" ||
      t.status === "ResolvingMetadata" ||
      t.status === "FindingPeers" ||
      t.status === "ConnectingToPeers" ||
      t.status === "Downloading" ||
      t.status === "WaitingForAvailablePieces" ||
      t.status === "NoSeedersFound" ||
      t.status === "Stalled" ||
      t.status === "Verifying",
  ).length;
  const torrentCompletedCount = allTorrents.filter(
    (t) =>
      t.status === "Completed" || t.status === "ReadyToShare" || t.isSeeding,
  ).length;
  const torrentSharingCount = allTorrents.filter(
    (t) => t.isSeeding || t.status === "ReadyToShare",
  ).length;
  const torrentPausedCount = allTorrents.filter(
    (t) => t.status === "Paused",
  ).length;
  const torrentFailedCount = allTorrents.filter(
    (t) => t.status === "Error",
  ).length;

  // Real 7-day download activity computed strictly from historical records
  const activity7Days = useMemo(() => {
    const now = new Date();
    const days: Array<{
      key: string;
      label: string;
      startMs: number;
      endMs: number;
      completed: number;
      failed: number;
    }> = [];

    for (let offset = 6; offset >= 0; offset--) {
      const d = new Date(
        now.getFullYear(),
        now.getMonth(),
        now.getDate() - offset,
      );
      const startMs = d.getTime();
      const endMs = startMs + 86_400_000;
      const label = d.toLocaleDateString(undefined, { weekday: "short" });
      days.push({
        key: `${d.getFullYear()}-${d.getMonth()}-${d.getDate()}`,
        label,
        startMs,
        endMs,
        completed: 0,
        failed: 0,
      });
    }

    const windowStart = days[0].startMs;
    let totalCount = 0;
    let totalCompleted = 0;
    let totalFailed = 0;
    let totalDownloadedBytes = 0;

    for (const tx of completedTransfers) {
      const ts = tx.completedAtMs ?? tx.createdAtMs;
      if (ts < windowStart) continue;
      const bucket = days.find((day) => ts >= day.startMs && ts < day.endMs);
      if (!bucket) continue;

      totalCount += 1;
      if (isTransferVisiblyCompleted(tx)) {
        bucket.completed += 1;
        totalCompleted += 1;
        if (tx.direction === "Inbound") {
          totalDownloadedBytes += tx.fileSize;
        }
      } else {
        bucket.failed += 1;
        totalFailed += 1;
      }
    }

    const maxPerDay = Math.max(
      1,
      ...days.map((d) => d.completed + d.failed),
    );

    return {
      days,
      maxPerDay,
      totalCount,
      totalCompleted,
      totalFailed,
      totalDownloadedBytes,
    };
  }, [completedTransfers]);

  const pendingClearCutoff = useMemo(
    () => (pendingClearScope ? computeCutoffMs(pendingClearScope) : null),
    [pendingClearScope],
  );

  const pendingClearCount = useMemo(() => {
    if (!pendingClearScope) return 0;
    if (pendingClearCutoff === null) return completedTransfers.length;
    return completedTransfers.filter(
      (tx) => (tx.completedAtMs ?? tx.createdAtMs) >= pendingClearCutoff,
    ).length;
  }, [completedTransfers, pendingClearScope, pendingClearCutoff]);

  const handleOpenClearConfirm = (scope: HistoryCleanupScope) => {
    setShowHistoryMenu(false);
    setClearAllConfirmed(false);
    setPendingClearScope(scope);
  };

  const handleConfirmClearHistory = async () => {
    if (!pendingClearScope) return;
    if (pendingClearScope === "all" && !clearAllConfirmed) return;
    try {
      await onClearHistory(pendingClearScope, pendingClearCutoff);
      setPendingClearScope(null);
    } catch {
      // Error surfaced via transferError
    }
  };

  const filterTabs: Array<{ id: DownloadFilter; label: string; count: number }> = [
    {
      id: "All",
      label: "All",
      count:
        pendingIncoming.length +
        activeTransfers.length +
        completedTransfers.length +
        allTorrents.length,
    },
    {
      id: "Downloading",
      label: "Downloading",
      count:
        pendingIncoming.length +
        activeTransfers.length +
        torrentDownloadingCount,
    },
    {
      id: "Completed",
      label: "Completed",
      count: counts.completed + torrentCompletedCount,
    },
    { id: "Sharing", label: "Sharing", count: torrentSharingCount },
    { id: "Paused", label: "Paused", count: torrentPausedCount },
    { id: "Failed", label: "Failed", count: failedCount + torrentFailedCount },
  ];

  const hasAnyVisible =
    visibleTorrents.length > 0 ||
    visiblePending.length > 0 ||
    visibleActive.length > 0 ||
    visibleHistory.length > 0;

  const combinedError =
    transferError ?? torrentError ?? torrentsState?.sessionError ?? null;

  return (
    <div className="stack-lg">
      {/* Header Summary + Manage History + Filter Tabs + Search */}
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
          <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
            <button
              type="button"
              className="btn btn-secondary"
              style={{ fontSize: 12 }}
              disabled={torrentActionBusy}
              onClick={() => void onSetTorrentSeeding(!seedingEnabled)}
              title="Control whether completed downloads may be shared automatically"
            >
              Auto-Sharing: {seedingEnabled ? "Allowed" : "Paused on Finish"}
            </button>

            <div style={{ position: "relative" }}>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ fontSize: 12 }}
                disabled={transferActionBusy || completedTransfers.length === 0}
                onClick={() => setShowHistoryMenu((prev) => !prev)}
              >
                Manage History ▾
              </button>

              {showHistoryMenu ? (
                <div
                  className="topbar-search-dropdown"
                  style={{ width: 220, right: 0 }}
                  role="menu"
                >
                  <button
                    type="button"
                    className="topbar-search-result"
                    onClick={() => handleOpenClearConfirm("today")}
                  >
                    <span style={{ fontSize: 12.5 }}>Clear Today&apos;s History</span>
                  </button>
                  <button
                    type="button"
                    className="topbar-search-result"
                    onClick={() => handleOpenClearConfirm("last7Days")}
                  >
                    <span style={{ fontSize: 12.5 }}>Clear Last 7 Days</span>
                  </button>
                  <button
                    type="button"
                    className="topbar-search-result"
                    onClick={() => handleOpenClearConfirm("last30Days")}
                  >
                    <span style={{ fontSize: 12.5 }}>Clear Last 30 Days</span>
                  </button>
                  <button
                    type="button"
                    className="topbar-search-result"
                    style={{ color: "var(--gold-main)" }}
                    onClick={() => handleOpenClearConfirm("all")}
                  >
                    <span style={{ fontSize: 12.5, fontWeight: 600 }}>
                      Clear All History
                    </span>
                  </button>
                </div>
              ) : null}
            </div>

            <button
              type="button"
              className="btn btn-primary"
              onClick={() => onNavigate("explore")}
            >
              Share / Add Download
            </button>
          </div>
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

        {combinedError ? (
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
            {combinedError}
          </div>
        ) : null}
      </section>

      {/* Download Activity Visualization (Last 7 Days) */}
      <section className="card" aria-label="Download activity last 7 days">
        <div className="card-header">
          <div>
            <h3 className="card-title">Download Activity (Last 7 Days)</h3>
            <p className="card-description">
              Summary of completed and failed transfers recorded on this device.
            </p>
          </div>
          <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
            <StatusBadge
              label={`${activity7Days.totalCompleted} Completed`}
              tone="purple"
            />
            <StatusBadge
              label={`${activity7Days.totalFailed} Failed`}
              tone={activity7Days.totalFailed > 0 ? "gold" : "neutral"}
            />
          </div>
        </div>

        {activity7Days.totalCount === 0 ? (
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
            No download history recorded in the last 7 days.
          </div>
        ) : (
          <div
            style={{
              display: "grid",
              gridTemplateColumns: "minmax(0, 1.5fr) minmax(240px, 1fr)",
              gap: 18,
              alignItems: "center",
            }}
          >
            {/* 7-Day Bar Chart */}
            <div
              style={{
                display: "grid",
                gridTemplateColumns: "repeat(7, minmax(0, 1fr))",
                gap: 10,
                alignItems: "end",
                height: 112,
                padding: "12px 14px 8px",
                borderRadius: "var(--radius-sm)",
                backgroundColor: "rgba(14, 14, 21, 0.72)",
                border: "1px solid var(--border-subtle)",
              }}
            >
              {activity7Days.days.map((day) => {
                const total = day.completed + day.failed;
                const heightPct =
                  total === 0
                    ? 6
                    : Math.max(
                        16,
                        Math.round((total / activity7Days.maxPerDay) * 100),
                      );
                const compShare =
                  total > 0 ? Math.round((day.completed / total) * 100) : 0;
                return (
                  <div
                    key={day.key}
                    title={`${day.label}: ${day.completed} completed, ${day.failed} failed`}
                    style={{
                      display: "flex",
                      flexDirection: "column",
                      alignItems: "center",
                      gap: 6,
                      height: "100%",
                      justifyContent: "flex-end",
                    }}
                  >
                    <div
                      style={{
                        width: "100%",
                        maxWidth: 26,
                        height: `${heightPct}%`,
                        borderRadius: 6,
                        overflow: "hidden",
                        display: "flex",
                        flexDirection: "column",
                        backgroundColor:
                          total === 0
                            ? "rgba(198, 204, 218, 0.08)"
                            : "var(--gold-main)",
                        border:
                          total > 0
                            ? "1px solid var(--purple-border)"
                            : "1px solid transparent",
                      }}
                    >
                      {total > 0 ? (
                        <div
                          style={{
                            width: "100%",
                            height: `${compShare}%`,
                            backgroundColor: "var(--purple-soft)",
                          }}
                        />
                      ) : null}
                    </div>
                    <span style={{ fontSize: 10.5, color: "var(--text-muted)" }}>
                      {day.label}
                    </span>
                  </div>
                );
              })}
            </div>

            {/* 7-Day Real Metrics */}
            <div className="info-list">
              <div className="info-row">
                <span className="info-key">Downloads (7 Days)</span>
                <span className="info-value">{activity7Days.totalCount}</span>
              </div>
              <div className="info-row">
                <span className="info-key">Completed</span>
                <span
                  className="info-value"
                  style={{ color: "var(--purple-soft)" }}
                >
                  {activity7Days.totalCompleted}
                </span>
              </div>
              <div className="info-row">
                <span className="info-key">Failed / Declined</span>
                <span
                  className="info-value"
                  style={{ color: "var(--gold-main)" }}
                >
                  {activity7Days.totalFailed}
                </span>
              </div>
              <div className="info-row">
                <span className="info-key">Total Downloaded</span>
                <span
                  className="info-value"
                  style={{ color: "var(--text-ivory)" }}
                >
                  {formatBytes(activity7Days.totalDownloadedBytes)}
                </span>
              </div>
            </div>
          </div>
        )}
      </section>

      {/* Real Global Downloads */}
      {visibleTorrents.length > 0 ? (
        <section className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">
                Global Downloads ({visibleTorrents.length})
              </h3>
              <p className="card-description">
                Downloads from multiple peers with automatic file verification.
                {torrentsState?.uploadLimitBps
                  ? ` Upload limit: ${formatTransferSpeed(torrentsState.uploadLimitBps)}.`
                  : ""}
              </p>
            </div>
            <div style={{ display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap" }}>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ padding: "6px 12px", fontSize: 12 }}
                onClick={() => {
                  setPeerExplorerTorrentId(visibleTorrents[0]?.id ?? null);
                  setShowPeerExplorer(true);
                }}
              >
                Global Peer Explorer
              </button>
              <StatusBadge
                label={
                  torrentsState?.seedingEnabled
                    ? "Auto-Sharing On"
                    : "Auto-Sharing Off"
                }
                tone={torrentsState?.seedingEnabled ? "purple" : "neutral"}
              />
            </div>
          </div>

          <div className="info-list">
            {visibleTorrents.map((t) => {
              const cardKey = `${t.id}-${t.infoHash}`;
              return (
                <GlobalDownloadCard
                  key={`bt-${cardKey}`}
                  torrent={t}
                  expanded={Boolean(expandedTorrentIds[cardKey])}
                  busy={torrentActionBusy}
                  speedHistory={speedHistoryByKey[cardKey] ?? []}
                  onToggleExpand={() => toggleTorrentExpanded(cardKey)}
                  onPause={(id) => void onPauseTorrent(id)}
                  onResume={(id) => void onResumeTorrent(id)}
                  onRemove={(id, del) => void onRemoveTorrent(id, del)}
                />
              );
            })}
          </div>
        </section>
      ) : null}

      {/* Consumer-Friendly Sharing Controls */}
      <section className="card">
        <div className="card-header">
          <div>
            <h3 className="card-title">Sharing Settings</h3>
            <p className="card-description">
              Control whether completed Global P2P downloads share pieces with
              peers and set an upload speed limit.
            </p>
          </div>
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            <button
              type="button"
              className="btn btn-secondary"
              style={{ padding: "6px 12px", fontSize: 12 }}
              onClick={() => {
                setPeerExplorerTorrentId(allTorrents[0]?.id ?? null);
                setShowPeerExplorer(true);
              }}
            >
              Global Peer Explorer
            </button>
          </div>
        </div>

        {sharingControlError ? (
          <div
            style={{
              marginBottom: 12,
              padding: "8px 12px",
              borderRadius: "var(--radius-sm)",
              border: "1px solid var(--gold-border)",
              background: "rgba(212, 168, 83, 0.08)",
              color: "var(--gold-main)",
              fontSize: 12,
            }}
          >
            {sharingControlError}
          </div>
        ) : null}

        <div className="dl-details-grid">
          <div className="dl-detail-metric">
            <div className="dl-detail-label">Auto-Sharing Completed Files</div>
            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "space-between",
                gap: 10,
                marginTop: 6,
              }}
            >
              <span style={{ fontSize: 12.5, color: "var(--text-ivory)" }}>
                {torrentsState?.seedingEnabled
                  ? "Enabled (with consent)"
                  : "Off by default"}
              </span>
              <button
                type="button"
                className={
                  torrentsState?.seedingEnabled
                    ? "btn btn-primary"
                    : "btn btn-secondary"
                }
                style={{ padding: "5px 11px", fontSize: 12 }}
                disabled={torrentActionBusy || sharingControlBusy}
                onClick={() =>
                  void onSetTorrentSeeding(!torrentsState?.seedingEnabled)
                }
              >
                {torrentsState?.seedingEnabled ? "Turn Off" : "Turn On"}
              </button>
            </div>
          </div>

          <div className="dl-detail-metric">
            <label
              htmlFor="sharing-upload-limit"
              className="dl-detail-label"
              style={{ display: "block" }}
            >
              Maximum Upload Speed
            </label>
            <select
              id="sharing-upload-limit"
              className="form-input"
              style={{ marginTop: 6, padding: "5px 8px", fontSize: 12 }}
              disabled={sharingControlBusy}
              value={
                torrentsState?.uploadLimitBps
                  ? String(torrentsState.uploadLimitBps)
                  : "0"
              }
              onChange={(e) => {
                const raw = Number(e.target.value);
                setSharingControlError(null);
                setSharingControlBusy(true);
                void setTorrentUploadLimit(raw > 0 ? raw : null)
                  .catch((err) => {
                    setSharingControlError(
                      err instanceof Error ? err.message : String(err),
                    );
                  })
                  .finally(() => setSharingControlBusy(false));
              }}
            >
              <option value="0">Unlimited</option>
              <option value={String(256 * 1024)}>256 KB/s</option>
              <option value={String(512 * 1024)}>512 KB/s</option>
              <option value={String(1024 * 1024)}>1 MB/s</option>
              <option value={String(2 * 1024 * 1024)}>2 MB/s</option>
              <option value={String(5 * 1024 * 1024)}>5 MB/s</option>
              <option value={String(10 * 1024 * 1024)}>10 MB/s</option>
            </select>
          </div>

          <div className="dl-detail-metric">
            <div className="dl-detail-label">Swarm Sharing Controls</div>
            <div
              style={{
                display: "flex",
                flexWrap: "wrap",
                gap: 8,
                marginTop: 6,
              }}
            >
              <button
                type="button"
                className="btn btn-secondary"
                style={{ padding: "5px 10px", fontSize: 12 }}
                disabled={sharingControlBusy || torrentSharingCount === 0}
                onClick={() => {
                  setSharingControlError(null);
                  setSharingControlBusy(true);
                  void pauseAllTorrentSeeding()
                    .catch((err) => {
                      setSharingControlError(
                        err instanceof Error ? err.message : String(err),
                      );
                    })
                    .finally(() => setSharingControlBusy(false));
                }}
              >
                Pause All Sharing
              </button>
              <button
                type="button"
                className="btn btn-primary"
                style={{ padding: "5px 10px", fontSize: 12 }}
                disabled={sharingControlBusy || torrentCompletedCount === 0}
                onClick={() => {
                  setSharingControlError(null);
                  setSharingControlBusy(true);
                  void resumeAllTorrentSeeding()
                    .catch((err) => {
                      setSharingControlError(
                        err instanceof Error ? err.message : String(err),
                      );
                    })
                    .finally(() => setSharingControlBusy(false));
                }}
              >
                Resume Sharing
              </button>
            </div>
          </div>
        </div>

        {/* Network & NAT Diagnostics (under Advanced Details toggle) */}
        <div
          style={{
            marginTop: 12,
            paddingTop: 10,
            borderTop: "1px solid var(--border-subtle)",
            display: "flex",
            flexDirection: "column",
            gap: 10,
          }}
        >
          <div
            style={{
              display: "flex",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 10,
              flexWrap: "wrap",
            }}
          >
            <button
              type="button"
              className="home-link-btn"
              style={{ fontSize: 12 }}
              aria-expanded={showNatDiagnostics}
              onClick={() => setShowNatDiagnostics((prev) => !prev)}
            >
              {showNatDiagnostics
                ? "Hide Network & NAT Diagnostics ↑"
                : "Network & NAT Diagnostics ↓"}
            </button>
            {showNatDiagnostics ? (
              <button
                type="button"
                className="btn btn-secondary"
                style={{ padding: "5px 10px", fontSize: 12 }}
                disabled={natCheckBusy}
                onClick={() => {
                  setNatCheckBusy(true);
                  setSharingControlError(null);
                  void checkTorrentConnectivity()
                    .then((diag) => setNatOverride(diag))
                    .catch((err) => {
                      setSharingControlError(
                        err instanceof Error ? err.message : String(err),
                      );
                    })
                    .finally(() => setNatCheckBusy(false));
                }}
              >
                {natCheckBusy ? "Checking..." : "Check Connectivity"}
              </button>
            ) : null}
          </div>

          {showNatDiagnostics ? (
            (() => {
              const nat = natOverride ?? torrentsState?.natDiagnostics;
              const statusList = nat?.statuses ?? [];
              return (
                <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                  <div
                    style={{
                      display: "flex",
                      flexWrap: "wrap",
                      alignItems: "center",
                      gap: 6,
                    }}
                  >
                    <StatusBadge
                      label={nat?.overallStatus ?? "Checking network"}
                      tone={
                        nat?.overallStatus ===
                          "Direct inbound connection available" ||
                        nat?.overallStatus === "IPv6 direct connection available"
                          ? "purple"
                          : nat?.cgnatSuspected || nat?.restrictedNatDetected
                            ? "gold"
                            : "neutral"
                      }
                    />
                    {statusList
                      .filter((s) => s !== nat?.overallStatus)
                      .map((statusLabel) => (
                        <StatusBadge
                          key={statusLabel}
                          label={statusLabel}
                          tone={
                            statusLabel === "CGNAT suspected" ||
                            statusLabel === "Restricted NAT detected" ||
                            statusLabel === "Direct connection unavailable"
                              ? "gold"
                              : "neutral"
                          }
                        />
                      ))}
                  </div>

                  <div className="dl-details-grid">
                    <div className="dl-detail-metric">
                      <div className="dl-detail-label">TCP Direct Status</div>
                      <div className="dl-detail-value">
                        {nat?.tcpStatus ?? "NAT status unknown"}
                      </div>
                    </div>
                    <div className="dl-detail-metric">
                      <div className="dl-detail-label">UDP (uTP) Status</div>
                      <div className="dl-detail-value">
                        {nat?.udpStatus ?? "NAT status unknown"}
                      </div>
                    </div>
                    <div className="dl-detail-metric">
                      <div className="dl-detail-label">
                        Automatic Port Mapping
                      </div>
                      <div className="dl-detail-value">
                        {nat?.portMappingStatus ?? "Port mapping unknown"}
                      </div>
                    </div>
                    <div className="dl-detail-metric">
                      <div className="dl-detail-label">NAT / CGNAT Check</div>
                      <div className="dl-detail-value">
                        {nat?.cgnatSuspected
                          ? "CGNAT suspected"
                          : nat?.restrictedNatDetected
                            ? "Restricted NAT detected"
                            : "No CGNAT detected"}
                      </div>
                    </div>
                    <div className="dl-detail-metric">
                      <div className="dl-detail-label">IPv6 Direct</div>
                      <div className="dl-detail-value">
                        {nat?.ipv6Available
                          ? `Available (${nat.ipv6GlobalAddress ?? "Global"})`
                          : "Unavailable"}
                      </div>
                    </div>
                    <div className="dl-detail-metric">
                      <div className="dl-detail-label">External IPv4</div>
                      <div className="dl-detail-value">
                        {nat?.externalIp ?? "Unknown"}
                      </div>
                    </div>
                    <div className="dl-detail-metric">
                      <div className="dl-detail-label">Listening Ports</div>
                      <div className="dl-detail-value">
                        TCP: {nat?.tcpListenPort ?? "—"} · UDP (uTP):{" "}
                        {torrentsState?.utpEnabled
                          ? (nat?.udpListenPort ?? "—")
                          : "Disabled"}
                      </div>
                    </div>
                    <div className="dl-detail-metric">
                      <div className="dl-detail-label">DHT Status</div>
                      <div className="dl-detail-value">
                        {nat?.dhtStatus ?? "Inactive"}
                      </div>
                    </div>
                  </div>

                  <label
                    style={{
                      display: "flex",
                      alignItems: "center",
                      gap: 8,
                      fontSize: 12,
                      color: "var(--text-muted)",
                      cursor: "pointer",
                      marginTop: 2,
                    }}
                  >
                    <input
                      type="checkbox"
                      checked={torrentsState?.utpEnabled ?? false}
                      disabled={sharingControlBusy}
                      onChange={(e) => {
                        const next = e.target.checked;
                        setSharingControlError(null);
                        setSharingControlBusy(true);
                        void setTorrentUtpEnabled(next)
                          .then((snap) => {
                            if (snap.natDiagnostics) {
                              setNatOverride(snap.natDiagnostics);
                            }
                          })
                          .catch((err) => {
                            setSharingControlError(
                              err instanceof Error ? err.message : String(err),
                            );
                          })
                          .finally(() => setSharingControlBusy(false));
                      }}
                    />
                    <span>
                      Enable uTP (UDP transport) alongside TCP — optional
                      (TCP-only is default for maximum qBittorrent stability)
                    </span>
                  </label>
                </div>
              );
            })()
          ) : null}
        </div>
      </section>

      {/* Pending Incoming Direct Transfers */}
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

      {/* Active Direct Transfers */}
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

      {/* Empty States */}
      {!hasAnyVisible ? (
        <section className="card">
          <EmptyState
            icon={<DownloadsIcon />}
            title={
              filter === "Sharing"
                ? "No files are currently sharing"
                : filter === "Paused"
                  ? "No paused downloads"
                  : normalizedQuery
                    ? "No downloads match your search"
                    : `No ${filter === "All" ? "" : `${filter.toLowerCase()} `}downloads yet`
            }
            description={
              filter === "Sharing"
                ? "Completed global downloads remain paused until you click Share or allow automatic sharing."
                : filter === "Paused"
                  ? "Paused global downloads will appear here and can be resumed anytime."
                  : normalizedQuery
                    ? "Try clearing your search filter to view all downloads."
                    : "Add a magnet link, open a torrent file, or send a direct file from Explore & Share."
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
                  Show All Downloads
                </button>
              )
            }
          />
        </section>
      ) : null}

      {/* History Cleanup Confirmation Modal */}
      {pendingClearScope ? (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="clear-history-modal-title"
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
              maxWidth: 480,
              borderColor: "var(--gold-border)",
              background:
                "linear-gradient(160deg, rgba(24, 24, 34, 0.98) 0%, rgba(15, 15, 22, 0.99) 100%)",
              boxShadow: "0 20px 60px rgba(0, 0, 0, 0.68)",
            }}
          >
            <div className="card-header">
              <div>
                <h2
                  id="clear-history-modal-title"
                  className="card-title"
                  style={{
                    fontFamily: "var(--font-serif)",
                    color: "var(--text-ivory)",
                  }}
                >
                  {scopeDisplayTitle(pendingClearScope)}
                </h2>
                <p className="card-description">
                  {pendingClearCount} historical record
                  {pendingClearCount === 1 ? "" : "s"} will be removed from your
                  history list.
                </p>
              </div>
              <StatusBadge label={`${pendingClearCount} Records`} tone="gold" />
            </div>

            <p
              style={{
                fontSize: 12.5,
                color: "var(--text-secondary)",
                lineHeight: 1.55,
                marginBottom: 14,
              }}
            >
              Downloaded files on your computer, active transfers, and active or
              paused global downloads will not be deleted or interrupted.
            </p>

            {pendingClearScope === "all" ? (
              <label
                style={{
                  display: "flex",
                  alignItems: "flex-start",
                  gap: 10,
                  padding: "10px 12px",
                  borderRadius: "var(--radius-sm)",
                  border: "1px solid var(--gold-border)",
                  backgroundColor: "var(--gold-wash)",
                  fontSize: 12,
                  color: "var(--text-ivory)",
                  marginBottom: 16,
                  cursor: "pointer",
                }}
              >
                <input
                  type="checkbox"
                  checked={clearAllConfirmed}
                  onChange={(e) => setClearAllConfirmed(e.target.checked)}
                  style={{ marginTop: 2 }}
                />
                <span>
                  I confirm I want to remove all {pendingClearCount} historical
                  records. Files saved on disk will remain untouched.
                </span>
              </label>
            ) : null}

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
                onClick={() => setPendingClearScope(null)}
              >
                Cancel
              </button>
              <button
                type="button"
                className="btn btn-primary"
                disabled={
                  transferActionBusy ||
                  pendingClearCount === 0 ||
                  (pendingClearScope === "all" && !clearAllConfirmed)
                }
                onClick={() => void handleConfirmClearHistory()}
              >
                {transferActionBusy ? "Clearing..." : "Clear History"}
              </button>
            </div>
          </div>
        </div>
      ) : null}

      <GlobalPeerExplorerModal
        open={showPeerExplorer}
        torrents={allTorrents}
        initialTorrentId={peerExplorerTorrentId}
        onClose={() => setShowPeerExplorer(false)}
      />
    </div>
  );
}
