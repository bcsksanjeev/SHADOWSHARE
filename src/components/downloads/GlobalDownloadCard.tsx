import { useState } from "react";
import { StatusBadge } from "../common/StatusBadge";
import { refreshTorrentPeers } from "../../services/torrentService";
import type { TorrentRecord, TorrentStatusKind } from "../../types/torrent";
import {
  formatBytes,
  formatEta,
  formatTransferSpeed,
} from "../../utils/format";

export interface SpeedSample {
  downBps: number;
  upBps: number;
}

interface GlobalDownloadCardProps {
  torrent: TorrentRecord;
  expanded: boolean;
  busy: boolean;
  speedHistory: SpeedSample[];
  onToggleExpand: () => void;
  onPause: (id: number) => void;
  onResume: (id: number) => void;
  onRemove: (id: number, deleteFiles: boolean) => void;
}

function torrentStatusTone(
  status: TorrentStatusKind,
): "neutral" | "gold" | "purple" {
  switch (status) {
    case "Downloading":
    case "Verifying":
    case "Seeding":
    case "Completed":
      return "purple";
    case "Initializing":
    case "ResolvingMetadata":
    case "FindingPeers":
    case "ConnectingToPeers":
    case "WaitingForAvailablePieces":
    case "NoSeedersFound":
    case "ReadyToShare":
    case "Stalled":
    case "Error":
      return "gold";
    default:
      return "neutral";
  }
}

function formatTorrentStatusLabel(t: TorrentRecord): string {
  switch (t.status) {
    case "ResolvingMetadata":
      return "Resolving metadata";
    case "FindingPeers":
      return "Finding peers";
    case "ConnectingToPeers":
      return "Connecting to peers";
    case "WaitingForAvailablePieces":
      return "Waiting for available pieces";
    case "NoSeedersFound":
      return "No active seeders found";
    case "ReadyToShare":
      return "Ready to Share";
    case "Seeding":
      return "Sharing";
    default:
      return t.status;
  }
}

function formatTorrentVerificationLabel(raw: string): string {
  if (raw === "BitTorrent Piece Hash Verified" || raw === "File Verified") {
    return "File Verified";
  }
  if (raw === "Verifying Pieces (BitTorrent)" || raw === "Verifying File") {
    return "Verifying File";
  }
  return "Verification Pending";
}

function buildPolylinePoints(
  samples: SpeedSample[],
  selector: (s: SpeedSample) => number,
  maxBps: number,
  width: number,
  height: number,
): string {
  if (samples.length === 0) return "";
  if (samples.length === 1) {
    const y = height - Math.round((selector(samples[0]) / maxBps) * (height - 8)) - 4;
    return `0,${y} ${width},${y}`;
  }
  return samples
    .map((sample, idx) => {
      const x = Math.round((idx / (samples.length - 1)) * width);
      const val = selector(sample);
      const y = height - Math.round((val / maxBps) * (height - 8)) - 4;
      return `${x},${y}`;
    })
    .join(" ");
}

export function GlobalDownloadCard({
  torrent,
  expanded,
  busy,
  speedHistory,
  onToggleExpand,
  onPause,
  onResume,
  onRemove,
}: GlobalDownloadCardProps) {
  const [showAdvanced, setShowAdvanced] = useState(false);
  const [confirmStopSharing, setConfirmStopSharing] = useState(false);
  const [refreshingPeers, setRefreshingPeers] = useState(false);
  const pct = Math.min(100, Math.round(torrent.progressPercent));
  const isPaused = torrent.status === "Paused";
  const isSharingState =
    torrent.status === "Seeding" || torrent.status === "ReadyToShare";
  const diag = torrent.diagnostics;

  const maxObservedBps = Math.max(
    1024,
    ...speedHistory.map((s) => Math.max(s.downBps, s.upBps)),
  );
  const svgW = 460;
  const svgH = 72;
  const downPoints = buildPolylinePoints(
    speedHistory,
    (s) => s.downBps,
    maxObservedBps,
    svgW,
    svgH,
  );
  const upPoints = buildPolylinePoints(
    speedHistory,
    (s) => s.upBps,
    maxObservedBps,
    svgW,
    svgH,
  );

  return (
    <article
      className={`dl-accordion-card ${expanded ? "is-expanded" : ""}`}
    >
      {/* Default Compact Collapsed Header */}
      <div className="dl-accordion-top">
        <div style={{ minWidth: 0, flex: 1 }}>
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
                fontSize: 13.5,
                fontWeight: 600,
                color: "var(--text-ivory)",
                wordBreak: "break-all",
              }}
            >
              {torrent.name}
            </span>
            <StatusBadge
              label={formatTorrentStatusLabel(torrent)}
              tone={torrentStatusTone(torrent.status)}
            />
          </div>
        </div>

        <div className="dl-accordion-actions">
          {isPaused || torrent.status === "Completed" ? (
            <button
              type="button"
              className="btn btn-primary"
              style={{ padding: "5px 11px", fontSize: 12 }}
              disabled={busy}
              onClick={() => onResume(torrent.id)}
            >
              {torrent.status === "Completed" ? "Share" : "Resume"}
            </button>
          ) : isSharingState ? (
            <>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ padding: "5px 11px", fontSize: 12 }}
                disabled={busy}
                onClick={() => onPause(torrent.id)}
              >
                Pause Sharing
              </button>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ padding: "5px 11px", fontSize: 12 }}
                disabled={busy}
                onClick={() => setConfirmStopSharing(true)}
              >
                Stop Sharing
              </button>
            </>
          ) : (
            <button
              type="button"
              className="btn btn-secondary"
              style={{ padding: "5px 11px", fontSize: 12 }}
              disabled={busy}
              onClick={() => onPause(torrent.id)}
            >
              Pause
            </button>
          )}

          <button
            type="button"
            className="btn btn-secondary"
            style={{ padding: "5px 11px", fontSize: 12 }}
            disabled={busy}
            onClick={() => onRemove(torrent.id, false)}
          >
            Remove
          </button>

          <button
            type="button"
            className="home-link-btn"
            style={{ fontSize: 12 }}
            aria-expanded={expanded}
            onClick={onToggleExpand}
          >
            {expanded ? "Less Details ↑" : "More Details ↓"}
          </button>
        </div>
      </div>

      {/* Progress Bar */}
      <div className="home-progress-track">
        <div className="home-progress-fill" style={{ width: `${pct}%` }} />
      </div>

      {/* Compact Size, Percentage & Download/Upload Speed */}
      <div className="dl-accordion-compact-meta">
        <span>
          {torrent.totalBytes > 0
            ? `${formatBytes(torrent.downloadedBytes)} / ${formatBytes(torrent.totalBytes)} (${pct}%)`
            : `Preparing download (${pct}%)`}
        </span>
        <span>
          {isSharingState || torrent.status === "Completed"
            ? `Upload: ${formatTransferSpeed(torrent.uploadSpeedBps)}`
            : `Download: ${formatTransferSpeed(torrent.downloadSpeedBps)}`}
        </span>
      </div>

      {confirmStopSharing && isSharingState ? (
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 10,
            flexWrap: "wrap",
            padding: "8px 12px",
            borderRadius: "var(--radius-sm)",
            background: "rgba(212, 168, 83, 0.08)",
            border: "1px solid var(--gold-border)",
            fontSize: 12,
          }}
        >
          <span style={{ color: "var(--text-ivory)" }}>
            Stop sharing this item? Peers will no longer receive pieces from you.
          </span>
          <div style={{ display: "flex", gap: 8 }}>
            <button
              type="button"
              className="btn btn-secondary"
              style={{ padding: "4px 10px", fontSize: 11.5 }}
              onClick={() => setConfirmStopSharing(false)}
            >
              Keep Sharing
            </button>
            <button
              type="button"
              className="btn btn-primary"
              style={{ padding: "4px 10px", fontSize: 11.5 }}
              disabled={busy}
              onClick={() => {
                setConfirmStopSharing(false);
                onPause(torrent.id);
              }}
            >
              Confirm Stop Sharing
            </button>
          </div>
        </div>
      ) : null}

      {torrent.error ? (
        <div style={{ fontSize: 12, color: "var(--gold-main)" }}>
          {torrent.error}
        </div>
      ) : diag?.statusReason &&
        torrent.status !== "Downloading" &&
        torrent.status !== "Completed" &&
        torrent.status !== "Paused" ? (
        <div style={{ fontSize: 11.5, color: "var(--text-muted)" }}>
          {diag.statusReason}
        </div>
      ) : null}

      {/* Expandable Accordion Details (stays inside the same card) */}
      <div className={`dl-accordion-collapse ${expanded ? "is-open" : ""}`}>
        <div className="dl-accordion-collapse-inner">
          <div className="dl-accordion-details">
            <div className="dl-details-grid">
              <div className="dl-detail-metric">
                <div className="dl-detail-label">Download Speed</div>
                <div className="dl-detail-value">
                  {formatTransferSpeed(torrent.downloadSpeedBps)}
                </div>
              </div>

              <div className="dl-detail-metric">
                <div className="dl-detail-label">Upload Speed</div>
                <div className="dl-detail-value">
                  {formatTransferSpeed(torrent.uploadSpeedBps)}
                </div>
              </div>

              <div className="dl-detail-metric">
                <div className="dl-detail-label">
                  {isSharingState ? "Connected Downloaders" : "Peers"}
                </div>
                <div className="dl-detail-value">
                  {isSharingState && diag
                    ? `${diag.connectedDownloaders} downloaders`
                    : `${torrent.connectedPeers} connected`}
                  {torrent.seenPeers > 0 ? ` · ${torrent.seenPeers} available` : ""}
                </div>
              </div>

              <div className="dl-detail-metric">
                <div className="dl-detail-label">
                  {isSharingState ? "Sharing Duration" : "Estimated Time"}
                </div>
                <div className="dl-detail-value">
                  {isSharingState && diag?.seedingDurationSeconds !== null && diag?.seedingDurationSeconds !== undefined
                    ? diag.seedingDurationSeconds === 0
                      ? "Just started"
                      : formatEta(diag.seedingDurationSeconds)
                    : formatEta(torrent.etaSeconds)}
                </div>
              </div>

              <div className="dl-detail-metric">
                <div className="dl-detail-label">Verification</div>
                <div className="dl-detail-value">
                  {formatTorrentVerificationLabel(torrent.verificationLabel)}
                </div>
              </div>

              <div className="dl-detail-metric">
                <div className="dl-detail-label">Total Shared</div>
                <div className="dl-detail-value">
                  {formatBytes(torrent.uploadedBytes)}
                </div>
              </div>
            </div>

            {/* Real-Time Download / Upload Speed Graph */}
            <div className="dl-speed-graph-box">
              <div
                style={{
                  display: "flex",
                  alignItems: "center",
                  justifyContent: "space-between",
                  gap: 10,
                  fontSize: 11.5,
                  color: "var(--text-secondary)",
                }}
              >
                <span style={{ fontWeight: 600, color: "var(--text-ivory)" }}>
                  Live Speed Activity
                </span>
                <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
                  <span style={{ color: "var(--purple-soft)" }}>
                    ● Download
                  </span>
                  <span style={{ color: "var(--gold-main)" }}>● Upload</span>
                  <span>Peak: {formatTransferSpeed(maxObservedBps)}</span>
                </div>
              </div>

              {speedHistory.length < 2 ? (
                <div
                  style={{
                    height: 64,
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "center",
                    fontSize: 12,
                    color: "var(--text-muted)",
                  }}
                >
                  Collecting live speed samples...
                </div>
              ) : (
                <svg
                  viewBox={`0 0 ${svgW} ${svgH}`}
                  width="100%"
                  height="72"
                  preserveAspectRatio="none"
                  aria-label="Real-time download and upload speed graph"
                >
                  <line
                    x1="0"
                    y1={svgH / 2}
                    x2={svgW}
                    y2={svgH / 2}
                    stroke="rgba(198, 204, 218, 0.08)"
                    strokeDasharray="4 4"
                  />
                  <polyline
                    fill="none"
                    stroke="var(--gold-main)"
                    strokeWidth="1.75"
                    strokeLinejoin="round"
                    strokeLinecap="round"
                    points={upPoints}
                  />
                  <polyline
                    fill="none"
                    stroke="var(--purple-soft)"
                    strokeWidth="2.1"
                    strokeLinejoin="round"
                    strokeLinecap="round"
                    points={downPoints}
                  />
                </svg>
              )}
            </div>

            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "space-between",
                gap: 12,
                fontSize: 11.5,
                color: "var(--text-muted)",
                flexWrap: "wrap",
              }}
            >
              <span style={{ userSelect: "text", wordBreak: "break-all" }}>
                Save location: {torrent.outputFolder}
              </span>
              <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
                {torrent.files.length > 0 ? (
                  <span>
                    {torrent.files.length}{" "}
                    {torrent.files.length === 1 ? "file" : "files"}
                  </span>
                ) : null}
                {diag ? (
                  <button
                    type="button"
                    className="home-link-btn"
                    style={{ fontSize: 11.5 }}
                    aria-expanded={showAdvanced}
                    onClick={() => setShowAdvanced((prev) => !prev)}
                  >
                    {showAdvanced ? "Hide Advanced Details ↑" : "Advanced Details ↓"}
                  </button>
                ) : null}
              </div>
            </div>

            {diag && showAdvanced ? (
              <div
                style={{
                  marginTop: 6,
                  padding: "12px 14px",
                  borderRadius: "var(--radius-sm)",
                  background: "rgba(18, 17, 24, 0.72)",
                  border: "1px solid rgba(198, 204, 218, 0.1)",
                  display: "flex",
                  flexDirection: "column",
                  gap: 10,
                  fontSize: 11.5,
                }}
              >
                <div
                  style={{
                    fontWeight: 600,
                    color: "var(--text-ivory)",
                    display: "flex",
                    justifyContent: "space-between",
                    alignItems: "center",
                    flexWrap: "wrap",
                    gap: 8,
                  }}
                >
                  <span>Engine Diagnostics</span>
                  <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
                    {diag.listenAddr ? (
                      <span style={{ color: "var(--text-muted)", fontWeight: 400 }}>
                        Listener: {diag.listenAddr}
                      </span>
                    ) : null}
                    {torrent.status === "Stalled" ||
                    torrent.status === "NoSeedersFound" ||
                    torrent.status === "WaitingForAvailablePieces" ? (
                      <button
                        type="button"
                        className="btn btn-secondary"
                        style={{ padding: "3px 9px", fontSize: 11 }}
                        disabled={busy || refreshingPeers}
                        onClick={() => {
                          setRefreshingPeers(true);
                          void refreshTorrentPeers(torrent.id).finally(() =>
                            setRefreshingPeers(false),
                          );
                        }}
                      >
                        {refreshingPeers ? "Refreshing..." : "Refresh Peers"}
                      </button>
                    ) : null}
                  </div>
                </div>

                {diag.statusReason ? (
                  <div style={{ color: "var(--gold-main)" }}>
                    State reason: {diag.statusReason}
                  </div>
                ) : null}

                <div className="dl-details-grid">
                  <div className="dl-detail-metric">
                    <div className="dl-detail-label">DHT Status</div>
                    <div className="dl-detail-value">{diag.dhtStatus}</div>
                  </div>
                  <div className="dl-detail-metric">
                    <div className="dl-detail-label">Trackers</div>
                    <div className="dl-detail-value">
                      {diag.trackerStatus ||
                        (diag.trackerCount === 0
                          ? "None (DHT only)"
                          : `${diag.trackerCount} configured`)}
                    </div>
                  </div>
                  <div className="dl-detail-metric">
                    <div className="dl-detail-label">Peer Discovery</div>
                    <div className="dl-detail-value">
                      {diag.discoveredPeers} seen · {diag.queuedPeers} queued ·{" "}
                      {diag.connectingPeers} connecting
                    </div>
                  </div>
                  <div className="dl-detail-metric">
                    <div className="dl-detail-label">Peer Connections</div>
                    <div className="dl-detail-value">
                      {diag.connectedPeers} live ({diag.liveTcpPeers} TCP,{" "}
                      {diag.liveUtpPeers} uTP) · {diag.failedPeers} failed
                    </div>
                  </div>
                  <div className="dl-detail-metric">
                    <div className="dl-detail-label">Seeders & Pieces</div>
                    <div className="dl-detail-value">
                      {diag.seederPeers} seeders · {diag.downloadedPieces} pieces
                      verified
                    </div>
                  </div>
                  <div className="dl-detail-metric">
                    <div className="dl-detail-label">Progress Timing</div>
                    <div className="dl-detail-value">
                      {diag.lastPieceAtMs
                        ? `Last piece: ${new Date(diag.lastPieceAtMs).toLocaleTimeString()}`
                        : "No verified piece yet"}
                      {diag.secondsSinceLastProgress !== null
                        ? ` · ${diag.secondsSinceLastProgress}s idle`
                        : ""}
                    </div>
                  </div>
                </div>

                {diag.failureBreakdown &&
                (diag.failureBreakdown.totalErrors > 0 ||
                  diag.failureBreakdown.lastProbeSummary) ? (
                  <div
                    style={{
                      padding: "8px 10px",
                      borderRadius: "var(--radius-sm)",
                      background: "rgba(212, 168, 83, 0.06)",
                      border: "1px solid rgba(212, 168, 83, 0.18)",
                      color: "var(--text-secondary)",
                      display: "flex",
                      flexDirection: "column",
                      gap: 4,
                    }}
                  >
                    <div style={{ color: "var(--text-ivory)", fontWeight: 600 }}>
                      Failure Breakdown ({diag.failureBreakdown.totalAttempts}{" "}
                      attempts · {diag.failureBreakdown.totalErrors} errors)
                    </div>
                    <div>
                      Timeouts / NAT: {diag.failureBreakdown.connectionTimeout}{" "}
                      · Refused: {diag.failureBreakdown.connectionRefused} ·
                      Handshake / Disconnect:{" "}
                      {diag.failureBreakdown.handshakeOrDisconnect} ·
                      Unreachable / Invalid:{" "}
                      {diag.failureBreakdown.invalidOrUnreachable}
                    </div>
                    {diag.failureBreakdown.lastProbeSummary ? (
                      <div style={{ color: "var(--text-muted)" }}>
                        {diag.failureBreakdown.lastProbeSummary}
                      </div>
                    ) : null}
                  </div>
                ) : null}

                {diag.trackers.length > 0 ? (
                  <div
                    style={{
                      color: "var(--text-muted)",
                      wordBreak: "break-all",
                    }}
                  >
                    Trackers: {diag.trackers.slice(0, 4).join(" · ")}
                    {diag.trackers.length > 4
                      ? ` (+${diag.trackers.length - 4} more)`
                      : ""}
                  </div>
                ) : null}
              </div>
            ) : null}
          </div>
        </div>
      </div>
    </article>
  );
}
