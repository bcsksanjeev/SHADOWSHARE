import { useMemo } from "react";
import { ShadowGhostEmblem } from "../components/brand/ShadowGhostEmblem";
import {
  ChannelsIcon,
  DownloadsIcon,
  ExploreIcon,
  MessagesIcon,
  NetworkIcon,
  RoomsIcon,
  SendIcon,
} from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { PublicIdentityInfo } from "../types/identity";
import type { NavSectionId } from "../types/navigation";
import type { NetworkNodeStatus } from "../types/network";
import type { AppRuntimeInfo } from "../types/system";
import type { TransfersSnapshot } from "../types/transfer";
import {
  formatBytes,
  formatEta,
  formatTransferSpeed,
  shortPeerId,
} from "../utils/format";
import {
  translateConnectionStage,
  translateOverallNetworkStatus,
} from "../utils/networkLabels";
import {
  formatTransferStatusLabel,
  isTransferVisiblyCompleted,
} from "../utils/transferUi";

interface DashboardPageProps {
  runtimeInfo?: AppRuntimeInfo | null;
  runtimeError?: string | null;
  identityInfo: PublicIdentityInfo | null;
  nodeStatus: NetworkNodeStatus | null;
  transfersState: TransfersSnapshot | null;
  networkActionBusy: boolean;
  networkError: string | null;
  onStartNode?: () => void;
  onStopNode?: () => void;
  onStartDiscovery: () => void;
  onStopDiscovery: () => void;
  onCancelTransfer: (transferId: string) => Promise<void>;
  onNavigate: (section: NavSectionId) => void;
}

export function DashboardPage({
  identityInfo,
  nodeStatus,
  transfersState,
  networkActionBusy,
  networkError,
  onStartDiscovery,
  onStopDiscovery,
  onCancelTransfer,
  onNavigate,
}: DashboardPageProps) {
  const discoveryActive = nodeStatus?.discoveryState === "Active";
  const internetEnabled = Boolean(nodeStatus?.internetStatus?.enabled);
  const discoveredPeers = nodeStatus?.discoveredPeers ?? [];
  const connectedPeers = nodeStatus?.connectedPeerDetails ?? [];
  const connectionStates = nodeStatus?.peerConnectionStates ?? [];
  const overallStatus = translateOverallNetworkStatus(nodeStatus);

  const activeTransfers = transfersState?.activeTransfers ?? [];
  const pendingIncoming = transfersState?.pendingIncoming ?? [];
  const recentCompleted = useMemo(
    () => (transfersState?.completedTransfers ?? []).slice(0, 4),
    [transfersState?.completedTransfers],
  );

  const combinedActiveSpeed = useMemo(
    () =>
      activeTransfers.reduce(
        (total, item) => total + (item.speedBytesPerSec || 0),
        0,
      ),
    [activeTransfers],
  );

  const deviceEntries = useMemo(() => {
    const connectedSet = new Set(connectedPeers.map((p) => p.peerId));
    const list: Array<{
      peerId: string;
      statusLabel: string;
      tone: "neutral" | "gold" | "purple";
      sourceLabel: string;
    }> = [];

    for (const peer of connectedPeers) {
      const translated = translateConnectionStage(peer.stage, "Connected");
      list.push({
        peerId: peer.peerId,
        statusLabel: translated.label,
        tone: translated.tone,
        sourceLabel: "Connected device",
      });
    }

    for (const peer of discoveredPeers) {
      if (connectedSet.has(peer.peerId)) continue;
      const attempt = connectionStates.find((s) => s.peerId === peer.peerId);
      const translated = translateConnectionStage(
        attempt?.stage,
        attempt?.state,
      );
      list.push({
        peerId: peer.peerId,
        statusLabel: translated.label,
        tone: translated.tone,
        sourceLabel:
          peer.discoverySource === "InternetDht"
            ? "Remote device"
            : "Nearby device",
      });
    }

    return list.slice(0, 4);
  }, [connectedPeers, discoveredPeers, connectionStates]);

  const activeError =
    networkError ?? nodeStatus?.discoveryError ?? nodeStatus?.lastError ?? null;

  return (
    <div className="home-layout">
      {/* Main Left / Center Column */}
      <div className="home-main">
        {/* Hero Banner */}
        <section className="home-hero" aria-label="Welcome to SHADOWSHARE">
          <div className="home-hero-top">
            <div className="home-hero-copy">
              <span className="home-hero-kicker">Welcome to</span>
              <h2 className="home-hero-title">SHADOWSHARE</h2>
              <p className="home-hero-subtitle">
                A decentralized, worldwide, direct peer-to-peer file-sharing
                ecosystem.
              </p>
            </div>

            <div className="home-hero-art" aria-hidden="true">
              <ShadowGhostEmblem size={68} />
            </div>
          </div>

          <div className="home-pillars">
            <div className="home-pillar">
              <span className="home-pillar-icon" aria-hidden="true">
                <ExploreIcon />
              </span>
              <div style={{ minWidth: 0 }}>
                <div className="home-pillar-title">Global P2P Sharing</div>
                <div className="home-pillar-sub">
                  Torrents · Magnets · Swarm (upcoming)
                </div>
              </div>
            </div>

            <div className="home-pillar">
              <span className="home-pillar-icon" aria-hidden="true">
                <NetworkIcon />
              </span>
              <div style={{ minWidth: 0 }}>
                <div className="home-pillar-title">Local Sharing</div>
                <div className="home-pillar-sub">
                  Nearby devices · Fast direct transfer
                </div>
              </div>
            </div>

            <div className="home-pillar">
              <span className="home-pillar-icon" aria-hidden="true">
                <MessagesIcon />
              </span>
              <div style={{ minWidth: 0 }}>
                <div className="home-pillar-title">Private Communication</div>
                <div className="home-pillar-sub">
                  DMs · Rooms · Channels (upcoming)
                </div>
              </div>
            </div>
          </div>
        </section>

        {/* Identity Setup Prompt (only when user has not created identity yet) */}
        {identityInfo && !identityInfo.created ? (
          <div
            className="card"
            style={{
              padding: "14px 18px",
              borderColor: "var(--gold-border)",
              backgroundColor: "var(--gold-wash)",
              display: "flex",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 12,
            }}
          >
            <span style={{ fontSize: 13, color: "var(--text-ivory)" }}>
              Create your private device identity in Settings before connecting
              with peers.
            </span>
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => onNavigate("settings")}
            >
              Set Up Identity
            </button>
          </div>
        ) : null}

        {activeError ? (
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
            {activeError}
          </div>
        ) : null}

        {/* Quick Actions Row */}
        <section
          className="home-quick-actions"
          aria-label="Quick sharing actions"
        >
          <button
            type="button"
            className="home-action-tile is-gold"
            onClick={() => onNavigate("explore")}
          >
            <div className="home-action-head">
              <span className="home-action-icon" aria-hidden="true">
                <SendIcon />
              </span>
              <span className="home-action-tag">Ready</span>
            </div>
            <div>
              <div className="home-action-title">Share File</div>
              <div className="home-action-desc">Send directly to a device</div>
            </div>
          </button>

          <button
            type="button"
            className="home-action-tile"
            onClick={discoveryActive ? onStopDiscovery : onStartDiscovery}
            disabled={networkActionBusy}
          >
            <div className="home-action-head">
              <span className="home-action-icon" aria-hidden="true">
                <NetworkIcon />
              </span>
              <span className="home-action-tag">
                {discoveryActive ? "On" : "Off"}
              </span>
            </div>
            <div>
              <div className="home-action-title">
                {networkActionBusy
                  ? "Updating..."
                  : discoveryActive
                    ? "Pause Discovery"
                    : "Find Nearby"}
              </div>
              <div className="home-action-desc">
                {discoveryActive
                  ? "Listening on local network"
                  : "Discover nearby devices"}
              </div>
            </div>
          </button>

          <button
            type="button"
            className="home-action-tile is-unavailable"
            disabled
            title="Magnet link downloads require the torrent swarm engine (upcoming)"
          >
            <div className="home-action-head">
              <span className="home-action-icon" aria-hidden="true">
                <ExploreIcon />
              </span>
              <span className="home-action-tag">Unavailable</span>
            </div>
            <div>
              <div className="home-action-title">Add Magnet Link</div>
              <div className="home-action-desc">Swarm engine pending</div>
            </div>
          </button>

          <button
            type="button"
            className="home-action-tile is-unavailable"
            disabled
            title="Torrent file support requires the torrent swarm engine (upcoming)"
          >
            <div className="home-action-head">
              <span className="home-action-icon" aria-hidden="true">
                <DownloadsIcon />
              </span>
              <span className="home-action-tag">Unavailable</span>
            </div>
            <div>
              <div className="home-action-title">Open Torrent</div>
              <div className="home-action-desc">Swarm engine pending</div>
            </div>
          </button>
        </section>

        {/* Active Transfers + Recent Conversations */}
        <section className="home-mid-grid">
          <div className="card">
            <div className="card-header">
              <div>
                <h3 className="card-title">
                  Active Transfers ({activeTransfers.length + pendingIncoming.length})
                </h3>
                <p className="card-description">
                  Live encrypted device-to-device file transfers.
                </p>
              </div>
              <button
                type="button"
                className="home-link-btn"
                onClick={() => onNavigate("downloads")}
              >
                View All →
              </button>
            </div>

            {activeTransfers.length === 0 && pendingIncoming.length === 0 ? (
              <div
                style={{
                  padding: "22px 14px",
                  borderRadius: "var(--radius-sm)",
                  border: "1px dashed var(--border-default)",
                  textAlign: "center",
                  display: "flex",
                  flexDirection: "column",
                  alignItems: "center",
                  gap: 8,
                }}
              >
                <span style={{ fontSize: 13, color: "var(--text-secondary)" }}>
                  No active transfers right now.
                </span>
                <button
                  type="button"
                  className="btn btn-secondary"
                  style={{ padding: "6px 12px", fontSize: 12 }}
                  onClick={() => onNavigate("explore")}
                >
                  Share a File
                </button>
              </div>
            ) : (
              <div className="info-list">
                {pendingIncoming.slice(0, 2).map((req) => (
                  <div key={req.transferId} className="home-transfer-row">
                    <div
                      style={{
                        display: "flex",
                        alignItems: "center",
                        justifyContent: "space-between",
                        gap: 8,
                      }}
                    >
                      <span
                        style={{
                          fontSize: 13,
                          fontWeight: 600,
                          color: "var(--text-ivory)",
                          overflow: "hidden",
                          textOverflow: "ellipsis",
                          whiteSpace: "nowrap",
                        }}
                      >
                        {req.fileName}
                      </span>
                      <StatusBadge
                        label={`Waiting approval (${req.remainingSeconds}s)`}
                        tone="gold"
                      />
                    </div>
                    <div
                      style={{
                        fontSize: 11.5,
                        color: "var(--text-secondary)",
                      }}
                    >
                      {formatBytes(req.fileSize)} · From {shortPeerId(req.peerId)}
                    </div>
                  </div>
                ))}

                {activeTransfers.slice(0, 3).map((tx) => {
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
                          gap: 8,
                        }}
                      >
                        <span
                          style={{
                            fontSize: 13,
                            fontWeight: 600,
                            color: "var(--text-ivory)",
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                            whiteSpace: "nowrap",
                          }}
                        >
                          {tx.fileName}
                        </span>
                        <button
                          type="button"
                          className="home-link-btn"
                          style={{ fontSize: 11 }}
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
                          alignItems: "center",
                          justifyContent: "space-between",
                          fontSize: 11.5,
                          color: "var(--text-secondary)",
                        }}
                      >
                        <span>
                          {formatBytes(tx.bytesTransferred)} /{" "}
                          {formatBytes(tx.fileSize)} · {pct}%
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
            )}
          </div>

          <div className="card">
            <div className="card-header">
              <div>
                <h3 className="card-title">Recent Conversations</h3>
                <p className="card-description">
                  Permission-based direct messages.
                </p>
              </div>
              <button
                type="button"
                className="home-link-btn"
                onClick={() => onNavigate("messages")}
              >
                Open →
              </button>
            </div>

            <div
              style={{
                padding: "22px 14px",
                borderRadius: "var(--radius-sm)",
                border: "1px dashed var(--border-default)",
                textAlign: "center",
                display: "flex",
                flexDirection: "column",
                alignItems: "center",
                gap: 8,
              }}
            >
              <StatusBadge label="Upcoming" tone="neutral" />
              <span style={{ fontSize: 12.5, color: "var(--text-secondary)" }}>
                Direct messaging and contact requests will appear here once the
                messaging backend is enabled.
              </span>
            </div>
          </div>
        </section>

        {/* Recent Downloads */}
        <section className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">Recent Downloads</h3>
              <p className="card-description">
                Completed and verified transfers saved on your device.
              </p>
            </div>
            <button
              type="button"
              className="home-link-btn"
              onClick={() => onNavigate("downloads")}
            >
              View All →
            </button>
          </div>

          {recentCompleted.length === 0 ? (
            <div
              style={{
                padding: "20px 14px",
                borderRadius: "var(--radius-sm)",
                border: "1px dashed var(--border-default)",
                textAlign: "center",
                fontSize: 12.5,
                color: "var(--text-secondary)",
              }}
            >
              No completed downloads yet. Received files will appear here once
              verified.
            </div>
          ) : (
            <div className="home-recent-grid">
              {recentCompleted.map((tx) => {
                const verified = isTransferVisiblyCompleted(tx);
                return (
                  <div key={tx.transferId} className="home-recent-tile">
                    <div
                      style={{
                        fontSize: 12.5,
                        fontWeight: 600,
                        color: "var(--text-ivory)",
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                        whiteSpace: "nowrap",
                      }}
                      title={tx.fileName}
                    >
                      {tx.fileName}
                    </div>
                    <div
                      style={{
                        fontSize: 11.5,
                        color: "var(--text-secondary)",
                      }}
                    >
                      {formatBytes(tx.fileSize)} ·{" "}
                      {tx.direction === "Inbound" ? "Received" : "Sent"}
                    </div>
                    <div style={{ marginTop: 2 }}>
                      <StatusBadge
                        label={formatTransferStatusLabel(tx)}
                        tone={verified ? "purple" : "gold"}
                      />
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </section>
      </div>

      {/* Right Rail */}
      <aside className="home-rail" aria-label="Network and favorites">
        {/* Network Availability Card */}
        <section className="card" style={{ padding: 16 }}>
          <div
            style={{
              display: "flex",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 10,
              marginBottom: 10,
            }}
          >
            <div>
              <div
                style={{
                  fontSize: 14,
                  fontWeight: 600,
                  color: "var(--text-ivory)",
                }}
              >
                {overallStatus.label}
              </div>
              <div style={{ fontSize: 11.5, color: "var(--text-secondary)" }}>
                {overallStatus.detail}
              </div>
            </div>
            <StatusBadge
              label={overallStatus.label}
              tone={overallStatus.tone}
            />
          </div>

          <div className="home-world-motif">
            <svg
              viewBox="0 0 260 66"
              width="100%"
              height="66"
              aria-hidden="true"
              style={{ opacity: 0.78 }}
            >
              <g fill="rgba(148, 119, 212, 0.35)">
                <circle cx="42" cy="24" r="2" />
                <circle cx="52" cy="20" r="2" />
                <circle cx="62" cy="26" r="2" />
                <circle cx="70" cy="36" r="2" />
                <circle cx="118" cy="18" r="2" />
                <circle cx="128" cy="22" r="2" />
                <circle cx="136" cy="28" r="2" />
                <circle cx="148" cy="20" r="2" />
                <circle cx="174" cy="24" r="2" />
                <circle cx="184" cy="32" r="2" />
                <circle cx="196" cy="28" r="2" />
                <circle cx="212" cy="42" r="2" />
              </g>
              <path
                d="M52 20 Q 95 6 128 22 T 196 28"
                fill="none"
                stroke="rgba(194, 160, 90, 0.45)"
                strokeWidth="1.2"
                strokeDasharray="3 3"
              />
            </svg>

            <div className="home-rail-stats">
              <div>
                <div className="home-rail-stat-val">
                  {discoveredPeers.length}
                </div>
                <div className="home-rail-stat-lbl">Nearby</div>
              </div>
              <div>
                <div className="home-rail-stat-val">
                  {connectedPeers.length}
                </div>
                <div className="home-rail-stat-lbl">Connected</div>
              </div>
              <div>
                <div className="home-rail-stat-val">
                  {combinedActiveSpeed > 0
                    ? formatTransferSpeed(combinedActiveSpeed)
                    : "0 B/s"}
                </div>
                <div className="home-rail-stat-lbl">Transfer</div>
              </div>
            </div>
          </div>
        </section>

        {/* Nearby & Connected Devices */}
        <section className="card" style={{ padding: 16 }}>
          <div className="card-header" style={{ marginBottom: 10 }}>
            <div>
              <h3 className="card-title">Nearby &amp; Connected</h3>
              <p className="card-description">Devices visible to your node.</p>
            </div>
            <button
              type="button"
              className="home-link-btn"
              onClick={() => onNavigate("diagnostics")}
            >
              Manage
            </button>
          </div>

          <div className="info-list" style={{ marginBottom: 12 }}>
            <div className="info-row">
              <span className="info-key">Local Network</span>
              <StatusBadge
                label={discoveryActive ? "Active" : "Paused"}
                tone={discoveryActive ? "purple" : "neutral"}
              />
            </div>
            <div className="info-row">
              <span className="info-key">Internet P2P</span>
              <StatusBadge
                label={internetEnabled ? "Active" : "Off"}
                tone={internetEnabled ? "purple" : "neutral"}
              />
            </div>
          </div>

          {deviceEntries.length === 0 ? (
            <p style={{ fontSize: 12, color: "var(--text-muted)" }}>
              {discoveryActive || internetEnabled
                ? "Listening for devices..."
                : "Enable Find Nearby to discover devices on your network."}
            </p>
          ) : (
            <div className="info-list">
              {deviceEntries.map((dev) => (
                <div key={dev.peerId} className="info-row">
                  <div style={{ minWidth: 0 }}>
                    <div
                      style={{
                        fontSize: 12.5,
                        fontWeight: 500,
                        color: "var(--text-ivory)",
                      }}
                    >
                      {shortPeerId(dev.peerId)}
                    </div>
                    <div style={{ fontSize: 11, color: "var(--text-muted)" }}>
                      {dev.sourceLabel}
                    </div>
                  </div>
                  <StatusBadge label={dev.statusLabel} tone={dev.tone} />
                </div>
              ))}
            </div>
          )}
        </section>

        {/* Favorite Rooms & Channels */}
        <section className="card" style={{ padding: 16 }}>
          <div className="card-header" style={{ marginBottom: 10 }}>
            <div>
              <h3 className="card-title">Favorite Rooms &amp; Channels</h3>
              <p className="card-description">Pinned private spaces.</p>
            </div>
            <StatusBadge label="Upcoming" tone="neutral" />
          </div>

          <div
            style={{
              display: "flex",
              flexDirection: "column",
              gap: 10,
              fontSize: 12,
              color: "var(--text-secondary)",
            }}
          >
            <span>
              Pin trusted rooms and community channels here once room and
              channel backends are active.
            </span>
            <div style={{ display: "flex", gap: 8 }}>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ flex: 1, padding: "7px 10px", fontSize: 12 }}
                onClick={() => onNavigate("rooms")}
              >
                <RoomsIcon width={14} height={14} />
                Rooms
              </button>
              <button
                type="button"
                className="btn btn-secondary"
                style={{ flex: 1, padding: "7px 10px", fontSize: 12 }}
                onClick={() => onNavigate("channels")}
              >
                <ChannelsIcon width={14} height={14} />
                Channels
              </button>
            </div>
          </div>
        </section>
      </aside>
    </div>
  );
}
