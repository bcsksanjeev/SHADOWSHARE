import { ShadowGhostEmblem } from "../components/brand/ShadowGhostEmblem";
import { EmptyState } from "../components/common/EmptyState";
import { DownloadsIcon } from "../components/common/Icons";
import { StatusBadge } from "../components/common/StatusBadge";
import type { PublicIdentityInfo } from "../types/identity";
import type { NavSectionId } from "../types/navigation";
import type { NetworkNodeStatus } from "../types/network";
import type { AppRuntimeInfo } from "../types/system";

interface DashboardPageProps {
  runtimeInfo: AppRuntimeInfo | null;
  runtimeError: string | null;
  identityInfo: PublicIdentityInfo | null;
  nodeStatus: NetworkNodeStatus | null;
  networkActionBusy: boolean;
  networkError: string | null;
  onStartNode: () => void;
  onStopNode: () => void;
  onStartDiscovery: () => void;
  onStopDiscovery: () => void;
  onNavigate: (section: NavSectionId) => void;
}

export function DashboardPage({
  runtimeInfo,
  runtimeError,
  identityInfo,
  nodeStatus,
  networkActionBusy,
  networkError,
  onStartNode,
  onStopNode,
  onStartDiscovery,
  onStopDiscovery,
  onNavigate,
}: DashboardPageProps) {
  const isRunning = nodeStatus?.state === "Running";
  const isListening = Boolean(nodeStatus?.isListening);
  const discoveryActive = nodeStatus?.discoveryState === "Active";
  const discoveredCount = nodeStatus?.discoveredPeers.length ?? 0;
  const primaryAddress = nodeStatus?.listeningAddresses[0] ?? null;
  const activeError =
    networkError ?? nodeStatus?.discoveryError ?? nodeStatus?.lastError ?? null;

  return (
    <>
      <section className="hero-banner" aria-label="SHADOWSHARE Overview">
        <div className="hero-identity">
          <ShadowGhostEmblem size={54} />
          <div>
            <h2 className="hero-title">SHADOWSHARE</h2>
            <p className="hero-subtitle">
              Decentralized, privacy-first desktop file sharing. Enable Local
              Network Discovery to find other SHADOWSHARE peers on your LAN via
              mDNS with TCP, Noise encryption, and Yamux multiplexing.
            </p>
          </div>
        </div>

        <div className="hero-actions">
          {discoveryActive ? (
            <button
              type="button"
              className="btn btn-secondary"
              onClick={onStopDiscovery}
              disabled={networkActionBusy}
            >
              {networkActionBusy ? "Stopping..." : "Stop Discovery"}
            </button>
          ) : (
            <button
              type="button"
              className="btn btn-primary"
              onClick={onStartDiscovery}
              disabled={networkActionBusy}
            >
              {networkActionBusy ? "Starting..." : "Enable Local Discovery"}
            </button>
          )}
          {isRunning && !discoveryActive ? (
            <button
              type="button"
              className="btn btn-secondary"
              onClick={onStopNode}
              disabled={networkActionBusy}
            >
              Stop Loopback
            </button>
          ) : !isRunning ? (
            <button
              type="button"
              className="btn btn-secondary"
              onClick={onStartNode}
              disabled={networkActionBusy}
            >
              Loopback Only
            </button>
          ) : null}
          <button
            type="button"
            className="btn btn-secondary"
            onClick={() => onNavigate("network")}
          >
            Network Explorer
          </button>
        </div>
      </section>

      <section className="stats-grid" aria-label="System Metrics">
        <div className="stat-card">
          <span className="stat-label">Identity</span>
          <span className="stat-value">
            {identityInfo?.created ? "Initialized" : "Unset"}
          </span>
          <span className="stat-note">
            {identityInfo?.created
              ? "Ed25519 in OS Secure Keyring"
              : "Create identity in Settings"}
          </span>
        </div>

        <div className="stat-card">
          <span className="stat-label">Node &amp; Listening</span>
          <span className="stat-value">
            {isListening
              ? nodeStatus?.listenMode === "LocalNetwork"
                ? "LAN"
                : "Loopback"
              : nodeStatus?.state ?? "Stopped"}
          </span>
          <span className="stat-note" style={{ fontFamily: "var(--font-mono)" }}>
            {primaryAddress ?? "Not bound to a port"}
          </span>
        </div>

        <div className="stat-card">
          <span className="stat-label">mDNS Discovery</span>
          <span className="stat-value">
            {discoveryActive ? `${discoveredCount} Found` : "Inactive"}
          </span>
          <span className="stat-note">
            {discoveryActive
              ? "Local multicast discovery active"
              : "Enable in Network Explorer"}
          </span>
        </div>

        <div className="stat-card">
          <span className="stat-label">Connected Peers</span>
          <span className="stat-value">{nodeStatus?.connectedPeers ?? 0}</span>
          <span className="stat-note">
            Discovered peers are not dialed yet
          </span>
        </div>
      </section>

      <section className="two-col-grid">
        <div className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">Recent Transfer Activity</h3>
              <p className="card-description">
                Completed and in-progress peer transfers will appear here.
              </p>
            </div>
            <StatusBadge label="0 Recorded" tone="neutral" />
          </div>

          <EmptyState
            icon={<DownloadsIcon />}
            title="No transfers recorded yet"
            description="Transfer history is empty because file chunking, SQLite persistence, and peer-to-peer file streaming are scheduled for upcoming stages."
            action={
              <button
                type="button"
                className="btn btn-secondary"
                onClick={() => onNavigate("send")}
              >
                Open Send Files
              </button>
            }
          />
        </div>

        <div style={{ display: "flex", flexDirection: "column", gap: 18 }}>
          <div className="card">
            <div className="card-header">
              <div>
                <h3 className="card-title">Quick Navigation</h3>
                <p className="card-description">
                  Jump directly to any workspace module.
                </p>
              </div>
            </div>

            <div className="quick-actions-grid">
              <button
                type="button"
                className="quick-action-tile"
                onClick={() => onNavigate("network")}
              >
                <span className="quick-action-title">Network Explorer</span>
                <span className="quick-action-desc">
                  mDNS discovery &amp; peer list
                </span>
              </button>

              <button
                type="button"
                className="quick-action-tile"
                onClick={() => onNavigate("settings")}
              >
                <span className="quick-action-title">Local Identity</span>
                <span className="quick-action-desc">
                  Inspect Ed25519 Peer ID &amp; runtime
                </span>
              </button>

              <button
                type="button"
                className="quick-action-tile"
                onClick={() => onNavigate("send")}
              >
                <span className="quick-action-title">Send Files</span>
                <span className="quick-action-desc">
                  Stage files (upcoming)
                </span>
              </button>

              <button
                type="button"
                className="quick-action-tile"
                onClick={() => onNavigate("rooms")}
              >
                <span className="quick-action-title">Private Rooms</span>
                <span className="quick-action-desc">
                  Invite-only spaces (upcoming)
                </span>
              </button>
            </div>
          </div>

          <div className="card">
            <div className="card-header">
              <div>
                <h3 className="card-title">Runtime &amp; libp2p Node</h3>
                <p className="card-description">
                  Live status reported by the Rust Tauri core.
                </p>
              </div>
              <StatusBadge
                label={
                  runtimeError
                    ? "IPC Error"
                    : isRunning
                      ? "Node Running"
                      : "Rust Core Ready"
                }
                tone={runtimeError ? "neutral" : "purple"}
              />
            </div>

            {activeError ? (
              <p
                className="card-description"
                style={{ color: "#e5989b", marginBottom: 12 }}
              >
                {activeError}
              </p>
            ) : null}

            {runtimeError ? (
              <p className="card-description" style={{ color: "#e5989b" }}>
                Failed to query Rust backend: {runtimeError}
              </p>
            ) : (
              <div className="info-list">
                <div className="info-row">
                  <span className="info-key">Application</span>
                  <span className="info-value">
                    {runtimeInfo
                      ? `${runtimeInfo.appName} v${runtimeInfo.version}`
                      : "Loading..."}
                  </span>
                </div>
                <div className="info-row">
                  <span className="info-key">Host Platform</span>
                  <span className="info-value">
                    {runtimeInfo
                      ? `${runtimeInfo.os} (${runtimeInfo.arch})`
                      : "Loading..."}
                  </span>
                </div>
                <div className="info-row">
                  <span className="info-key">Local Peer ID</span>
                  <span
                    className="info-value"
                    style={{ wordBreak: "break-all", textAlign: "right" }}
                  >
                    {nodeStatus?.localPeerId ??
                      identityInfo?.peerId ??
                      "Not initialized"}
                  </span>
                </div>
                <div className="info-row">
                  <span className="info-key">Stack</span>
                  <span className="info-value">
                    {nodeStatus
                      ? `${nodeStatus.transport} • ${nodeStatus.security} • ${nodeStatus.multiplexer}`
                      : "TCP • Noise • Yamux"}
                  </span>
                </div>
                <div className="info-row">
                  <span className="info-key">Protocols</span>
                  <span className="info-value">
                    Identify: {nodeStatus?.identifyStatus ?? "Inactive"} | Ping:{" "}
                    {nodeStatus?.pingStatus ?? "Inactive"} | mDNS:{" "}
                    {nodeStatus?.discoveryState ?? "Inactive"}
                  </span>
                </div>
              </div>
            )}
          </div>
        </div>
      </section>
    </>
  );
}
