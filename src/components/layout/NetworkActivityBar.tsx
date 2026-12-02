import type { NetworkNodeStatus } from "../../types/network";

export interface GlobalNetworkMetrics {
  activeUsers: number | null;
  activeSeeders: number | null;
  /** Optional label describing the decentralized telemetry source once available. */
  sourceLabel?: string;
}

interface NetworkActivityBarProps {
  nodeStatus: NetworkNodeStatus | null;
  globalMetrics?: GlobalNetworkMetrics | null;
}

export function NetworkActivityBar({
  nodeStatus,
  globalMetrics = null,
}: NetworkActivityBarProps) {
  const isRunning = nodeStatus?.state === "Running";
  const connectedPeers = nodeStatus?.connectedPeers ?? 0;
  const discoveredPeers = nodeStatus?.discoveredPeers.length ?? 0;

  const activeUsersText =
    typeof globalMetrics?.activeUsers === "number"
      ? globalMetrics.activeUsers.toLocaleString()
      : "Unavailable";

  const activeSeedersText =
    typeof globalMetrics?.activeSeeders === "number"
      ? globalMetrics.activeSeeders.toLocaleString()
      : "Unavailable";

  const verifiedPeersText = !isRunning
    ? "0 local (Offline)"
    : discoveredPeers > 0
      ? `${connectedPeers} connected · ${discoveredPeers} nearby`
      : `${connectedPeers} connected`;

  const peerDotClass = !isRunning
    ? "network-activity-dot"
    : connectedPeers > 0
      ? "network-activity-dot is-purple"
      : "network-activity-dot is-gold";

  return (
    <footer
      className="network-activity-bar"
      aria-label="Live global network activity"
    >
      <div className="network-activity-metrics">
        <div
          className="network-activity-item"
          title={
            typeof globalMetrics?.activeUsers === "number"
              ? "Verified global presence estimate"
              : "Global presence telemetry is not yet connected"
          }
        >
          <span
            className={
              typeof globalMetrics?.activeUsers === "number"
                ? "network-activity-dot is-purple"
                : "network-activity-dot"
            }
            aria-hidden="true"
          />
          <span className="network-activity-label">Active Users</span>
          <span
            className={`network-activity-value ${
              typeof globalMetrics?.activeUsers === "number"
                ? ""
                : "is-unavailable"
            }`}
          >
            {activeUsersText}
          </span>
        </div>

        <div
          className="network-activity-item"
          title="Verified peer count from your local ShadowShare node"
        >
          <span className={peerDotClass} aria-hidden="true" />
          <span className="network-activity-label">Active Peers</span>
          <span className="network-activity-value">{verifiedPeersText}</span>
        </div>

        <div
          className="network-activity-item"
          title={
            typeof globalMetrics?.activeSeeders === "number"
              ? "Verified active swarm seeders"
              : "Global swarm seeding engine is not yet active"
          }
        >
          <span
            className={
              typeof globalMetrics?.activeSeeders === "number"
                ? "network-activity-dot is-gold"
                : "network-activity-dot"
            }
            aria-hidden="true"
          />
          <span className="network-activity-label">Active Seeders</span>
          <span
            className={`network-activity-value ${
              typeof globalMetrics?.activeSeeders === "number"
                ? ""
                : "is-unavailable"
            }`}
          >
            {activeSeedersText}
          </span>
        </div>
      </div>

      <span className="network-activity-note">
        {globalMetrics?.sourceLabel ??
          "Verified local counts · Global presence offline"}
      </span>
    </footer>
  );
}
