import { StatusBadge } from "../common/StatusBadge";
import type { NavItem } from "../../types/navigation";
import type { NetworkNodeStatus } from "../../types/network";

interface TopBarProps {
  currentItem: NavItem;
  appVersion: string;
  nodeStatus: NetworkNodeStatus | null;
}

export function TopBar({ currentItem, appVersion, nodeStatus }: TopBarProps) {
  const isRunning = nodeStatus?.state === "Running";
  const discoveryActive = nodeStatus?.discoveryState === "Active";
  const internetEnabled = Boolean(nodeStatus?.internetStatus?.enabled);
  const reachability = nodeStatus?.internetStatus?.reachability ?? "Unknown";
  const discoveredCount = nodeStatus?.discoveredPeers.length ?? 0;
  const peerCount = nodeStatus?.connectedPeers ?? 0;

  return (
    <header className="topbar">
      <div className="topbar-heading">
        <h1 className="topbar-title">{currentItem.label}</h1>
        <p className="topbar-subtitle">{currentItem.subtitle}</p>
      </div>

      <div className="topbar-meta">
        <StatusBadge label={`v${appVersion} • Stage 2.6`} tone="gold" />
        <StatusBadge
          label={
            isRunning
              ? nodeStatus?.listenMode === "LocalNetwork"
                ? "Node Listening"
                : "Loopback"
              : "Node Stopped"
          }
          tone={isRunning ? "purple" : "neutral"}
        />
        <StatusBadge
          label={
            internetEnabled
              ? `Internet: ${reachability}`
              : "Internet: Off"
          }
          tone={
            internetEnabled
              ? reachability === "Public"
                ? "purple"
                : "gold"
              : "neutral"
          }
        />
        <StatusBadge
          label={
            discoveryActive
              ? `mDNS: ${discoveredCount} Found`
              : "mDNS: Off"
          }
          tone={discoveryActive ? "purple" : "neutral"}
        />
        <StatusBadge label={`${peerCount} Connected`} tone="neutral" />
      </div>
    </header>
  );
}
