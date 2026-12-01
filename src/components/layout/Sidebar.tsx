import type { ReactNode } from "react";
import { ShadowGhostEmblem } from "../brand/ShadowGhostEmblem";
import {
  DashboardIcon,
  DownloadsIcon,
  NetworkIcon,
  RoomsIcon,
  SendIcon,
  SettingsIcon,
} from "../common/Icons";
import { StatusBadge } from "../common/StatusBadge";
import { NAV_ITEMS } from "../../data/navigation";
import type { NavSectionId } from "../../types/navigation";
import type { NetworkNodeStatus } from "../../types/network";

interface SidebarProps {
  activeSection: NavSectionId;
  onSelectSection: (section: NavSectionId) => void;
  nodeStatus: NetworkNodeStatus | null;
}

const SECTION_ICONS: Record<NavSectionId, ReactNode> = {
  dashboard: <DashboardIcon />,
  send: <SendIcon />,
  downloads: <DownloadsIcon />,
  network: <NetworkIcon />,
  rooms: <RoomsIcon />,
  settings: <SettingsIcon />,
};

export function Sidebar({
  activeSection,
  onSelectSection,
  nodeStatus,
}: SidebarProps) {
  const state = nodeStatus?.state ?? "Stopped";
  const badgeTone =
    state === "Running" ? "purple" : state === "Error" ? "gold" : "neutral";
  const listenText =
    nodeStatus?.isListening && nodeStatus.listenMode === "LocalNetwork"
      ? "LAN + mDNS"
      : nodeStatus?.isListening
        ? "Loopback"
        : state === "Running"
          ? "Starting..."
          : "Not listening";
  const discoveredCount = nodeStatus?.discoveredPeers.length ?? 0;

  return (
    <aside className="sidebar" aria-label="Primary navigation">
      <div className="sidebar-brand">
        <ShadowGhostEmblem size={38} />
        <div className="sidebar-brand-text">
          <span className="sidebar-title">SHADOWSHARE</span>
          <span className="sidebar-tagline">Hybrid P2P Desktop</span>
        </div>
      </div>

      <nav className="sidebar-nav">
        <div className="sidebar-section-label">Workspace</div>
        {NAV_ITEMS.map((item) => {
          const isActive = item.id === activeSection;
          return (
            <button
              key={item.id}
              type="button"
              className={`nav-button ${isActive ? "is-active" : ""}`}
              onClick={() => onSelectSection(item.id)}
              aria-current={isActive ? "page" : undefined}
            >
              <span className="nav-icon" aria-hidden="true">
                {SECTION_ICONS[item.id]}
              </span>
              <span>{item.label}</span>
            </button>
          );
        })}
      </nav>

      <div className="sidebar-footer">
        <div className="node-status-card">
          <div className="node-status-row">
            <span className="node-status-label">Local Node</span>
            <StatusBadge label={state} tone={badgeTone} />
          </div>
          <span className="node-status-sub">
            {listenText} • {discoveredCount} discovered •{" "}
            {nodeStatus?.connectedPeers ?? 0} connected
          </span>
        </div>
      </div>
    </aside>
  );
}
